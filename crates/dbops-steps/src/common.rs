//! 组件公共工具：参数读取、glob 展开、流式转码、SQL 转义。

use dbops_core::{Error, Result};
use encoding_rs::GBK;
use serde_json::Value;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

/// 读取 string 参数。
pub fn param_str(params: &Value, key: &str) -> Option<String> {
    params.get(key).and_then(Value::as_str).map(str::to_string)
}

/// 读取 u64 参数。
pub fn param_u64(params: &Value, key: &str) -> Option<u64> {
    params.get(key).and_then(Value::as_u64)
}

/// 必填 string 参数。
pub fn require_str(params: &Value, key: &str, who: &str) -> Result<String> {
    param_str(params, key).ok_or_else(|| Error::Spec(format!("{who} 需要 params.{key}")))
}

/// 展开 glob，按路径排序；无匹配时报错。
pub fn expand_glob(pattern: &str) -> Result<Vec<PathBuf>> {
    let mut paths: Vec<PathBuf> = glob::glob(pattern)
        .map_err(|e| Error::Spec(format!("glob 非法 {pattern}: {e}")))?
        .filter_map(|p| p.ok())
        .filter(|p| p.is_file())
        .collect();
    paths.sort();
    if paths.is_empty() {
        return Err(Error::Exec(format!("glob 无匹配文件: {pattern}")));
    }
    Ok(paths)
}

/// 流式把 GB18030/GBK 源文件转成 UTF-8 临时文件（1MB 块，不整体进内存）。
/// 非 gb18030/gbk 编码则直接复用源文件路径。
pub fn decode_to_utf8(src: &Path, encoding: &str, dst: &Path) -> Result<PathBuf> {
    let enc = encoding.to_ascii_lowercase();
    if enc != "gb18030" && enc != "gbk" && enc != "gb2312" {
        return Ok(src.to_path_buf());
    }
    let mut input = std::fs::File::open(src)?;
    let mut output = std::fs::File::create(dst)?;
    let mut decoder = GBK.new_decoder();
    let mut inbuf = vec![0u8; 1024 * 1024];
    let mut outbuf = vec![0u8; 1024 * 1024 * 2];
    loop {
        let n = input.read(&mut inbuf)?;
        if n == 0 {
            break;
        }
        let mut written_total = 0usize;
        let mut cursor = 0usize;
        while cursor < n {
            let (status, consumed, written, _had_errors) =
                decoder.decode_to_utf8(&inbuf[cursor..n], &mut outbuf, false);
            output.write_all(&outbuf[..written])?;
            written_total += written;
            cursor += consumed;
            if status == encoding_rs::CoderResult::InputEmpty {
                break;
            }
        }
        let _ = written_total;
    }
    Ok(dst.to_path_buf())
}

/// SQL 字符串字面量转义（单引号加倍）。
pub fn esc_sql(s: &str) -> String {
    s.replace('\'', "''")
}

/// 确保输出目录存在，返回规范化路径。
pub fn ensure_dir(p: &Path) -> Result<PathBuf> {
    std::fs::create_dir_all(p)
        .map_err(|e| Error::Exec(format!("创建目录 {}: {e}", p.display())))?;
    Ok(p.to_path_buf())
}

/// 文件大小（字节）。
pub fn file_size(p: &Path) -> u64 {
    std::fs::metadata(p).map(|m| m.len()).unwrap_or(0)
}

/// 文件级并行：workers 个线程从共享索引取任务，结果按输入顺序返回。
///
/// 组件内的文件相互独立，天然可并行；任一任务失败即停止领取新任务并返回首个错误。
/// `workers = 1` 退化为串行。
pub fn parallel_map<T, R, F>(items: &[T], workers: usize, f: F) -> Result<Vec<R>>
where
    T: Sync,
    R: Send,
    F: Fn(&T) -> Result<R> + Sync,
{
    let n = items.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    let workers = workers.clamp(1, n);
    if workers == 1 {
        return items.iter().map(&f).collect();
    }

    let next = std::sync::atomic::AtomicUsize::new(0);
    let slots: Vec<std::sync::Mutex<Option<R>>> =
        (0..n).map(|_| std::sync::Mutex::new(None)).collect();
    let first_err: std::sync::Mutex<Option<Error>> = std::sync::Mutex::new(None);

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| loop {
                if first_err.lock().map(|g| g.is_some()).unwrap_or(true) {
                    break;
                }
                let idx = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if idx >= n {
                    break;
                }
                match f(&items[idx]) {
                    Ok(v) => {
                        if let Ok(mut slot) = slots[idx].lock() {
                            *slot = Some(v);
                        }
                    }
                    Err(e) => {
                        if let Ok(mut g) = first_err.lock() {
                            if g.is_none() {
                                *g = Some(e);
                            }
                        }
                        break;
                    }
                }
            });
        }
    });

    if let Some(e) = first_err.into_inner().unwrap_or(None) {
        return Err(e);
    }
    let mut out = Vec::with_capacity(n);
    for slot in slots {
        match slot.into_inner().unwrap_or(None) {
            Some(v) => out.push(v),
            None => return Err(Error::Exec("并行任务未产出结果（内部错误）".into())),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn esc_sql_doubles_quotes() {
        assert_eq!(esc_sql("a'b"), "a''b");
        assert_eq!(esc_sql("/tmp/x.parquet"), "/tmp/x.parquet");
    }

    #[test]
    fn gbk_decode_roundtrip() {
        // 用 GBK 编码"烟台网约车"字节
        let (bytes, _, had_errors) = encoding_rs::GBK.encode("烟台网约车");
        assert!(!had_errors);
        let dir = std::env::temp_dir().join(format!("dbops-gbk-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let src = dir.join("a.csv");
        let dst = dir.join("a.utf8.csv");
        std::fs::write(&src, &bytes).unwrap();
        decode_to_utf8(&src, "gb18030", &dst).unwrap();
        let decoded = std::fs::read_to_string(&dst).unwrap();
        assert_eq!(decoded, "烟台网约车");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
