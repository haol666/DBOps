//! xlsb_load：XLSB/XLSX → Parquet（calamine）。
//!
//! 网约车轨迹数据为 .xlsb（Excel 二进制，每文件恰好 100 万行批次导出），
//! 本组件按文件读取首个工作表（或指定工作表），首行作列名（空名/重名自动
//! 补 col_i/去重）。
//!
//! 关键处理：
//! - **Excel 序列号日期**（report_time 等）经 calamine `dates` 特性转成
//!   标准 `%Y-%m-%d %H:%M:%S` 字符串，不再保留 45954.69 这类原始数值
//! - **列类型推断**：前 1000 行抽样，全数值列出 Float64，否则 String；
//!   **单遍构建列**（不缓存整表 Cell 中间态，省内存）
//! - **文件级并行**：`workers` 参数（默认 1），文件之间相互独立
//!
//! params:
//! - `path`（必填）：glob，如 `data/出租车历史轨迹/*.xlsb`
//! - `sheet`：工作表名（默认第一个）
//! - `output_dir`：默认 `<workdir>/xlsb_load`
//! - `name`：数据集名（默认 `staged`）
//! - `workers`：并行线程数（默认 1；16G 内存机器建议 2–4）

use crate::common;
use calamine::{open_workbook_auto, Data, Reader};
use dbops_core::{DataFormat, Dataset, Error, Result, RunContext, Source};
use polars::prelude::*;
use serde_json::Value;
use std::path::{Path, PathBuf};

pub struct XlsbLoad;

/// 单格转字符串（日期转标准格式；空为 None）。
fn cell_string(d: &Data) -> Option<String> {
    match d {
        Data::Empty => None,
        Data::String(s) => Some(s.clone()),
        Data::Int(i) => Some(i.to_string()),
        Data::Float(f) => Some(f.to_string()),
        Data::Bool(b) => Some(if *b { "true" } else { "false" }.to_string()),
        Data::DateTime(dt) => Some(
            dt.as_datetime()
                .map(|x| x.format("%Y-%m-%d %H:%M:%S").to_string())
                .unwrap_or_else(|| dt.to_string()),
        ),
        Data::DateTimeIso(s) => Some(s.clone()),
        Data::DurationIso(s) => Some(s.clone()),
        Data::Error(_) => Some("#ERR".into()),
    }
}

fn cell_numeric(d: &Data) -> Option<f64> {
    match d {
        Data::Int(i) => Some(*i as f64),
        Data::Float(f) => Some(*f),
        Data::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        Data::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn header_names(row: &[Data]) -> Vec<String> {
    let mut seen: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    row.iter()
        .enumerate()
        .map(|(i, d)| {
            let base = match d {
                Data::String(s) if !s.trim().is_empty() => s.trim().to_string(),
                Data::Empty => format!("col_{i}"),
                other => cell_string(other).unwrap_or_default().trim().to_string(),
            };
            let base = if base.is_empty() {
                format!("col_{i}")
            } else {
                base
            };
            let count = seen.entry(base.clone()).or_insert(0);
            *count += 1;
            if *count == 1 {
                base
            } else {
                format!("{base}_{}", *count)
            }
        })
        .collect()
}

impl XlsbLoad {
    fn convert_one(
        src: &Path,
        out_dir: &Path,
        sheet: Option<&str>,
    ) -> Result<(PathBuf, usize, u64)> {
        let mut wb = open_workbook_auto(src)
            .map_err(|e| Error::Exec(format!("打开 {}: {e}", src.display())))?;
        let sheet_name = match sheet {
            Some(s) => s.to_string(),
            None => wb
                .sheet_names()
                .first()
                .cloned()
                .ok_or_else(|| Error::Exec(format!("{} 无工作表", src.display())))?,
        };
        let range = wb
            .worksheet_range(&sheet_name)
            .map_err(|e| Error::Exec(format!("读工作表 {sheet_name}: {e}")))?;

        let mut rows = range.rows();
        let header_row = rows
            .next()
            .ok_or_else(|| Error::Exec(format!("{} 表头为空", src.display())))?;
        let mut names = header_names(header_row);

        // 只收集行切片引用（指向 range 内部，几乎零拷贝），避免整表 Cell 中间态
        let all_rows: Vec<&[Data]> = rows.collect();
        let nrows = all_rows.len();
        let ncols = all_rows
            .iter()
            .map(|r| r.len())
            .max()
            .unwrap_or(0)
            .max(names.len());
        while names.len() < ncols {
            names.push(format!("col_{}", names.len()));
        }

        // 类型推断：前 1000 行；文本/日期/错误类型 ⇒ 字符串列
        let sample_n = nrows.min(1000);
        let mut numeric = vec![true; ncols];
        for r in all_rows.iter().take(sample_n) {
            for (c, d) in r.iter().enumerate() {
                if matches!(
                    d,
                    Data::String(_)
                        | Data::DateTime(_)
                        | Data::DateTimeIso(_)
                        | Data::DurationIso(_)
                        | Data::Error(_)
                ) {
                    numeric[c] = false;
                }
            }
        }

        // 单遍构建列
        let mut columns: Vec<Column> = Vec::with_capacity(ncols);
        for c in 0..ncols {
            let name: PlSmallStr = names[c].clone().into();
            if numeric[c] {
                let vals: Vec<Option<f64>> = all_rows
                    .iter()
                    .map(|r| r.get(c).and_then(cell_numeric))
                    .collect();
                columns.push(Series::new(name, vals).into());
            } else {
                let vals: Vec<Option<String>> = all_rows
                    .iter()
                    .map(|r| r.get(c).and_then(cell_string))
                    .collect();
                columns.push(Series::new(name, vals).into());
            }
        }
        let mut df = DataFrame::new(nrows, columns)
            .map_err(|e| Error::Exec(format!("构建 DataFrame {}: {e}", src.display())))?;

        let stem = src
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "file".into());
        let out = out_dir.join(format!("{stem}.parquet"));
        let mut file = std::fs::File::create(&out)?;
        ParquetWriter::new(&mut file)
            .with_compression(ParquetCompression::Zstd(None))
            .finish(&mut df)
            .map_err(|e| Error::Exec(format!("写 parquet {}: {e}", out.display())))?;
        let out_bytes = common::file_size(&out);
        Ok((out, nrows, out_bytes))
    }
}

impl Source for XlsbLoad {
    fn kind(&self) -> &'static str {
        "xlsb_load"
    }
    fn discover(&self, ctx: &dyn RunContext, params: &Value) -> Result<Dataset> {
        let pattern = common::require_str(params, "path", "xlsb_load")?;
        let sheet = common::param_str(params, "sheet");
        let name = common::param_str(params, "name").unwrap_or_else(|| "staged".into());
        let workers = common::param_u64(params, "workers").unwrap_or(1).max(1) as usize;
        let out_dir = match common::param_str(params, "output_dir") {
            Some(p) => PathBuf::from(p),
            None => ctx.workdir().join("xlsb_load"),
        };
        common::ensure_dir(&out_dir)?;

        let files = common::expand_glob(&pattern)?;
        ctx.log(
            "info",
            &format!(
                "xlsb_load: {} 个文件 -> {} (workers={workers})",
                files.len(),
                out_dir.display()
            ),
        );

        let t_all = std::time::Instant::now();
        let results = common::parallel_map(&files, workers, |f| {
            let t = std::time::Instant::now();
            let sz = common::file_size(f);
            let (out, rows, _bytes) = Self::convert_one(f, &out_dir, sheet.as_deref())?;
            ctx.log(
                "info",
                &format!(
                    "xlsb_load: {} ({:.1}MB) {} 行 in {:.1}s",
                    f.file_name()
                        .map(|s| s.to_string_lossy().to_string())
                        .unwrap_or_default(),
                    sz as f64 / 1048576.0,
                    rows,
                    t.elapsed().as_secs_f64()
                ),
            );
            Ok((out, rows, sz))
        })?;

        let total_rows: usize = results.iter().map(|r| r.1).sum();
        let total_bytes: u64 = results.iter().map(|r| r.2).sum();
        let parquet_bytes: u64 = results.iter().map(|r| common::file_size(&r.0)).sum();
        ctx.log(
            "info",
            &format!(
                "xlsb_load: done, {} 文件, {} 行, {:.1}MB 输入 -> {:.1}MB parquet, {:.0}s",
                files.len(),
                total_rows,
                total_bytes as f64 / 1048576.0,
                parquet_bytes as f64 / 1048576.0,
                t_all.elapsed().as_secs_f64()
            ),
        );

        Ok(Dataset {
            path: out_dir,
            name,
            format: DataFormat::Parquet,
            rows: Some(total_rows as u64),
            bytes: Some(total_bytes),
        })
    }
}
