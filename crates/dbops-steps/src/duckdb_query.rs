//! duckdb_query：DuckDB SQL 步骤 —— 官方预编译 CLI 子进程（首个 Engine 实现）。
//!
//! 设计决策：**不做进程内链接**。bundled/动态链接 DuckDB 意味着全量 C++
//! 编译（4 核机器 30 分钟起）与 musl 交叉编译难题；DuckDB 官方自 v2.0 起
//! 直接发布预编译 CLI（含 amd64/arm64 的 glibc 与 musl 版），子进程调用
//! 拿到完全一致的引擎能力，还附带两大收益：
//! - 内存隔离：单条查询打满 memory_limit 不会拖垮服务端进程
//! - 崩溃隔离：引擎 segfault 只损失一个 run
//!
//! CLI 定位顺序：`params.duckdb_bin` > 环境变量 `DUCKDB_BIN` > PATH。
//!
//! params:
//! - `sql`（必填）：DuckDB SQL；上游数据集若给出，注册为视图 `input`，
//!   也可直接 read_parquet('<path>/*.parquet')
//! - `input`：上游数据集名（可选）
//! - `output`：结果 parquet 路径（默认 `<workdir>/duckdb/<name>.parquet`）
//! - `memory_limit`：默认 `4GB`
//! - `threads`：默认 4
//! - `name`：输出数据集名（默认 `query`）
//! - `duckdb_bin`：CLI 路径（默认取 DUCKDB_BIN 或 PATH）
//!
//! 结果统一 `COPY ... TO ... (FORMAT PARQUET)`，下游 xlsx_export 等直接消费。

use crate::common;
use dbops_core::{DataFormat, Dataset, Error, Result, RunContext, Step};
use serde_json::Value;
use std::path::PathBuf;
use std::process::Command;

pub struct DuckdbQuery;

impl DuckdbQuery {
    fn bin_path(params: &Value) -> String {
        common::param_str(params, "duckdb_bin")
            .or_else(|| std::env::var("DUCKDB_BIN").ok())
            .unwrap_or_else(|| "duckdb".into())
    }

    /// 执行一段 SQL（可含多条语句），返回 stdout；失败时把 stderr 尾部转成错误。
    fn run_cli(bin: &str, sql: &str) -> Result<String> {
        let out = Command::new(bin)
            .arg("-noheader")
            .arg("-list")
            .arg("-batch")
            .arg("-c")
            .arg(sql)
            .stdin(std::process::Stdio::null())
            .output()
            .map_err(|e| {
                Error::Exec(format!(
                    "启动 DuckDB CLI({bin})失败: {e}——未安装 CLI 或用 DUCKDB_BIN/params.duckdb_bin 指定路径"
                ))
            })?;
        if !out.status.success() {
            let err = strip_ansi(&String::from_utf8_lossy(&out.stderr));
            let tail: String = err
                .lines()
                .filter(|l| !l.trim().is_empty())
                .collect::<Vec<_>>()
                .join(" | ");
            return Err(Error::Exec(format!(
                "DuckDB 查询失败(exit={}): {tail}",
                out.status.code().unwrap_or(-1)
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }
}

/// 去除 CLI 错误输出里的 ANSI 颜色转义序列（日志可读性）。
fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            // 跳过 [...m 之类序列：吃到第一个字母为止
            for n in chars.by_ref() {
                if n.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

impl Step for DuckdbQuery {
    fn kind(&self) -> &'static str {
        "duckdb_query"
    }
    fn inputs(&self, _ctx: &dyn RunContext, params: &Value) -> Vec<String> {
        common::param_str(params, "input")
            .map(|s| vec![s])
            .unwrap_or_default()
    }
    fn run(&self, ctx: &dyn RunContext, upstream: &[Dataset], params: &Value) -> Result<Dataset> {
        let sql = common::require_str(params, "sql", "duckdb_query")?;
        let name = common::param_str(params, "name").unwrap_or_else(|| "query".into());
        let memory_limit =
            common::param_str(params, "memory_limit").unwrap_or_else(|| "4GB".into());
        let threads = common::param_u64(params, "threads").unwrap_or(4).max(1);
        let bin = Self::bin_path(params);

        // CLI 可用性预检：一条最小语句同时校验路径与版本
        let ver = Self::run_cli(&bin, "SELECT version();")?.trim().to_string();
        ctx.log("info", &format!("duckdb_query: engine {ver} ({bin})"));

        let out = match common::param_str(params, "output") {
            Some(p) => {
                let p = PathBuf::from(p);
                if let Some(parent) = p.parent() {
                    common::ensure_dir(parent)?;
                }
                p
            }
            None => {
                let dir = ctx.workdir().join("duckdb");
                common::ensure_dir(&dir)?.join(format!("{name}.parquet"))
            }
        };

        // 上游数据集注册为视图 input（目录型自动拼 glob）
        let input_view = upstream.first().map(|ds| {
            let src = if ds.path.is_dir() {
                format!("{}/*.parquet", ds.path.display())
            } else {
                ds.path.display().to_string()
            };
            let reader = match ds.format {
                DataFormat::Csv => "read_csv_auto",
                _ => "read_parquet",
            };
            format!(
                "CREATE OR REPLACE VIEW input AS SELECT * FROM {reader}('{}');",
                common::esc_sql(&src)
            )
        });

        let mut script = format!(
            "SET memory_limit='{}'; SET threads={threads}; ",
            common::esc_sql(&memory_limit)
        );
        if let Some(view) = input_view {
            script.push_str(&view);
            script.push(' ');
        }
        script.push_str(&format!(
            "COPY ({sql}) TO '{}' (FORMAT PARQUET, COMPRESSION ZSTD);",
            common::esc_sql(&out.display().to_string())
        ));

        let t = std::time::Instant::now();
        Self::run_cli(&bin, &script)?;

        // 结果行数（read_parquet count 走元数据，秒级）
        let count_sql = format!(
            "SELECT count(*) FROM read_parquet('{}');",
            common::esc_sql(&out.display().to_string())
        );
        let rows_out: i64 = Self::run_cli(&bin, &count_sql)?.trim().parse().unwrap_or(0);

        ctx.log(
            "info",
            &format!(
                "duckdb_query: {} 行 -> {} ({:.1}MB) in {:.1}s (mem={}, threads={})",
                rows_out,
                out.display(),
                common::file_size(&out) as f64 / 1048576.0,
                t.elapsed().as_secs_f64(),
                memory_limit,
                threads
            ),
        );

        let out_bytes = common::file_size(&out);
        Ok(Dataset {
            path: out,
            name,
            format: DataFormat::Parquet,
            rows: Some(rows_out.max(0) as u64),
            bytes: Some(out_bytes),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::path::{Path, PathBuf};

    struct TestCtx(PathBuf);
    impl RunContext for TestCtx {
        fn run_id(&self) -> &str {
            "t"
        }
        fn workdir(&self) -> &Path {
            &self.0
        }
        fn log(&self, _level: &str, _message: &str) {}
    }

    fn duckdb_available() -> bool {
        let bin = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| "duckdb".into());
        Command::new(bin)
            .arg("--version")
            .stdin(std::process::Stdio::null())
            .output()
            .is_ok_and(|o| o.status.success())
    }

    #[test]
    fn strip_ansi_removes_color_codes() {
        let input = "\u{1b}[90mParser Error:\u{1b}[00m syntax error";
        assert!(strip_ansi(input).starts_with("Parser Error"));
        assert!(!strip_ansi(input).contains('\u{1b}'));
    }

    #[test]
    fn query_via_cli_produces_parquet() {
        if !duckdb_available() {
            eprintln!("duckdb CLI 不可用，跳过（设 DUCKDB_BIN 指定路径）");
            return;
        }
        let dir = std::env::temp_dir().join(format!(
            "dbops-dq-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("in.csv"),
            "dt,area,orders\n20260101,370600,3\n20260101,370612,5\n",
        )
        .unwrap();

        let ctx = TestCtx(dir.clone());
        let q = DuckdbQuery;
        let upstream = Dataset {
            path: dir.join("in.csv"),
            name: "src".into(),
            format: DataFormat::Csv,
            rows: Some(2),
            bytes: None,
        };
        let out = q
            .run(
                &ctx,
                std::slice::from_ref(&upstream),
                &json!({
                    "sql": "SELECT area, sum(orders) AS total FROM input GROUP BY area ORDER BY area",
                    "input": "src",
                    "memory_limit": "1GB",
                    "threads": 2,
                    "output": dir.join("agg.parquet").display().to_string(),
                    "name": "agg"
                }),
            )
            .expect("query should succeed");

        assert_eq!(out.name, "agg");
        assert_eq!(out.rows, Some(2));
        assert!(out.path.exists());

        // 结果内容核验：CLI 读回两行汇总
        let bin = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| "duckdb".into());
        let check = DuckdbQuery::run_cli(
            &bin,
            &format!("SELECT * FROM read_parquet('{}');", out.path.display()),
        )
        .unwrap_or_default();
        assert!(check.contains("370600"), "check: {check}");
        assert!(check.contains("370612"), "check: {check}");
        // GROUP BY area：每区一行，370600→3、370612→5（CSV 输出为 3.0/5.0）
        assert!(check.contains("3.0"), "check: {check}");
        assert!(check.contains("5.0"), "check: {check}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
