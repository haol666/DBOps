//! parquet_write：CSV/Parquet 工件 → Parquet（通用转换）。
//!
//! params:
//! - `input`（必填）：上游数据集名
//! - `output`：输出文件或目录（默认 `<workdir>/parquet_write/<input>.parquet`）
//! - `name`：输出数据集名（默认沿用输入名）
//!
//! 目录型输入（多文件）会合并为单 parquet。

use crate::common;
use dbops_core::{DataFormat, Dataset, Error, Result, RunContext, Step};
use polars::prelude::*;
use serde_json::Value;
use std::path::{Path, PathBuf};

pub struct ParquetWrite;

fn scan_any(path: &Path, format: DataFormat) -> Result<LazyFrame> {
    match format {
        DataFormat::Parquet => {
            let pattern = if path.is_dir() {
                format!("{}/*.parquet", path.display())
            } else {
                path.display().to_string()
            };
            LazyFrame::scan_parquet(PlRefPath::new(pattern.as_str()), ScanArgsParquet::default())
                .map_err(|e| Error::Exec(format!("scan_parquet {pattern}: {e}")))
        }
        DataFormat::Csv => {
            let pattern = if path.is_dir() {
                format!("{}/*.csv", path.display())
            } else {
                path.display().to_string()
            };
            LazyCsvReader::new(PlRefPath::new(pattern.as_str()))
                .with_has_header(true)
                .with_ignore_errors(true)
                .finish()
                .map_err(|e| Error::Exec(format!("scan_csv {pattern}: {e}")))
        }
        _ => Err(Error::Exec(format!(
            "parquet_write 不支持输入格式 {:?}（{}）",
            format,
            path.display()
        ))),
    }
}

impl Step for ParquetWrite {
    fn kind(&self) -> &'static str {
        "parquet_write"
    }
    fn inputs(&self, _ctx: &dyn RunContext, params: &Value) -> Vec<String> {
        common::param_str(params, "input")
            .map(|s| vec![s])
            .unwrap_or_default()
    }
    fn run(&self, ctx: &dyn RunContext, upstream: &[Dataset], params: &Value) -> Result<Dataset> {
        let src = upstream
            .first()
            .ok_or_else(|| Error::Exec("parquet_write 缺少上游数据集".into()))?;
        let name = common::param_str(params, "name").unwrap_or_else(|| src.name.clone());
        let out_path = match common::param_str(params, "output") {
            Some(p) => {
                let p = PathBuf::from(p);
                if p.is_dir() || p.extension().is_none() {
                    common::ensure_dir(&p)?.join(format!("{name}.parquet"))
                } else {
                    if let Some(parent) = p.parent() {
                        common::ensure_dir(parent)?;
                    }
                    p
                }
            }
            None => {
                let dir = ctx.workdir().join("parquet_write");
                common::ensure_dir(&dir)?.join(format!("{name}.parquet"))
            }
        };

        let t = std::time::Instant::now();
        let lf = scan_any(&src.path, src.format.clone())?;
        let mut df = lf
            .collect()
            .map_err(|e| Error::Exec(format!("parquet_write 读取: {e}")))?;
        let rows = df.height() as u64;
        let mut file = std::fs::File::create(&out_path)?;
        ParquetWriter::new(&mut file)
            .with_compression(ParquetCompression::Zstd(None))
            .finish(&mut df)
            .map_err(|e| Error::Exec(format!("写 parquet {}: {e}", out_path.display())))?;
        ctx.log(
            "info",
            &format!(
                "parquet_write: {} 行 -> {} ({:.1}MB) in {:.1}s",
                rows,
                out_path.display(),
                common::file_size(&out_path) as f64 / 1048576.0,
                t.elapsed().as_secs_f64()
            ),
        );

        let out_bytes = common::file_size(&out_path);
        Ok(Dataset {
            path: out_path,
            name,
            format: DataFormat::Parquet,
            rows: Some(rows),
            bytes: Some(out_bytes),
        })
    }
}
