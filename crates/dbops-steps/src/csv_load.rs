//! csv_load：GB18030/UTF-8 CSV → Parquet。
//!
//! params:
//! - `path`（必填）：glob，如 `data/订单发起/*.csv`
//! - `encoding`：`gb18030`（默认）/ `utf-8`
//! - `delimiter`：默认 `,`
//! - `output_dir`：parquet 输出目录（默认 `<workdir>/csv_load`）
//! - `name`：数据集名（默认 `staged`）
//!
//! 每文件独立处理（转码 → Polars 解析 → 写 parquet），内存与单文件体量绑定；
//! 输出目录供下游 scan/read_parquet 直接消费。

use crate::common;
use dbops_core::{DataFormat, Dataset, Error, Result, RunContext, Source};
use polars::prelude::*;
use polars_utils::pl_path::PlRefPath;
use serde_json::Value;
use std::path::{Path, PathBuf};

pub struct CsvLoad;

impl CsvLoad {
    fn convert_one(
        src: &Path,
        tmp_dir: &Path,
        out_dir: &Path,
        encoding: &str,
        delimiter: u8,
    ) -> Result<PathBuf> {
        let stem = src
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "file".into());
        let normalized =
            common::decode_to_utf8(src, encoding, &tmp_dir.join(format!("{stem}.utf8.csv")))?;

        let lf = LazyCsvReader::new(PlRefPath::new(normalized.as_path().display().to_string()))
            .with_has_header(true)
            .with_separator(delimiter)
            .with_infer_schema_length(Some(500))
            .with_ignore_errors(true)
            .finish()
            .map_err(|e| Error::Exec(format!("polars 解析 {}: {e}", src.display())))?;
        let mut df = lf
            .collect()
            .map_err(|e| Error::Exec(format!("polars 读取 {}: {e}", src.display())))?;

        let out = out_dir.join(format!("{stem}.parquet"));
        let mut file = std::fs::File::create(&out)?;
        ParquetWriter::new(&mut file)
            .with_compression(ParquetCompression::Zstd(None))
            .finish(&mut df)
            .map_err(|e| Error::Exec(format!("写 parquet {}: {e}", out.display())))?;
        Ok(out)
    }
}

impl Source for CsvLoad {
    fn kind(&self) -> &'static str {
        "csv_load"
    }
    fn discover(&self, ctx: &dyn RunContext, params: &Value) -> Result<Dataset> {
        let pattern = common::require_str(params, "path", "csv_load")?;
        let encoding = common::param_str(params, "encoding").unwrap_or_else(|| "gb18030".into());
        let delimiter = common::param_str(params, "delimiter")
            .and_then(|s| s.bytes().next())
            .unwrap_or(b',');
        let name = common::param_str(params, "name").unwrap_or_else(|| "staged".into());
        let workers = common::param_u64(params, "workers").unwrap_or(1).max(1) as usize;
        let out_dir = match common::param_str(params, "output_dir") {
            Some(p) => PathBuf::from(p),
            None => ctx.workdir().join("csv_load"),
        };
        common::ensure_dir(&out_dir)?;
        let tmp_dir = ctx.workdir().join("_utf8");
        common::ensure_dir(&tmp_dir)?;

        let files = common::expand_glob(&pattern)?;
        ctx.log(
            "info",
            &format!(
                "csv_load: {} 个文件, encoding={encoding}, workers={workers} -> {}",
                files.len(),
                out_dir.display()
            ),
        );

        let t_all = std::time::Instant::now();
        let results = common::parallel_map(&files, workers, |f| {
            let sz = common::file_size(f);
            let t = std::time::Instant::now();
            let out = Self::convert_one(f, &tmp_dir, &out_dir, &encoding, delimiter)?;
            ctx.log(
                "info",
                &format!(
                    "csv_load: {} ({:.1}MB) -> {} ({:.1}MB) in {:.1}s",
                    f.file_name()
                        .map(|s| s.to_string_lossy().to_string())
                        .unwrap_or_default(),
                    sz as f64 / 1048576.0,
                    out.file_name()
                        .map(|s| s.to_string_lossy().to_string())
                        .unwrap_or_default(),
                    common::file_size(&out) as f64 / 1048576.0,
                    t.elapsed().as_secs_f64()
                ),
            );
            Ok((out, sz))
        })?;
        let _ = std::fs::remove_dir_all(&tmp_dir);
        let total_bytes: u64 = results.iter().map(|r| r.1).sum();
        let parquet_bytes: u64 = results.iter().map(|r| common::file_size(&r.0)).sum();
        ctx.log(
            "info",
            &format!(
                "csv_load: done, {} 文件 {:.1}MB 输入 -> {:.1}MB parquet, {:.0}s",
                files.len(),
                total_bytes as f64 / 1048576.0,
                parquet_bytes as f64 / 1048576.0,
                t_all.elapsed().as_secs_f64()
            ),
        );

        Ok(Dataset {
            path: out_dir,
            name,
            format: DataFormat::Parquet,
            rows: None,
            bytes: Some(total_bytes),
        })
    }
}
