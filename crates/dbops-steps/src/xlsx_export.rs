//! xlsx_export：Parquet/CSV → XLSX（rust_xlsxwriter）。
//!
//! params:
//! - `input`（必填）：上游数据集名
//! - `output`：xlsx 路径（默认 `<workdir>/export/<name>.xlsx`）
//! - `sheet`：工作表名（默认 `data`）
//! - `max_rows`：最多导出行数（默认 1048575，Excel 上限；聚合结果通常远小于此）

use crate::common;
use dbops_core::{DataFormat, Dataset, Error, Result, RunContext, Sink};
use polars::prelude::*;
use rust_xlsxwriter::Workbook;
use serde_json::Value;
use std::path::PathBuf;

pub struct XlsxExport;

fn scan_any(path: &std::path::Path, format: DataFormat) -> Result<LazyFrame> {
    match format {
        DataFormat::Parquet => {
            let pattern = if path.is_dir() {
                format!("{}/*.parquet", path.display())
            } else {
                path.display().to_string()
            };
            LazyFrame::scan_parquet(PlRefPath::new(pattern.as_str()), ScanArgsParquet::default())
                .map_err(|e| Error::Exec(format!("scan_parquet: {e}")))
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
                .map_err(|e| Error::Exec(format!("scan_csv: {e}")))
        }
        _ => Err(Error::Exec(format!(
            "xlsx_export 不支持输入格式 {format:?}"
        ))),
    }
}

impl Sink for XlsxExport {
    fn kind(&self) -> &'static str {
        "xlsx_export"
    }
    fn write(&self, ctx: &dyn RunContext, input: &Dataset, params: &Value) -> Result<()> {
        let name = common::param_str(params, "name").unwrap_or_else(|| input.name.clone());
        let sheet = common::param_str(params, "sheet").unwrap_or_else(|| "data".into());
        let max_rows = common::param_u64(params, "max_rows").unwrap_or(1_048_575) as usize;
        let out = match common::param_str(params, "output") {
            Some(p) => {
                let p = PathBuf::from(p);
                if let Some(parent) = p.parent() {
                    common::ensure_dir(parent)?;
                }
                p
            }
            None => {
                let dir = ctx.workdir().join("export");
                common::ensure_dir(&dir)?.join(format!("{name}.xlsx"))
            }
        };

        let t = std::time::Instant::now();
        let mut df = scan_any(&input.path, input.format.clone())?
            .limit(max_rows as u32)
            .collect()
            .map_err(|e| Error::Exec(format!("xlsx_export 读取: {e}")))?;

        let mut wb = Workbook::new();
        let ws = wb.add_worksheet();
        ws.set_name(&sheet)
            .map_err(|e| Error::Exec(format!("工作表名非法: {e}")))?;

        // 表头
        for (c, col_name) in df.get_column_names().iter().enumerate() {
            ws.write_string(0, c as u16, col_name.as_str())
                .map_err(|e| Error::Exec(format!("写表头: {e}")))?;
        }

        let ncols = df.width();
        let height = df.height();
        for r in 0..height {
            let row_idx = (r + 1) as u32;
            for c in 0..ncols {
                let v = df
                    .get_row(r)
                    .map_err(|e| Error::Exec(format!("取行 {r}: {e}")))?
                    .0
                    .get(c)
                    .cloned()
                    .unwrap_or(AnyValue::Null);
                let col = c as u16;
                match v {
                    AnyValue::Null => {}
                    AnyValue::Int64(i) => {
                        ws.write_number(row_idx, col, i as f64)
                            .map_err(|e| Error::Exec(format!("写数值: {e}")))?;
                    }
                    AnyValue::Int32(i) => {
                        ws.write_number(row_idx, col, i as f64)
                            .map_err(|e| Error::Exec(format!("写数值: {e}")))?;
                    }
                    AnyValue::UInt64(u) => {
                        ws.write_number(row_idx, col, u as f64)
                            .map_err(|e| Error::Exec(format!("写数值: {e}")))?;
                    }
                    AnyValue::Float64(f) => {
                        ws.write_number(row_idx, col, f)
                            .map_err(|e| Error::Exec(format!("写数值: {e}")))?;
                    }
                    AnyValue::Boolean(b) => {
                        ws.write_boolean(row_idx, col, b)
                            .map_err(|e| Error::Exec(format!("写布尔: {e}")))?;
                    }
                    other => {
                        ws.write_string(row_idx, col, other.to_string().as_str())
                            .map_err(|e| Error::Exec(format!("写文本: {e}")))?;
                    }
                }
            }
        }

        wb.save(&out)
            .map_err(|e| Error::Exec(format!("保存 xlsx {}: {e}", out.display())))?;
        ctx.log(
            "info",
            &format!(
                "xlsx_export: {} 行 × {} 列 -> {} ({:.1}KB) in {:.1}s",
                height,
                ncols,
                out.display(),
                common::file_size(&out) as f64 / 1024.0,
                t.elapsed().as_secs_f64()
            ),
        );
        Ok(())
    }
}
