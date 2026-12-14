//! dbops-steps：DBOps 数据处理步骤集。
//!
//! M2 组件（同一 trait 契约，执行器无感知差异）：
//! - [`csv_load`]   Source：GB18030/UTF-8 CSV → Parquet（分文件流式转码）
//! - [`xlsb_load`]  Source：XLSB/XLSX → Parquet（calamine，轨迹数据用）
//! - [`parquet_write`] Step：CSV/Parquet 工件 → Parquet（通用转换）
//! - [`duckdb_query`]  Step：DuckDB SQL（直接 read_parquet）→ Parquet，首个 Engine 实现
//! - [`xlsx_export`]   Sink：Parquet/CSV → XLSX（rust_xlsxwriter）
//!
//! 参数一律从 `params: serde_json::Value` 读取，未知参数忽略。

mod common;
mod csv_load;
mod duckdb_query;
mod parquet_write;
mod xlsb_load;
mod xlsx_export;

use dbops_core::Registry;
use std::sync::Arc;

/// 注册全部 M2 组件。
pub fn register(r: &mut Registry) {
    r.register_source(Arc::new(csv_load::CsvLoad));
    r.register_source(Arc::new(xlsb_load::XlsbLoad));
    r.register_step(Arc::new(parquet_write::ParquetWrite));
    r.register_step(Arc::new(duckdb_query::DuckdbQuery));
    r.register_sink(Arc::new(xlsx_export::XlsxExport));
}
