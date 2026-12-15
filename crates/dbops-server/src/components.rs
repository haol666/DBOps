//! 内置组件：M1 演示组件 + M2 数据处理步骤集。
//!
//! M1 演示（demo_source/count_rows/print_sink）打通「触发→执行→落历史→日志流」；
//! M2 数据处理组件来自 `dbops-steps`（csv_load/xlsb_load/parquet_write/
//! duckdb_query/xlsx_export），同一 trait 契约，执行器无感知差异。
//!
//! 组件参数一律从 `params: serde_json::Value` 读取，缺失走默认值。

use dbops_core::{Dataset, Error, Registry, Result, RunContext, Sink, Source, Step};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;

/// 构建默认注册表：M1 演示组件 + M2 数据处理组件。
pub fn default_registry() -> Registry {
    let mut r = Registry::new();
    r.register_source(Arc::new(DemoSource));
    r.register_step(Arc::new(CountRows));
    r.register_sink(Arc::new(PrintSink));
    dbops_steps::register(&mut r);
    r
}

// ---------------------------------------------------------------------------
// demo_source：生成 N 行示例 CSV（params: {rows: 5, sleep_ms: 0}）
// sleep_ms 用于演示/验证实时日志流（模拟耗时组件），生产管道勿用
// ---------------------------------------------------------------------------
struct DemoSource;

impl DemoSource {
    fn rows(params: &Value) -> usize {
        params.get("rows").and_then(Value::as_u64).unwrap_or(5) as usize
    }
    fn sleep_ms(params: &Value) -> u64 {
        params.get("sleep_ms").and_then(Value::as_u64).unwrap_or(0)
    }
    fn dataset_name(params: &Value) -> String {
        params
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| "demo".into())
    }
}

impl Source for DemoSource {
    fn kind(&self) -> &'static str {
        "demo_source"
    }
    fn output_name(&self, params: &Value) -> Option<String> {
        Some(Self::dataset_name(params))
    }
    fn discover(&self, ctx: &dyn RunContext, params: &Value) -> Result<Dataset> {
        let n = Self::rows(params);
        let wait = Self::sleep_ms(params);
        if wait > 0 {
            ctx.log(
                "info",
                &format!("demo_source sleeping {wait}ms (simulating slow source)"),
            );
            std::thread::sleep(std::time::Duration::from_millis(wait));
        }
        let mut buf = String::from("id,dt,value\n");
        for i in 1..=n {
            buf.push_str(&format!("{i},2026-01-01,{}\n", i * 10));
        }
        let path: PathBuf = ctx.workdir().join("demo.csv");
        std::fs::write(&path, buf.as_bytes())?;
        ctx.log("info", &format!("demo_source generated {n} rows"));
        Ok(Dataset {
            path,
            name: Self::dataset_name(params),
            format: dbops_core::DataFormat::Csv,
            rows: Some(n as u64),
            bytes: Some(buf.len() as u64),
        })
    }
}

// ---------------------------------------------------------------------------
// count_rows：读取上游数据集，统计行数（params: {input: <dataset>}）
// ---------------------------------------------------------------------------
struct CountRows;

impl CountRows {
    fn input_name(params: &Value) -> Result<String> {
        params
            .get("input")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| Error::Spec("count_rows 需要 params.input".into()))
    }
    fn dataset_name(params: &Value) -> String {
        params
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| "counted".into())
    }
}

impl Step for CountRows {
    fn kind(&self) -> &'static str {
        "count_rows"
    }
    fn output_name(&self, params: &Value) -> Option<String> {
        Some(Self::dataset_name(params))
    }
    fn inputs(&self, _ctx: &dyn RunContext, params: &Value) -> Vec<String> {
        Self::input_name(params)
            .map(|s| vec![s])
            .unwrap_or_default()
    }
    fn run(&self, ctx: &dyn RunContext, upstream: &[Dataset], params: &Value) -> Result<Dataset> {
        let src = upstream
            .first()
            .ok_or_else(|| Error::Exec("count_rows 缺少上游数据集".into()))?;
        let content = std::fs::read_to_string(&src.path)?;
        let rows = content.lines().count().saturating_sub(1); // 减表头
        let path: PathBuf = ctx.workdir().join("count.csv");
        std::fs::write(&path, format!("count\n{rows}\n"))?;
        ctx.log(
            "info",
            &format!("count_rows: {} has {rows} data rows", src.path.display()),
        );
        Ok(Dataset {
            path,
            name: Self::dataset_name(params),
            format: dbops_core::DataFormat::Csv,
            rows: Some(1),
            bytes: None,
        })
    }
}

// ---------------------------------------------------------------------------
// print_sink：把数据集信息写进运行日志（params: {input: <dataset>}）
// ---------------------------------------------------------------------------
struct PrintSink;

impl Sink for PrintSink {
    fn kind(&self) -> &'static str {
        "print_sink"
    }
    fn write(&self, ctx: &dyn RunContext, input: &Dataset, _params: &Value) -> Result<()> {
        let bytes = std::fs::metadata(&input.path).map(|m| m.len()).ok();
        ctx.log(
            "info",
            &format!(
                "print_sink: dataset '{}' at {} (rows={:?}, bytes={:?})",
                input.name,
                input.path.display(),
                input.rows,
                bytes
            ),
        );
        Ok(())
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

    fn tmpdir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("dbops-comp-test-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn full_chain_via_registry() {
        let reg = default_registry();
        let dir = tmpdir("chain");
        let (demo_csv, count_csv) = (dir.join("demo.csv"), dir.join("count.csv"));
        let ctx = TestCtx(dir);

        let src = reg.source("demo_source").unwrap();
        let ds = src.discover(&ctx, &json!({ "rows": 3 })).unwrap();
        assert_eq!(ds.rows, Some(3));

        let step = reg.step("count_rows").unwrap();
        let out = step
            .run(&ctx, std::slice::from_ref(&ds), &json!({ "input": "demo" }))
            .unwrap();
        assert_eq!(out.name, "counted");

        let sink = reg.sink("print_sink").unwrap();
        sink.write(&ctx, &out, &json!({})).unwrap();

        assert!(demo_csv.exists());
        assert!(count_csv.exists());
    }
}
