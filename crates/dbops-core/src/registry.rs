//! 组件注册中心 —— 对应 NXIN 的责任链 Factory。
//!
//! 新增组件不改执行器：实现 trait（kind 命名与 YAML steps[].kind 对齐）、
//! 注册进 Registry 即可。执行器按 kind 查表分发。

use crate::error::{Error, Result};
use crate::traits::{Sink, Source, Step};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Default)]
pub struct Registry {
    sources: BTreeMap<String, Arc<dyn Source>>,
    steps: BTreeMap<String, Arc<dyn Step>>,
    sinks: BTreeMap<String, Arc<dyn Sink>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_source(&mut self, source: Arc<dyn Source>) -> &mut Self {
        self.sources.insert(source.kind().to_string(), source);
        self
    }

    pub fn register_step(&mut self, step: Arc<dyn Step>) -> &mut Self {
        self.steps.insert(step.kind().to_string(), step);
        self
    }

    pub fn register_sink(&mut self, sink: Arc<dyn Sink>) -> &mut Self {
        self.sinks.insert(sink.kind().to_string(), sink);
        self
    }

    pub fn source(&self, kind: &str) -> Result<Arc<dyn Source>> {
        self.sources
            .get(kind)
            .cloned()
            .ok_or_else(|| Error::UnknownKind(kind.to_string()))
    }

    pub fn step(&self, kind: &str) -> Result<Arc<dyn Step>> {
        self.steps
            .get(kind)
            .cloned()
            .ok_or_else(|| Error::UnknownKind(kind.to_string()))
    }

    pub fn sink(&self, kind: &str) -> Result<Arc<dyn Sink>> {
        self.sinks
            .get(kind)
            .cloned()
            .ok_or_else(|| Error::UnknownKind(kind.to_string()))
    }

    pub fn source_kinds(&self) -> Vec<String> {
        self.sources.keys().cloned().collect()
    }

    pub fn step_kinds(&self) -> Vec<String> {
        self.steps.keys().cloned().collect()
    }

    pub fn sink_kinds(&self) -> Vec<String> {
        self.sinks.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Result;
    use crate::spec::DataFormat;
    use crate::traits::{Dataset, RunContext, Sink, Source, Step};
    use serde_json::json;
    use std::path::{Path, PathBuf};

    struct NoopSource;
    impl Source for NoopSource {
        fn kind(&self) -> &'static str {
            "noop_source"
        }
        fn discover(&self, ctx: &dyn RunContext, _params: &serde_json::Value) -> Result<Dataset> {
            Ok(Dataset {
                path: PathBuf::from(ctx.workdir()).join("noop.csv"),
                name: "noop".into(),
                format: DataFormat::Csv,
                rows: None,
                bytes: None,
            })
        }
    }

    struct NoopStep;
    impl Step for NoopStep {
        fn kind(&self) -> &'static str {
            "noop_step"
        }
        fn inputs(&self, _ctx: &dyn RunContext, _params: &serde_json::Value) -> Vec<String> {
            vec![]
        }
        fn run(
            &self,
            _ctx: &dyn RunContext,
            upstream: &[Dataset],
            _params: &serde_json::Value,
        ) -> Result<Dataset> {
            Ok(upstream
                .first()
                .cloned()
                .expect("upstream dataset required"))
        }
    }

    struct NullCtx(PathBuf);
    impl RunContext for NullCtx {
        fn run_id(&self) -> &str {
            "test-run"
        }
        fn workdir(&self) -> &Path {
            &self.0
        }
        fn log(&self, _level: &str, _message: &str) {}
    }

    #[test]
    fn register_and_lookup() {
        let mut reg = Registry::new();
        reg.register_source(Arc::new(NoopSource));
        reg.register_step(Arc::new(NoopStep));

        assert!(reg.source("noop_source").is_ok());
        assert!(reg.step("noop_step").is_ok());
        assert!(matches!(reg.source("ghost"), Err(Error::UnknownKind(_))));
        assert_eq!(reg.source_kinds(), vec!["noop_source".to_string()]);
    }

    #[test]
    fn dispatch_runs_component() {
        let mut reg = Registry::new();
        reg.register_source(Arc::new(NoopSource));
        reg.register_step(Arc::new(NoopStep));

        let ctx = NullCtx(PathBuf::from("/tmp/dbops-test"));
        let src = reg.source("noop_source").unwrap();
        let ds = src
            .discover(&ctx, &json!({}))
            .expect("discover should succeed");
        assert_eq!(ds.format, DataFormat::Csv);

        let step = reg.step("noop_step").unwrap();
        let out = step
            .run(&ctx, std::slice::from_ref(&ds), &json!({}))
            .expect("step should succeed");
        assert_eq!(out.path, ds.path);
    }

    // Sink trait 编译期占位验证
    #[allow(dead_code)]
    fn _sink_object_safe(_: &dyn Sink) {}
}
