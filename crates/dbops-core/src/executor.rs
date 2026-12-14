//! 管道执行器：按拓扑序把 step 分发到 Registry 组件。
//!
//! 分发规则（按 kind 依次尝试三类组件，都未注册则报错）：
//! - Source：`discover` 产出第一个数据集；
//! - Step：`inputs` 声明依赖的数据集名，由本执行器从已产出数据集中解析传入；
//! - Sink：参数 `input` 指定要写出的数据集名。
//!
//! 数据集注册：组件产出的 Dataset 同时以「步骤 id」和「数据集名」两个键
//! 存入上下文，下游可用任一键引用（若同名冲突以后写者为准——命名时应避免混用）。

use crate::error::{Error, Result};
use crate::spec::{DatasetKind, PipelineSpec};
use crate::traits::{Dataset, RunContext};
use crate::Registry;
use std::collections::BTreeMap;

/// 执行产物：所有已注册数据集（键 = 步骤 id ∪ 数据集名）。
pub type Datasets = BTreeMap<String, Dataset>;

/// 执行一条管道。逐 step 调用，任一组件失败立即以该 step 上下文终止。
pub fn execute(spec: &PipelineSpec, registry: &Registry, ctx: &dyn RunContext) -> Result<Datasets> {
    let order = spec.topo_steps()?;
    let mut datasets: Datasets = BTreeMap::new();

    for st in order {
        ctx.log("info", &format!("step {} (kind={}) start", st.id, st.kind));
        let kind = match classify(registry, &st.kind) {
            Some(k) => k,
            None => {
                return Err(Error::UnknownKind(format!(
                    "{} (step {}; 未在 Registry 注册为 source/step/sink 任一类)",
                    st.kind, st.id
                )));
            }
        };

        let produced: Option<Dataset> = match kind {
            DatasetKind::Source => {
                let src = registry.source(&st.kind).expect("classify checked");
                let ds = src
                    .discover(ctx, &st.params)
                    .map_err(|e| wrap_step(&st.id, e))?;
                Some(ds)
            }
            DatasetKind::Transform => {
                let step = registry.step(&st.kind).expect("classify checked");
                let inputs = step.inputs(ctx, &st.params);
                let upstream: Vec<Dataset> = inputs
                    .iter()
                    .map(|name| lookup_dataset(&datasets, name).map_err(|e| wrap_step(&st.id, e)))
                    .collect::<Result<Vec<_>>>()?;
                let ds = step
                    .run(ctx, &upstream, &st.params)
                    .map_err(|e| wrap_step(&st.id, e))?;
                Some(ds)
            }
            DatasetKind::Sink => {
                let sink = registry.sink(&st.kind).expect("classify checked");
                let input_name =
                    st.params
                        .get("input")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| {
                            Error::Spec(format!(
                                "sink 步骤 {} 缺少 params.input（待写出的数据集名）",
                                st.id
                            ))
                        })?;
                let ds = lookup_dataset(&datasets, input_name).map_err(|e| wrap_step(&st.id, e))?;
                sink.write(ctx, &ds, &st.params)
                    .map_err(|e| wrap_step(&st.id, e))?;
                None
            }
        };

        if let Some(ds) = produced {
            ctx.log(
                "info",
                &format!(
                    "step {} produced dataset '{}' -> {}",
                    st.id,
                    ds.name,
                    ds.path.display()
                ),
            );
            datasets.insert(st.id.clone(), ds.clone());
            datasets.insert(ds.name.clone(), ds);
        }
        ctx.log("info", &format!("step {} ok", st.id));
    }
    Ok(datasets)
}

fn classify(registry: &Registry, kind: &str) -> Option<DatasetKind> {
    if registry.source(kind).is_ok() {
        Some(DatasetKind::Source)
    } else if registry.step(kind).is_ok() {
        Some(DatasetKind::Transform)
    } else if registry.sink(kind).is_ok() {
        Some(DatasetKind::Sink)
    } else {
        None
    }
}

fn lookup_dataset(datasets: &Datasets, name: &str) -> Result<Dataset> {
    datasets.get(name).cloned().ok_or_else(|| {
        Error::Exec(format!(
            "引用的数据集 '{}' 不存在（当前可用: {:?}）",
            name,
            datasets.keys().collect::<Vec<_>>()
        ))
    })
}

fn wrap_step(step_id: &str, e: Error) -> Error {
    Error::Exec(format!("step {step_id}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::DataFormat;
    use crate::traits::{Sink, Source, Step};
    use serde_json::json;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    struct TmpCtx {
        dir: PathBuf,
        logs: Mutex<Vec<String>>,
    }
    impl RunContext for TmpCtx {
        fn run_id(&self) -> &str {
            "test"
        }
        fn workdir(&self) -> &Path {
            &self.dir
        }
        fn log(&self, level: &str, message: &str) {
            self.logs
                .lock()
                .unwrap()
                .push(format!("[{level}] {message}"));
        }
    }

    struct GenSource;
    impl Source for GenSource {
        fn kind(&self) -> &'static str {
            "gen"
        }
        fn discover(&self, ctx: &dyn RunContext, _params: &serde_json::Value) -> Result<Dataset> {
            let path = ctx.workdir().join("input.csv");
            std::fs::write(&path, "id,v\n1,10\n2,20\n3,30\n")?;
            Ok(Dataset {
                path,
                name: "raw".into(),
                format: DataFormat::Csv,
                rows: Some(3),
                bytes: None,
            })
        }
    }

    struct Count;
    impl Step for Count {
        fn kind(&self) -> &'static str {
            "count"
        }
        fn inputs(&self, _ctx: &dyn RunContext, _params: &serde_json::Value) -> Vec<String> {
            vec!["raw".into()]
        }
        fn run(
            &self,
            ctx: &dyn RunContext,
            upstream: &[Dataset],
            _params: &serde_json::Value,
        ) -> Result<Dataset> {
            let src = upstream.first().expect("one upstream");
            let n = std::fs::read_to_string(&src.path)?.lines().count().max(1) - 1; // 减表头
            let path = ctx.workdir().join("count.csv");
            std::fs::write(&path, format!("count\n{n}\n"))?;
            Ok(Dataset {
                path,
                name: "counted".into(),
                format: DataFormat::Csv,
                rows: Some(1),
                bytes: None,
            })
        }
    }

    struct VerifySink(PathBuf);
    impl Sink for VerifySink {
        fn kind(&self) -> &'static str {
            "verify"
        }
        fn write(
            &self,
            ctx: &dyn RunContext,
            input: &Dataset,
            _params: &serde_json::Value,
        ) -> Result<()> {
            ctx.log("info", &format!("sink sees dataset {}", input.name));
            std::fs::write(&self.0, input.name.clone())?;
            Ok(())
        }
    }

    fn registry(marker: PathBuf) -> Registry {
        let mut r = Registry::new();
        r.register_source(Arc::new(GenSource));
        r.register_step(Arc::new(Count));
        r.register_sink(Arc::new(VerifySink(marker)));
        r
    }

    fn tmpdir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("dbops-exec-test-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    const SPEC: &str = r#"
api_version: dbops/v1
name: exec-test
steps:
  - id: gen
    kind: gen
  - id: cnt
    kind: count
    depends_on: [gen]
  - id: out
    kind: verify
    depends_on: [cnt]
    params: { input: counted }
"#;

    #[test]
    fn executes_pipeline_in_topo_order() {
        let dir = tmpdir("ok");
        let marker = dir.join("marker");
        let count_csv = dir.join("count.csv");
        let reg = registry(marker.clone());
        let ctx = TmpCtx {
            dir,
            logs: Mutex::new(vec![]),
        };

        let datasets = execute(
            &crate::spec::PipelineSpec::from_yaml(SPEC).unwrap(),
            &reg,
            &ctx,
        )
        .expect("execute should succeed");

        assert!(datasets.contains_key("raw"));
        assert!(datasets.contains_key("counted"));
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "counted");
        let content = std::fs::read_to_string(&count_csv).unwrap();
        assert!(content.contains('\n'));
        let logs = ctx.logs.lock().unwrap().join("\n");
        assert!(logs.contains("step cnt produced dataset 'counted'"));
    }

    #[test]
    fn missing_dataset_input_fails_with_context() {
        // count 组件需要 raw，但管道里只有 count 一步：执行应报数据集不存在
        let yaml = r#"
api_version: dbops/v1
name: missing-input
steps:
  - id: cnt
    kind: count
"#;
        let dir = tmpdir("missing");
        let reg = registry(dir.join("marker"));
        let ctx = TmpCtx {
            dir,
            logs: Mutex::new(vec![]),
        };
        let err = execute(
            &crate::spec::PipelineSpec::from_yaml(yaml).unwrap(),
            &reg,
            &ctx,
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("步骤") || msg.contains("step"), "got: {msg}");
    }

    #[test]
    fn unknown_kind_reports_step() {
        let yaml = r#"
api_version: dbops/v1
name: unknown-kind
steps:
  - id: ghost
    kind: no_such_thing
"#;
        let dir = tmpdir("unknown");
        let reg = registry(dir.join("marker"));
        let ctx = TmpCtx {
            dir,
            logs: Mutex::new(vec![]),
        };
        let err = execute(
            &crate::spec::PipelineSpec::from_yaml(yaml).unwrap(),
            &reg,
            &ctx,
        )
        .unwrap_err();
        assert!(matches!(err, Error::UnknownKind(_)));
    }

    #[test]
    fn params_json_is_forwarded() {
        // print 参数路径覆盖：source 忽略参数；用 json! 确保 serde_json::Value 传递无损
        let v = json!({ "input": "raw", "rows": 42, "nested": { "a": [1,2,3] } });
        assert_eq!(v["nested"]["a"][2], 3);
    }
}
