//! 管道 dry-run 验证器：不执行组件，静态检查管道可运行性。
//!
//! 检查项：
//! 1. 结构（复用 spec.validate：版本/命名/DAG）
//! 2. 每个 step 的 kind 已在 Registry 注册
//! 3. 声明的数据集引用可解析（Source 产出、下游 input 存在）
//! 4. glob 路径是否有匹配文件（可选，`check_paths: false` 跳过——定时管道
//!    可能指向尚未生成的文件）
//! 5. duckdb_query 的 SQL 是否能被 sqlparser 解析（语法级）
//!
//! 返回问题列表（空 = 通过）。所有信息一次性返回，前端逐条展示。

use crate::state::AppState;
use dbops_core::{Dataset, PipelineSpec};
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct Issue {
    pub level: Level,
    pub step_id: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    Error,
    Warning,
}

/// 对一条 spec 做全量 dry-run 检查。
pub fn validate(state: &AppState, spec: &PipelineSpec, check_paths: bool) -> Vec<Issue> {
    let mut issues = vec![];

    // 1. 结构
    if let Err(e) = spec.validate() {
        issues.push(Issue {
            level: Level::Error,
            step_id: None,
            message: format!("管道结构: {e}"),
        });
        return issues; // 结构错误时后续检查无意义
    }

    // 2/3. 逐 step
    let mut produced: Vec<String> = vec![]; // 可引用的数据集（步骤 id ∪ 数据集名）
    for st in spec.topo_steps().unwrap_or_default() {
        let in_steps = st.depends_on.iter().any(|d| produced.contains(d));
        // kind 注册检查（三类任一命中即可）
        let reg = &state.registry;
        let known = reg.source(&st.kind).is_ok()
            || reg.step(&st.kind).is_ok()
            || reg.sink(&st.kind).is_ok();
        if !known {
            issues.push(Issue {
                level: Level::Error,
                step_id: Some(st.id.clone()),
                message: format!("kind '{}' 未注册（可用: {:?})", st.kind, {
                    let mut all = reg.source_kinds();
                    all.extend(reg.step_kinds());
                    all.extend(reg.sink_kinds());
                    all
                }),
            });
            continue;
        }

        // 组件类型推断 + 数据集引用
        if reg.source(&st.kind).is_ok() {
            // Source：产出名真相在组件内部（params.name → 组件静态声明 → 回退）
            let ds_name = static_output_name(reg.source(&st.kind).ok().as_deref(), &st.params)
                .unwrap_or_else(|| "staged".into());
            produced.push(ds_name);
            produced.push(st.id.clone());

            // path 存在性（Source 特有）
            if check_paths {
                if let Some(pattern) = st.params.get("path").and_then(|v| v.as_str()) {
                    match glob::glob(pattern) {
                        Ok(paths) => {
                            if !paths.filter_map(|p| p.ok()).any(|p| p.is_file()) {
                                issues.push(Issue {
                                    level: Level::Warning,
                                    step_id: Some(st.id.clone()),
                                    message: format!(
                                        "glob 无匹配文件（定时管道可忽略）: {pattern}"
                                    ),
                                });
                            }
                        }
                        Err(_) => issues.push(Issue {
                            level: Level::Error,
                            step_id: Some(st.id.clone()),
                            message: format!("glob 表达式非法: {pattern}"),
                        }),
                    }
                }
            }
        } else if reg.step(&st.kind).is_ok() {
            // Step：params.input 或 inputs() 声明
            let declared: Vec<String> = st
                .params
                .get("input")
                .map(|v| {
                    v.as_str()
                        .map(|s| vec![s.to_string()])
                        .or_else(|| {
                            v.as_array().map(|a| {
                                a.iter()
                                    .filter_map(|x| x.as_str().map(String::from))
                                    .collect()
                            })
                        })
                        .unwrap_or_default()
                })
                .unwrap_or_default();
            if declared.is_empty() {
                // duckdb_query 无 input 也合法（直接 read_parquet 全路径）
                if st.kind != "duckdb_query" {
                    issues.push(Issue {
                        level: Level::Error,
                        step_id: Some(st.id.clone()),
                        message: "缺少 params.input（上游数据集名）".into(),
                    });
                }
            } else {
                for name in &declared {
                    if !produced.contains(name) {
                        issues.push(Issue {
                            level: Level::Error,
                            step_id: Some(st.id.clone()),
                            message: format!(
                                "引用数据集 '{name}' 不存在（当前可用: {produced:?}）"
                            ),
                        });
                    }
                }
            }
            let out_name = static_step_output_name(reg.step(&st.kind).ok().as_deref(), &st.params)
                .unwrap_or_else(|| "query".into());
            produced.push(out_name);
            produced.push(st.id.clone());
        } else if reg.sink(&st.kind).is_ok() {
            let input = st
                .params
                .get("input")
                .and_then(|v| v.as_str())
                .map(String::from);
            match input {
                Some(name) if produced.contains(&name) => {}
                Some(name) => issues.push(Issue {
                    level: Level::Error,
                    step_id: Some(st.id.clone()),
                    message: format!("写出目标数据集 '{name}' 不存在（可用: {produced:?}）"),
                }),
                None => issues.push(Issue {
                    level: Level::Error,
                    step_id: Some(st.id.clone()),
                    message: "缺少 params.input".into(),
                }),
            }
        }

        // SQL 语法级检查（duckdb_query）
        if st.kind == "duckdb_query" {
            if let Some(sql) = st.params.get("sql").and_then(|v| v.as_str()) {
                if let Err(e) = dbops_lineage::analyze(sql) {
                    issues.push(Issue {
                        level: Level::Error,
                        step_id: Some(st.id.clone()),
                        message: format!("SQL 语法: {e}"),
                    });
                }
            } else {
                issues.push(Issue {
                    level: Level::Error,
                    step_id: Some(st.id.clone()),
                    message: "duckdb_query 缺少 params.sql".into(),
                });
            }
        }

        // 孤立步骤（无依赖且无人依赖它、且不是 Source）
        if st.depends_on.is_empty()
            && !reg.source(&st.kind).is_ok()
            && !in_steps
            && spec.steps.len() > 1
        {
            issues.push(Issue {
                level: Level::Warning,
                step_id: Some(st.id.clone()),
                message: "步骤无依赖且无下游（孤立步骤）".into(),
            });
        }
    }

    issues
}

/// 产出名解析：params.name 优先，其次组件自身的静态声明（Source/Step 都有 output_name），
/// 都为 None 时由调用方回退到通用默认名。
fn static_output_name(
    src: Option<&(dyn dbops_core::Source)>,
    params: &serde_json::Value,
) -> Option<String> {
    if let Some(n) = params.get("name").and_then(|v| v.as_str()) {
        return Some(n.to_string());
    }
    src.and_then(|c| c.output_name(params))
}

/// Step 版本的产出名解析。
fn static_step_output_name(
    step: Option<&(dyn dbops_core::Step)>,
    params: &serde_json::Value,
) -> Option<String> {
    if let Some(n) = params.get("name").and_then(|v| v.as_str()) {
        return Some(n.to_string());
    }
    step.and_then(|c| c.output_name(params))
}

/// 血缘聚合：对管道内全部 duckdb_query 步骤解析，按管道视角返回。
pub fn pipeline_lineage(spec: &PipelineSpec) -> Vec<serde_json::Value> {
    let mut out = vec![];
    for st in &spec.steps {
        if st.kind != "duckdb_query" {
            continue;
        }
        let Some(sql) = st.params.get("sql").and_then(|v| v.as_str()) else {
            continue;
        };
        match dbops_lineage::analyze(sql) {
            Ok(l) => out.push(serde_json::json!({
                "step_id": st.id,
                "step_kind": st.kind,
                "sources": l.sources,
                "columns": l.column_lineage,
            })),
            Err(e) => out.push(serde_json::json!({
                "step_id": st.id,
                "step_kind": st.kind,
                "error": e.to_string(),
            })),
        }
    }
    out
}

// Dataset 引用辅助（保持 use 不被误删）
#[allow(dead_code)]
fn _dt(_d: &Dataset) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components;
    use crate::state::AppState;
    use dbops_core::PipelineSpec;

    fn state() -> AppState {
        let dir = std::env::temp_dir().join(format!("dbops-val-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        AppState::for_test(dir, components::default_registry())
    }

    const GOOD: &str = r#"
api_version: dbops/v1
name: val-good
steps:
  - id: gen
    kind: demo_source
    params: { rows: 3 }
  - id: cnt
    kind: count_rows
    depends_on: [gen]
    params: { input: demo }
  - id: out
    kind: print_sink
    depends_on: [cnt]
    params: { input: counted }
"#;

    #[test]
    fn good_pipeline_passes() {
        let s = state();
        let spec = PipelineSpec::from_yaml(GOOD).unwrap();
        let issues = validate(&s, &spec, false);
        assert!(issues.is_empty(), "issues: {issues:?}");
    }

    #[test]
    fn unknown_kind_and_missing_input() {
        let s = state();
        let bad = r#"
api_version: dbops/v1
name: val-bad
steps:
  - id: a
    kind: no_such_kind
  - id: b
    kind: count_rows
    depends_on: [a]
    params: { input: ghost }
"#;
        let spec = PipelineSpec::from_yaml(bad).unwrap();
        let issues = validate(&s, &spec, false);
        let errors: Vec<_> = issues
            .iter()
            .filter(|i| i.level == Level::Error)
            .map(|i| i.message.clone())
            .collect();
        assert!(errors.iter().any(|m| m.contains("未注册")), "{errors:?}");
        assert!(errors.iter().any(|m| m.contains("ghost")), "{errors:?}");
    }

    #[test]
    fn bad_sql_reported() {
        let s = state();
        let bad = r#"
api_version: dbops/v1
name: val-sql
steps:
  - id: q
    kind: duckdb_query
    params: { sql: "SELEKT bogus" }
"#;
        let spec = PipelineSpec::from_yaml(bad).unwrap();
        let issues = validate(&s, &spec, false);
        assert!(issues
            .iter()
            .any(|i| i.level == Level::Error && i.message.contains("SQL")));
    }

    #[test]
    fn lineage_extraction_from_pipeline() {
        let yaml = r#"
api_version: dbops/v1
name: val-lin
steps:
  - id: lake
    kind: xlsb_load
    params: { path: /tmp/x/*.xlsb, name: staged }
  - id: agg
    kind: duckdb_query
    depends_on: [lake]
    params:
      input: staged
      sql: "SELECT area, count(*) AS n FROM input GROUP BY area"
      name: agg
"#;
        let spec = PipelineSpec::from_yaml(yaml).unwrap();
        let lin = pipeline_lineage(&spec);
        assert_eq!(lin.len(), 1);
        assert_eq!(lin[0]["step_id"], "agg");
        assert_eq!(lin[0]["sources"], serde_json::json!(["input"]));
        let cols = lin[0]["columns"].as_array().unwrap();
        assert!(cols.iter().any(|c| c["target_column"] == "n"));
    }
}
