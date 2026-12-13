//! YAML 管道规范 —— DBOps 唯一的正式管道定义格式。
//!
//! 设计原则（架构不变量）：管道的加载、校验、调度逻辑只依赖本模块的
//! 数据结构与 [`crate::traits`] 的 trait，不感知任何具体组件实现。
//!
//! ```yaml
//! api_version: dbops/v1
//! name: sample
//! schedule:
//!   cron: "0 3 * * *"
//!   enabled: true
//! steps:
//!   - id: load
//!     kind: csv_load
//!     params: { path: data/raw/*.csv, encoding: gb18030 }
//!   - id: export
//!     kind: parquet_write
//!     depends_on: [load]
//!     params: { input: load }
//! ```

use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub const API_VERSION: &str = "dbops/v1";

/// 完整管道定义。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineSpec {
    pub api_version: String,
    /// 管道唯一名，小写字母/数字/连字符。
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// 定时调度；缺省表示仅手动触发。
    #[serde(default)]
    pub schedule: Option<Schedule>,
    /// 处理步骤列表，通过 depends_on 组成 DAG。
    pub steps: Vec<StepSpec>,
}

/// cron 调度配置（标准 5 段 cron：分 时 日 月 周）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    pub cron: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_true() -> bool {
    true
}

/// 单个处理步骤。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepSpec {
    /// 步骤内唯一标识，供 depends_on 与下游引用。
    pub id: String,
    /// 组件注册名（对应 Registry 中注册的 kind），如 csv_load、duckdb_query。
    pub kind: String,
    #[serde(default)]
    pub description: String,
    /// 上游步骤 id 列表（DAG 边）。
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// 组件参数，内容由具体组件定义。
    #[serde(default)]
    pub params: serde_json::Value,
}

impl PipelineSpec {
    /// 从 YAML 文本解析并校验。
    pub fn from_yaml(yaml: &str) -> Result<Self> {
        let spec: PipelineSpec = serde_yaml::from_str(yaml)?;
        spec.validate()?;
        Ok(spec)
    }

    /// 序列化为 YAML。
    pub fn to_yaml(&self) -> Result<String> {
        Ok(serde_yaml::to_string(self)?)
    }

    /// 结构校验：版本、命名、步骤唯一性、依赖存在性、DAG 无环。
    pub fn validate(&self) -> Result<()> {
        if self.api_version != API_VERSION {
            return Err(Error::Spec(format!(
                "unsupported api_version: {0}（当前仅支持 {API_VERSION}）",
                self.api_version
            )));
        }
        if self.name.is_empty()
            || !self
                .name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        {
            return Err(Error::Spec(format!(
                "管道名非法: {:?}（仅允许小写字母、数字、连字符）",
                self.name
            )));
        }
        if let Some(s) = &self.schedule {
            let fields = s.cron.split_whitespace().count();
            if fields != 5 {
                return Err(Error::Spec(format!(
                    "cron 必须为 5 段（分 时 日 月 周）: {:?}",
                    s.cron
                )));
            }
        }
        if self.steps.is_empty() {
            return Err(Error::Spec("steps 不能为空".into()));
        }
        let mut seen = BTreeSet::new();
        for st in &self.steps {
            if st.id.is_empty() {
                return Err(Error::Spec("步骤 id 不能为空".into()));
            }
            if st.kind.is_empty() {
                return Err(Error::Spec(format!("步骤 {} 缺少 kind", st.id)));
            }
            if !seen.insert(&st.id) {
                return Err(Error::Spec(format!("步骤 id 重复: {}", st.id)));
            }
        }
        for st in &self.steps {
            for dep in &st.depends_on {
                if !seen.contains(dep) {
                    return Err(Error::Spec(format!(
                        "步骤 {} 依赖不存在的步骤 {}",
                        st.id, dep
                    )));
                }
            }
        }
        // Kahn 拓扑排序检测环
        let mut indegree: BTreeMap<&str, usize> = BTreeMap::new();
        let mut outgoing: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for st in &self.steps {
            indegree.entry(st.id.as_str()).or_insert(0);
            for dep in &st.depends_on {
                *indegree.entry(st.id.as_str()).or_insert(0) += 1;
                outgoing.entry(dep.as_str()).or_default().push(&st.id);
            }
        }
        let mut queue: VecDeque<&str> = indegree
            .iter()
            .filter(|(_, &d)| d == 0)
            .map(|(id, _)| *id)
            .collect();
        let mut processed = 0usize;
        while let Some(id) = queue.pop_front() {
            processed += 1;
            if let Some(nexts) = outgoing.get(id) {
                for n in nexts {
                    let d = indegree.get_mut(n).expect("inconsistent indegree map");
                    *d -= 1;
                    if *d == 0 {
                        queue.push_back(n);
                    }
                }
            }
        }
        if processed != self.steps.len() {
            return Err(Error::Spec("DAG 存在环: 依赖关系未构成有向无环图".into()));
        }
        Ok(())
    }

    /// 按拓扑序返回步骤（同层按定义顺序）。
    pub fn topo_steps(&self) -> Result<Vec<&StepSpec>> {
        self.validate()?;
        let mut indegree: BTreeMap<&str, usize> = BTreeMap::new();
        let mut outgoing: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for st in &self.steps {
            indegree.entry(st.id.as_str()).or_insert(0);
            for dep in &st.depends_on {
                *indegree.entry(st.id.as_str()).or_insert(0) += 1;
                outgoing.entry(dep.as_str()).or_default().push(&st.id);
            }
        }
        let mut queue: VecDeque<&str> = self
            .steps
            .iter()
            .map(|s| s.id.as_str())
            .filter(|id| indegree[*id] == 0)
            .collect();
        let mut order: Vec<&StepSpec> = Vec::with_capacity(self.steps.len());
        while let Some(id) = queue.pop_front() {
            for st in &self.steps {
                if st.id == id {
                    order.push(st);
                }
            }
            if let Some(nexts) = outgoing.get(id) {
                for n in nexts {
                    let d = indegree.get_mut(n).expect("inconsistent indegree map");
                    *d -= 1;
                    if *d == 0 {
                        queue.push_back(n);
                    }
                }
            }
        }
        Ok(order)
    }
}

/// 数据集在步骤间的形态：以文件工件引用传递（file-first），
/// GB 级数据不进内存，Polars/DuckDB 各步骤直接读写文件。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DataFormat {
    Csv,
    Parquet,
    Json,
    Xlsx,
    Unknown,
}

/// 步骤的组件类别（Source / Step / Sink），M1 执行器据此分发。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatasetKind {
    Source,
    Transform,
    Sink,
}

/// 执行状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
}

impl RunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            RunStatus::Queued => "queued",
            RunStatus::Running => "running",
            RunStatus::Succeeded => "succeeded",
            RunStatus::Failed => "failed",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID: &str = r#"
api_version: dbops/v1
name: sample-nytaxis
schedule:
  cron: "0 3 * * *"
  enabled: false
steps:
  - id: load
    kind: csv_load
    params:
      path: data/raw/*.csv
      encoding: gb18030
  - id: export
    kind: parquet_write
    depends_on: [load]
    params:
      input: load
"#;

    #[test]
    fn parse_valid_spec() {
        let spec = PipelineSpec::from_yaml(VALID).expect("valid spec should parse");
        assert_eq!(spec.name, "sample-nytaxis");
        assert_eq!(spec.steps.len(), 2);
        assert_eq!(spec.schedule.as_ref().unwrap().cron, "0 3 * * *");
    }

    #[test]
    fn reject_bad_api_version() {
        let yaml = VALID.replacen("dbops/v1", "dbops/v9", 1);
        assert!(PipelineSpec::from_yaml(&yaml).is_err());
    }

    #[test]
    fn reject_unknown_field() {
        let yaml = format!("{VALID}\nextra: 1");
        assert!(PipelineSpec::from_yaml(&yaml).is_err());
    }

    #[test]
    fn reject_cycle() {
        let yaml = r#"
api_version: dbops/v1
name: with-cycle
steps:
  - id: a
    kind: x
    depends_on: [b]
  - id: b
    kind: y
    depends_on: [a]
"#;
        let err = PipelineSpec::from_yaml(yaml).unwrap_err();
        assert!(err.to_string().contains("环"));
    }

    #[test]
    fn reject_missing_dep() {
        let yaml = r#"
api_version: dbops/v1
name: bad-dep
steps:
  - id: a
    kind: x
    depends_on: [ghost]
"#;
        assert!(PipelineSpec::from_yaml(yaml).is_err());
    }

    #[test]
    fn reject_bad_cron() {
        let yaml = VALID.replacen("0 3 * * *", "0 3 * *", 1);
        assert!(PipelineSpec::from_yaml(&yaml).is_err());
    }

    #[test]
    fn order_is_topological() {
        let spec = PipelineSpec::from_yaml(VALID).unwrap();
        let order = spec.topo_steps().unwrap();
        assert_eq!(order[0].id, "load");
        assert_eq!(order[1].id, "export");
    }

    #[test]
    fn roundtrip_yaml() {
        let spec = PipelineSpec::from_yaml(VALID).unwrap();
        let out = spec.to_yaml().unwrap();
        let reparsed: PipelineSpec = serde_yaml::from_str(&out).unwrap();
        assert_eq!(reparsed.name, spec.name);
        assert_eq!(reparsed.steps.len(), spec.steps.len());
    }
}
