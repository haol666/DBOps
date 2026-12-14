//! dbops-core：DBOps 数据管道核心库
//!
//! 四个职责：
//! 1. [`spec`] —— YAML 管道规范（DBOps 唯一的正式管道格式）与校验；
//! 2. [`traits`] —— 组件契约（Source / Step / Sink / Engine / Porter）；
//! 3. [`registry`] —— 组件注册中心（新增组件不改执行器，注册即用）；
//! 4. [`executor`] —— DAG 拓扑执行器（按 kind 分发到 Registry 组件）。

pub mod error;
pub mod executor;
pub mod registry;
pub mod spec;
pub mod traits;

pub use error::{Error, Result};
pub use executor::{execute, Datasets};
pub use registry::Registry;
pub use spec::{DataFormat, DatasetKind, PipelineSpec, RunStatus, Schedule, StepSpec};
pub use traits::{Dataset, Engine, Porter, RunContext, Sink, Source, Step};
