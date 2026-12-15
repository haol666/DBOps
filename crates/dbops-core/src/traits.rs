//! 组件契约 —— 平台全部能力通过 trait 暴露。
//!
//! 五个口，分三层（借鉴 NXIN 的责任链注册思路，但接口形态 Rust 原生化）：
//!
//! | trait | 层 | 状态 |
//! |---|---|---|
//! | [`Source`] / [`Step`] / [`Sink`] | 数据流三件套 | M1 随执行器实装 |
//! | [`Engine`] | 执行后端（可替换，默认 Polars/DataFusion） | M2 实装 duckdb_query 后端 |
//! | [`Porter`] | 外部管道格式进出口（ktr/kjb 等） | **只预留，不实现**：仅当客户出现 ktr 存量资产时按需映射，上限 30 个常用组件 |
//!
//! 架构不变量：执行器与调度器只面向本文件 trait 编程，YAML 中的 `kind`
//! 通过 [`crate::Registry`] 解析到具体实现；新增组件 = 实现 trait + 注册，不改核心。

use crate::error::Result;
use crate::spec::DataFormat;
use serde_json::Value;
use std::path::{Path, PathBuf};

/// 数据集：步骤间以文件工件引用传递（file-first，GB 级数据不进内存）。
#[derive(Debug, Clone)]
pub struct Dataset {
    /// 步骤内产出的工件落盘位置（run 工作目录之下）。
    pub path: PathBuf,
    /// 逻辑数据集名，供下游步骤引用（如 params: {"input": "raw"}）。
    pub name: String,
    pub format: DataFormat,
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
}

/// 一次运行的现场。M0 为占位实现，M1 接入 WebSocket 日志广播与执行历史落库。
pub trait RunContext: Send + Sync {
    fn run_id(&self) -> &str;
    /// 本次运行的独占工作目录（工件、中间文件都落在这里）。
    fn workdir(&self) -> &Path;
    /// 运行日志。M1 起实时推送到浏览器。
    fn log(&self, level: &str, message: &str);
}

/// 数据来源组件：把外部数据读成第一个工件（csv_load、parquet_scan 等）。
pub trait Source: Send + Sync {
    /// 组件注册名，与 YAML steps[].kind 对应。
    fn kind(&self) -> &'static str;
    fn discover(&self, ctx: &dyn RunContext, params: &Value) -> Result<Dataset>;
    /// 静态推演：给定参数下将产出的数据集名（验证器/血缘用）。
    /// 默认 None = 无法静态确定；有 `params.name` 的组件无需实现。
    fn output_name(&self, params: &Value) -> Option<String> {
        let _ = params;
        None
    }
}

/// 处理步骤组件：读入零或多个上游工件，产出一个新工件。
pub trait Step: Send + Sync {
    fn kind(&self) -> &'static str;
    /// 声明依赖的上游数据集名（不含经 depends_on 已静态声明的部分）。
    fn inputs(&self, ctx: &dyn RunContext, params: &Value) -> Vec<String>;
    fn run(&self, ctx: &dyn RunContext, upstream: &[Dataset], params: &Value) -> Result<Dataset>;
    /// 静态推演：给定参数下将产出的数据集名（验证器/血缘用）。
    /// 默认 None = 无法静态确定；有 `params.name` 的组件无需实现。
    fn output_name(&self, params: &Value) -> Option<String> {
        let _ = params;
        None
    }
}

/// 数据出口组件（parquet_write、xlsx_export 等）。
pub trait Sink: Send + Sync {
    fn kind(&self) -> &'static str;
    fn write(&self, ctx: &dyn RunContext, input: &Dataset, params: &Value) -> Result<()>;
}

/// 执行后端（预留口，NXIN 所没有的一层）。
///
/// 默认后端走 Polars/DataFusion；M2 的 duckdb_query 是第一个真实实现。
/// 保持单一后端起步，签名在实装第二个后端时校准。
pub trait Engine: Send + Sync {
    fn name(&self) -> &'static str;
}

/// 外部管道格式进出口（预留口，仅定义契约不提供实现）。
///
/// ktr/kjb 兼容规则：XML 拓扑解析便宜、组件语义映射昂贵——只在出现
/// 真实 ktr 存量资产时，按该项目实际用到的组件增量实现映射，上限 30 个。
pub trait Porter: Send + Sync {
    /// 格式名，如 "kettle-ktr"。
    fn name(&self) -> &'static str;
    /// 外部格式 -> 内部 PipelineSpec。
    fn import(&self, raw: &str) -> Result<crate::spec::PipelineSpec>;
    /// 内部 PipelineSpec -> 外部格式（尽力转换，不保证全覆盖）。
    fn export(&self, spec: &crate::spec::PipelineSpec) -> Result<String>;
}
