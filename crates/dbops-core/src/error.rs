//! 统一错误类型。

use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("管道定义错误: {0}")]
    Spec(String),
    #[error("YAML 解析失败: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("JSON 解析失败: {0}")]
    Json(#[from] serde_json::Error),
    #[error("IO 错误: {0}")]
    Io(#[from] std::io::Error),
    #[error("组件未注册: {0}")]
    UnknownKind(String),
    #[error("执行失败: {0}")]
    Exec(String),
}

pub type Result<T> = std::result::Result<T, Error>;
