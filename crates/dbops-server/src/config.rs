//! 运行配置：全部走环境变量，默认值即可 `cargo run` 起服务。
//!
//! | 变量 | 默认 | 说明 |
//! |---|---|---|
//! | `DBOPS_LISTEN` | `127.0.0.1:8000` | 监听地址 |
//! | `DBOPS_DB` | `data/dbops.db` | SQLite 元数据库（":memory:" 供测试） |
//! | `DBOPS_DATA_DIR` | `data` | 管道产物根目录 |

use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub db: String,
    pub data_dir: PathBuf,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:8000".parse().expect("valid default addr"),
            db: "data/dbops.db".into(),
            data_dir: PathBuf::from("data"),
        }
    }
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let cfg = Self {
            listen: std::env::var("DBOPS_LISTEN")
                .unwrap_or_else(|_| "127.0.0.1:8000".into())
                .parse()?,
            db: std::env::var("DBOPS_DB").unwrap_or_else(|_| "data/dbops.db".into()),
            data_dir: PathBuf::from(
                std::env::var("DBOPS_DATA_DIR").unwrap_or_else(|_| "data".into()),
            ),
        };
        Ok(cfg)
    }
}
