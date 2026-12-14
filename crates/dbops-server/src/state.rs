//! 应用状态：进程内共享的元数据库连接、组件注册表与运行日志通道。
//!
//! - `db`：单进程单写者，Mutex 足够（元数据操作轻量）
//! - `registry`：启动时构建，此后只读
//! - `channels`：每个活跃 run 一个 broadcast 通道，WS 订阅者实时收日志；
//!   run 结束后通道移除，订阅者收 Closed 断流

use crate::components;
use crate::config::Config;
use dbops_core::Registry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

#[derive(Clone)]
pub struct AppState {
    pub db: Arc<Mutex<rusqlite::Connection>>,
    pub cfg: Config,
    pub registry: Arc<Registry>,
    pub channels: Arc<Mutex<HashMap<i64, broadcast::Sender<String>>>>,
}

impl AppState {
    /// 生产入口：内置组件注册表 + 全新通道表。
    pub fn production(conn: rusqlite::Connection, cfg: Config) -> Self {
        Self {
            db: Arc::new(Mutex::new(conn)),
            cfg,
            registry: Arc::new(components::default_registry()),
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// 测试入口：自定义数据目录与注册表，内存库。
    #[cfg(test)]
    pub fn for_test(data_dir: std::path::PathBuf, registry: Registry) -> Self {
        let conn = crate::db::open(":memory:").expect("open memory db");
        Self::production(
            conn,
            Config {
                listen: "127.0.0.1:0".parse().expect("addr"),
                db: ":memory:".into(),
                data_dir,
            },
        )
        .replace_registry(registry)
    }

    #[cfg(test)]
    fn replace_registry(mut self, registry: Registry) -> Self {
        self.registry = Arc::new(registry);
        self
    }
}
