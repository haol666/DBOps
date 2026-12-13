//! 应用状态：进程内共享的元数据库连接。
//!
//! M0 单进程单写者：metadata 操作轻量，Mutex 足够；
//! 若后续调度器带来写竞争，再换连接池（M1 决策点）。

use std::sync::Arc;
use std::sync::Mutex;

#[derive(Clone)]
pub struct AppState {
    pub db: Arc<Mutex<rusqlite::Connection>>,
}

impl AppState {
    pub fn new(conn: rusqlite::Connection) -> Self {
        Self {
            db: Arc::new(Mutex::new(conn)),
        }
    }
}
