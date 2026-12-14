//! 运行时：触发 run（手动/调度）、后台执行、日志广播。
//!
//! 一次触发的生命周期：
//! queued（建 run 行）→ running（spawn_blocking 线程内改状态）
//!   → executor::execute 逐 step 执行（日志逐条落 run_log 表 + broadcast）
//!   → succeeded/failed → 移除通道，WS 订阅者收 Closed 断流。
//!
//! 日志双写说明：先 insert DB（拿到单调递增日志 id）后 broadcast；
//! WS 端先订阅、再回放 DB 存量、最后进入实时流，极端时序下可能重复
//! 一条——消息携带 id，客户端可去重。

use crate::db;
use crate::state::AppState;
use axum::http::StatusCode;
use chrono::Utc;
use dbops_core::{execute, PipelineSpec, RunContext};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

/// API 错误别名：路由层直接 map_err 成 (StatusCode, String)。
pub type ApiErr = (StatusCode, String);

/// WS 推送的日志行（JSON 每行一条；id 供客户端去重）。
#[derive(Debug, Clone, Serialize)]
pub struct LogLine {
    pub id: i64,
    pub ts: String,
    pub level: String,
    pub message: String,
}

/// RunContext 的服务端实现：日志同时写 SQLite 与广播通道。
struct RunCtx {
    /// run_id 的字符串形式（RunContext::run_id 返回 &str，预存避免每次调用转分配）
    run_id_str: String,
    run_id: i64,
    workdir: PathBuf,
    db: Arc<Mutex<rusqlite::Connection>>,
    tx: broadcast::Sender<String>,
}

impl RunCtx {
    fn emit(&self, level: &str, message: &str) {
        let ts = Utc::now().to_rfc3339();
        let line = {
            let conn = match self.db.lock() {
                Ok(c) => c,
                Err(_) => return, // mutex poisoned：放弃落库，仍尝试广播
            };
            match db::insert_run_log(&conn, self.run_id, &ts, level, message) {
                Ok(id) => LogLine {
                    id,
                    ts,
                    level: level.to_string(),
                    message: message.to_string(),
                },
                Err(e) => {
                    tracing::warn!(run_id = self.run_id, error = %e, "log insert failed");
                    return;
                }
            }
        };
        if let Ok(s) = serde_json::to_string(&line) {
            let _ = self.tx.send(s); // 无订阅者时报错，忽略
        }
    }
}

impl RunContext for RunCtx {
    fn run_id(&self) -> &str {
        &self.run_id_str
    }
    fn workdir(&self) -> &Path {
        &self.workdir
    }
    fn log(&self, level: &str, message: &str) {
        self.emit(level, message);
    }
}

/// 触发一次 run。同步函数：建行、开通道、起后台任务后立即返回 run_id。
///
/// - manual：不受去重约束
/// - cron：携带分钟窗口 scheduled_for，唯一索引去重；窗口已用过则 Ok(None)
pub fn trigger(
    state: &AppState,
    pipeline: &str,
    trigger_kind: &str,
    scheduled_for: Option<String>,
) -> Result<Option<i64>, ApiErr> {
    let (spec, run_id) = {
        let conn = state
            .db
            .lock()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let row = db::get_pipeline(&conn, pipeline)
            .map_err(internal)?
            .ok_or_else(|| {
                (
                    StatusCode::NOT_FOUND,
                    format!("pipeline {pipeline} not found"),
                )
            })?;
        let spec = PipelineSpec::from_yaml(&row.spec_yaml).map_err(|e| {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("stored spec invalid: {e}"),
            )
        })?;
        let run_id = db::create_run(&conn, pipeline, trigger_kind, scheduled_for.as_deref())
            .map_err(internal)?;
        (spec, run_id)
    };

    let Some(run_id) = run_id else {
        return Ok(None); // cron 窗口重复，静默跳过
    };

    let workdir = state.cfg.data_dir.join("runs").join(run_id.to_string());
    std::fs::create_dir_all(&workdir).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("create workdir {}: {e}", workdir.display()),
        )
    })?;

    let (tx, _rx) = broadcast::channel::<String>(512);
    state
        .channels
        .lock()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .insert(run_id, tx.clone());

    let db = state.db.clone();
    let registry = state.registry.clone();
    let channels = state.channels.clone();
    let wd = workdir.clone();
    tokio::task::spawn_blocking(move || {
        run_pipeline(db, channels, &registry, run_id, spec, wd, tx)
    });

    tracing::info!(run_id, pipeline, trigger_kind, "run triggered");
    Ok(Some(run_id))
}

fn internal(e: anyhow::Error) -> ApiErr {
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

/// 后台执行体：状态流转 + 执行 + 收尾。在 spawn_blocking 线程运行。
fn run_pipeline(
    db: Arc<Mutex<rusqlite::Connection>>,
    channels: Arc<Mutex<std::collections::HashMap<i64, broadcast::Sender<String>>>>,
    registry: &dbops_core::Registry,
    run_id: i64,
    spec: PipelineSpec,
    workdir: PathBuf,
    tx: broadcast::Sender<String>,
) {
    let ctx = RunCtx {
        run_id_str: run_id.to_string(),
        run_id,
        workdir,
        db: db.clone(),
        tx,
    };

    if let Ok(conn) = db.lock() {
        let _ = db::set_run_status(&conn, run_id, "running", None);
    }
    ctx.log("info", &format!("run start: pipeline {}", spec.name));

    let started = std::time::Instant::now();
    let outcome = execute(&spec, registry, &ctx);
    let elapsed = started.elapsed().as_millis();

    let (status, stats) = match outcome {
        Ok(datasets) => {
            let names: Vec<&String> = datasets.keys().collect();
            let stats = serde_json::json!({
                "datasets": names,
                "elapsed_ms": elapsed,
            });
            ("succeeded", stats.to_string())
        }
        Err(e) => {
            ctx.log("error", &format!("run failed: {e}"));
            (
                "failed",
                serde_json::json!({ "elapsed_ms": elapsed }).to_string(),
            )
        }
    };

    if let Ok(conn) = db.lock() {
        let _ = db::set_run_status(&conn, run_id, status, Some(&stats));
    }
    ctx.log("info", &format!("run finished: {status} in {elapsed}ms"));

    // 移除通道：WS 订阅者 recv Closed 后由 handler 收尾。
    if let Ok(mut map) = channels.lock() {
        map.remove(&run_id);
    }
}
