//! DBOps 服务端入口。
//!
//! M0：配置加载 → SQLite 元数据库初始化 → axum 服务 + 优雅停机
//! M1：启动 cron 调度器（每 30 秒重读启用中的 schedule）
//! M3：内嵌 Web 前端（rust-embed）+ 验证器/血缘模块

mod assets;
mod components;
mod config;
mod db;
mod routes;
mod runtime;
mod scheduler;
mod state;
mod validate;

use anyhow::{Context, Result};
use state::AppState;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "dbops=info,tower_http=info".into()),
        )
        .init();

    let cfg = config::Config::from_env()?;
    std::fs::create_dir_all(&cfg.data_dir)
        .with_context(|| format!("create data dir {}", cfg.data_dir.display()))?;

    let conn = db::open(&cfg.db)?;
    let state = AppState::production(conn, cfg.clone());

    // 调度器：独立任务，ctrl_c 与主服务同时优雅退出
    tokio::spawn(scheduler::start(state.clone()));

    let app = routes::router(state);
    let listener = tokio::net::TcpListener::bind(cfg.listen)
        .await
        .with_context(|| format!("bind {}", cfg.listen))?;

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        listen = %cfg.listen,
        db = %cfg.db,
        data_dir = %cfg.data_dir.display(),
        "DBOps server started"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("shutdown signal received");
        })
        .await?;

    tracing::info!("server stopped");
    Ok(())
}
