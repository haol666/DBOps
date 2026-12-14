//! HTTP API。
//!
//! M0：健康检查、版本、管道 CRUD（YAML 提交即解析校验）
//! M1：手动触发 run、执行历史列表/详情、日志查询、WebSocket 实时日志流

use crate::db;
use crate::runtime;
use crate::state::AppState;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use dbops_core::PipelineSpec;
use serde::{Deserialize, Serialize};
use serde_json::json;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/version", get(version))
        .route("/api/pipelines", post(save_pipeline).get(list_pipelines))
        .route("/api/pipelines/validate", post(validate_pipeline))
        .route("/api/pipelines/{name}", get(get_pipeline))
        .route("/api/pipelines/{name}/trigger", post(trigger_pipeline))
        .route("/api/pipelines/{name}/lineage", get(pipeline_lineage_route))
        .route("/api/runs", get(list_runs))
        .route("/api/runs/{id}", get(get_run))
        .route("/api/runs/{id}/logs", get(get_run_logs))
        .route("/api/runs/{id}/ws", get(run_ws))
        // 内嵌前端（M3）：单文件 HTML，零构建
        .route("/", get(index))
        .fallback(get(static_asset))
        .with_state(state)
}

/// 内嵌前端首页。
async fn index() -> impl IntoResponse {
    serve_asset("index.html")
}

/// 静态资源（目前只有这一个 html；未来拆分时按需扩展）。
async fn static_asset(uri: axum::http::Uri) -> impl IntoResponse {
    let path = uri.path().trim_start_matches('/');
    let path = if path.is_empty() { "index.html" } else { path };
    serve_asset(path)
}

fn serve_asset(path: &str) -> axum::response::Response {
    use axum::http::{header, StatusCode};
    use rust_embed::RustEmbed;
    match crate::assets::Assets::get(path) {
        Some(file) => {
            let mime = match path.rsplit('.').next() {
                Some("html") => "text/html; charset=utf-8",
                Some("js") => "application/javascript",
                Some("css") => "text/css",
                Some("svg") => "image/svg+xml",
                _ => "application/octet-stream",
            };
            (
                [(header::CONTENT_TYPE, mime)],
                axum::body::Body::from(file.data),
            )
                .into_response()
        }
        None => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

// ---------------------------------------------------------------------------
// M3：验证器与血缘
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct ValidateReq {
    spec_yaml: String,
    #[serde(default)]
    check_paths: bool,
}

async fn validate_pipeline(
    State(state): State<AppState>,
    Json(req): Json<ValidateReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let spec = PipelineSpec::from_yaml(&req.spec_yaml).map_err(|e| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("invalid pipeline spec: {e}"),
        )
    })?;
    let issues = crate::validate::validate(&state, &spec, req.check_paths);
    let ok = issues
        .iter()
        .all(|i| i.level != crate::validate::Level::Error);
    Ok(Json(json!({ "valid": ok, "issues": issues })))
}

async fn pipeline_lineage_route(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let conn = state.db.lock().expect("db mutex poisoned");
    let row = db::get_pipeline(&conn, &name)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("get: {e}")))?;
    let Some(r) = row else {
        return Err((StatusCode::NOT_FOUND, format!("pipeline {name} not found")));
    };
    let spec = PipelineSpec::from_yaml(&r.spec_yaml).map_err(|e| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("stored spec invalid: {e}"),
        )
    })?;
    drop(conn);
    let lineage = crate::validate::pipeline_lineage(&spec);
    Ok(Json(json!({ "pipeline": name, "steps": lineage })))
}

async fn healthz() -> impl IntoResponse {
    Json(json!({ "status": "ok" }))
}

async fn version() -> impl IntoResponse {
    Json(json!({
        "name": "dbops",
        "version": env!("CARGO_PKG_VERSION"),
        "api_version": dbops_core::spec::API_VERSION,
    }))
}

// ---------------------------------------------------------------------------
// 管道
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct SavePipelineReq {
    spec_yaml: String,
}

#[derive(Debug, Serialize)]
struct SavedPipeline {
    name: String,
    version: i64,
}

async fn save_pipeline(
    State(state): State<AppState>,
    Json(req): Json<SavePipelineReq>,
) -> Result<(StatusCode, Json<SavedPipeline>), (StatusCode, String)> {
    // 提交即解析校验：不合法的 spec 无法入库
    let spec = PipelineSpec::from_yaml(&req.spec_yaml).map_err(|e| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("invalid pipeline spec: {e}"),
        )
    })?;
    let conn = state.db.lock().expect("db mutex poisoned");
    let version = db::upsert_pipeline(&conn, &spec.name, &req.spec_yaml).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("save pipeline: {e}"),
        )
    })?;
    Ok((
        StatusCode::CREATED,
        Json(SavedPipeline {
            name: spec.name,
            version,
        }),
    ))
}

async fn list_pipelines(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let conn = state.db.lock().expect("db mutex poisoned");
    let rows = db::list_pipelines(&conn)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("list: {e}")))?;
    let items: Vec<serde_json::Value> = rows
        .iter()
        .map(|r| {
            json!({
                "name": r.name,
                "version": r.version,
                "created_at": r.created_at,
                "updated_at": r.updated_at,
            })
        })
        .collect();
    Ok(Json(json!({ "items": items, "total": items.len() })))
}

async fn get_pipeline(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let conn = state.db.lock().expect("db mutex poisoned");
    let row = db::get_pipeline(&conn, &name)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("get: {e}")))?;
    match row {
        Some(r) => Ok(Json(json!({
            "name": r.name,
            "version": r.version,
            "spec_yaml": r.spec_yaml,
            "created_at": r.created_at,
            "updated_at": r.updated_at,
        }))),
        None => Err((StatusCode::NOT_FOUND, format!("pipeline {name} not found"))),
    }
}

// ---------------------------------------------------------------------------
// 触发与执行历史
// ---------------------------------------------------------------------------

async fn trigger_pipeline(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, String)> {
    let run_id = runtime::trigger(&state, &name, "manual", None)
        .map_err(|(code, msg)| (code, format!("trigger: {msg}")))?;
    match run_id {
        Some(id) => Ok((StatusCode::ACCEPTED, Json(json!({ "run_id": id })))),
        None => Err((
            StatusCode::CONFLICT,
            "run already exists for this window".into(),
        )),
    }
}

#[derive(Debug, Deserialize)]
struct ListRunsQuery {
    pipeline: Option<String>,
    limit: Option<i64>,
}

async fn list_runs(
    State(state): State<AppState>,
    Query(q): Query<ListRunsQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    let conn = state.db.lock().expect("db mutex poisoned");
    let rows = db::list_runs(&conn, q.pipeline.as_deref(), limit)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("list runs: {e}")))?;
    let items: Vec<serde_json::Value> = rows
        .iter()
        .map(|r| {
            json!({
                "id": r.id,
                "pipeline_name": r.pipeline_name,
                "status": r.status,
                "trigger_kind": r.trigger_kind,
                "scheduled_for": r.scheduled_for,
                "started_at": r.started_at,
                "finished_at": r.finished_at,
            })
        })
        .collect();
    Ok(Json(json!({ "items": items, "total": items.len() })))
}

async fn get_run(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let conn = state.db.lock().expect("db mutex poisoned");
    let row = db::get_run(&conn, id)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("get run: {e}")))?;
    let Some(r) = row else {
        return Err((StatusCode::NOT_FOUND, format!("run {id} not found")));
    };
    let stats: serde_json::Value = r
        .stats_json
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or(json!({}));
    Ok(Json(json!({
        "id": r.id,
        "pipeline_name": r.pipeline_name,
        "status": r.status,
        "trigger_kind": r.trigger_kind,
        "scheduled_for": r.scheduled_for,
        "started_at": r.started_at,
        "finished_at": r.finished_at,
        "stats": stats,
    })))
}

#[derive(Debug, Deserialize)]
struct RunLogsQuery {
    limit: Option<i64>,
}

async fn get_run_logs(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Query(q): Query<RunLogsQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let limit = q.limit.unwrap_or(500).clamp(1, 5000);
    let conn = state.db.lock().expect("db mutex poisoned");
    // 先确认 run 存在
    db::get_run(&conn, id)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .ok_or((StatusCode::NOT_FOUND, format!("run {id} not found")))?;
    let logs = db::run_logs(&conn, id, limit)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("logs: {e}")))?;
    let items: Vec<serde_json::Value> = logs
        .iter()
        .map(|l| json!({ "id": l.id, "ts": l.ts, "level": l.level, "message": l.message }))
        .collect();
    Ok(Json(json!({ "items": items })))
}

// ---------------------------------------------------------------------------
// WebSocket 实时日志
// ---------------------------------------------------------------------------

async fn run_ws(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ws: WebSocketUpgrade,
) -> Result<axum::response::Response, (StatusCode, String)> {
    let exists = {
        let conn = state.db.lock().expect("db mutex poisoned");
        db::get_run(&conn, id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            .is_some()
    };
    if !exists {
        return Err((StatusCode::NOT_FOUND, format!("run {id} not found")));
    }
    Ok(ws.on_upgrade(move |socket| handle_ws(socket, state, id)))
}

/// 先订阅、再回放存量日志、然后实时转发；run 结束（通道移除）后发结束帧。
async fn handle_ws(mut socket: WebSocket, state: AppState, run_id: i64) {
    // 1. 先订阅，缩小「回放查询之后、订阅生效之前」的日志空洞
    let rx = {
        let channels = state.channels.lock().expect("channels poisoned");
        channels.get(&run_id).map(|tx| tx.subscribe())
    };

    // 2. 回放存量
    let backlog = {
        let conn = state.db.lock().expect("db mutex poisoned");
        db::run_logs(&conn, run_id, 5000).unwrap_or_default()
    };
    for log in backlog {
        let line =
            json!({ "id": log.id, "ts": log.ts, "level": log.level, "message": log.message });
        if socket
            .send(Message::Text(line.to_string().into()))
            .await
            .is_err()
        {
            return;
        }
    }

    // 3. 实时流
    if let Some(mut rx) = rx {
        loop {
            match rx.recv().await {
                Ok(line) => {
                    if socket.send(Message::Text(line.into())).await.is_err() {
                        return;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    let warn = json!({ "level": "warn", "message": format!("ws lagged, skipped {n} lines") });
                    if socket
                        .send(Message::Text(warn.to_string().into()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    }

    // 4. 结束帧 + 关闭
    let end = json!({ "event": "run_closed" });
    let _ = socket.send(Message::Text(end.to_string().into())).await;
    let _ = socket.send(Message::Close(None)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components;
    use axum::body::Body;
    use http_body_util::BodyExt;
    use tower::util::ServiceExt;

    fn test_state(tag: &str) -> AppState {
        let dir = std::env::temp_dir().join(format!(
            "dbops-routes-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        // 内置组件即可：demo_source / count_rows / print_sink 三类齐全
        AppState::for_test(dir, components::default_registry())
    }

    fn app(tag: &str) -> Router {
        router(test_state(tag))
    }

    async fn get_json(app: &Router, uri: &str) -> serde_json::Value {
        let res = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "GET {uri}");
        let body = res.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn healthz_ok() {
        let res = app("healthz")
            .oneshot(
                axum::http::Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        assert!(body.to_vec().windows(4).any(|w| *w == b"\"ok\""[..]));
    }

    const SPEC: &str = r#"
api_version: dbops/v1
name: smoke-test
steps:
  - id: load
    kind: csv_load
    params: { path: a.csv }
"#;

    const RUNNABLE_SPEC: &str = r#"
api_version: dbops/v1
name: demo-run
steps:
  - id: gen
    kind: demo_source
    params: { rows: 6 }
  - id: cnt
    kind: count_rows
    depends_on: [gen]
    params: { input: demo }
  - id: report
    kind: print_sink
    depends_on: [cnt]
    params: { input: counted }
"#;

    async fn post_spec(app: &Router, spec: &str) -> StatusCode {
        let res = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/pipelines")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({ "spec_yaml": spec }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        res.status()
    }

    #[tokio::test]
    async fn save_and_list_pipeline() {
        let app = app("crud");
        assert_eq!(post_spec(&app, SPEC).await, StatusCode::CREATED);
        assert_eq!(post_spec(&app, SPEC).await, StatusCode::CREATED);

        let parsed = get_json(&app, "/api/pipelines").await;
        let item = &parsed["items"][0];
        assert_eq!(item["name"], "smoke-test");
        assert_eq!(item["version"], 2);

        let got = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/pipelines/smoke-test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(got.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn invalid_spec_rejected() {
        let bad = "api_version: dbops/v9\nname: x\nsteps: []";
        assert_eq!(
            post_spec(&app("bad"), bad).await,
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    #[tokio::test]
    async fn missing_pipeline_404() {
        let res = app("404")
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/pipelines/ghost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    // ------------------------------------------------------------------
    // M1：触发 → 执行 → 历史 → 日志 全链路
    // ------------------------------------------------------------------

    async fn poll_run_terminal(state: &AppState, run_id: i64) -> String {
        for _ in 0..100 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let row = {
                let conn = state.db.lock().unwrap();
                db::get_run(&conn, run_id).unwrap().unwrap()
            };
            match row.status.as_str() {
                "succeeded" | "failed" => return row.status,
                _ => continue,
            }
        }
        panic!("run {run_id} not terminal within 5s");
    }

    #[tokio::test]
    async fn trigger_execute_and_history() {
        let state = test_state("e2e");
        let app = router(state.clone());

        // 未提交管道直接触发 → 404
        let miss = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/pipelines/ghost/trigger")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(miss.status(), StatusCode::NOT_FOUND);

        // 提交可运行管道
        assert_eq!(post_spec(&app, RUNNABLE_SPEC).await, StatusCode::CREATED);

        // 手动触发 → 202 + run_id
        let trig = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/pipelines/demo-run/trigger")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(trig.status(), StatusCode::ACCEPTED);
        let body = trig.into_body().collect().await.unwrap().to_bytes();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let run_id = v["run_id"].as_i64().unwrap();

        // 等待终态
        let final_status = poll_run_terminal(&state, run_id).await;
        assert_eq!(final_status, "succeeded");

        // 详情：stats 含 elapsed/datasets
        let detail = get_json(&app, &format!("/api/runs/{run_id}")).await;
        assert_eq!(detail["status"], "succeeded");
        assert_eq!(detail["trigger_kind"], "manual");
        assert!(detail["stats"]["elapsed_ms"].is_u64());
        assert!(detail["stats"]["datasets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d == "counted"));

        // 日志：应包含执行轨迹（demo_source -> count_rows → print_sink → run finished）
        let logs = get_json(&app, &format!("/api/runs/{run_id}/logs")).await;
        let items = logs["items"].as_array().unwrap();
        let joined = items
            .iter()
            .map(|l| l["message"].as_str().unwrap_or_default())
            .collect::<Vec<_>>()
            .join(" | ");
        assert!(joined.contains("demo_source"), "logs: {joined}");
        assert!(joined.contains("count_rows"));
        assert!(joined.contains("print_sink"));
        assert!(joined.contains("run finished: succeeded"));

        // 列表过滤
        let list = get_json(&app, "/api/runs?pipeline=demo-run&limit=10").await;
        assert_eq!(list["total"], 1);
        let empty = get_json(&app, "/api/runs?pipeline=other").await;
        assert_eq!(empty["total"], 0);

        // 不存在的 run → 404
        let res = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/runs/99999/logs")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn failing_pipeline_records_error_log() {
        // 引用不存在的数据集：count_rows 需要 input=demo 但没有 source
        let bad = r#"
api_version: dbops/v1
name: fast-fail
steps:
  - id: cnt
    kind: count_rows
    params: { input: ghost-set }
"#;
        let state = test_state("fail");
        let app = router(state.clone());
        assert_eq!(post_spec(&app, bad).await, StatusCode::CREATED);

        let trig = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/pipelines/fast-fail/trigger")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(trig.status(), StatusCode::ACCEPTED);
        let body = trig.into_body().collect().await.unwrap().to_bytes();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let run_id = v["run_id"].as_i64().unwrap();

        assert_eq!(poll_run_terminal(&state, run_id).await, "failed");

        let logs = get_json(&app, &format!("/api/runs/{run_id}/logs")).await;
        let joined = logs["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l["message"].as_str().unwrap_or_default())
            .collect::<Vec<_>>()
            .join(" | ");
        assert!(joined.contains("failed"), "logs: {joined}");

        // 通道已收尾：再次触发不残留
        assert_eq!(
            {
                let channels = state.channels.lock().unwrap();
                channels.len()
            },
            0
        );
    }
}
