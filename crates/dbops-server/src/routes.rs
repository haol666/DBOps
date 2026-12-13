//! HTTP API。M0 最小集：健康检查、版本、管道 CRUD（YAML 提交即解析校验）。

use crate::db;
use crate::state::AppState;
use axum::extract::{Path, State};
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
        .route("/api/pipelines/{name}", get(get_pipeline))
        .with_state(state)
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use http_body_util::BodyExt;
    use tower::util::ServiceExt;

    fn app() -> Router {
        let conn = crate::db::open(":memory:").unwrap();
        router(AppState::new(conn))
    }

    #[tokio::test]
    async fn healthz_ok() {
        let res = app()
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

    #[tokio::test]
    async fn save_and_list_pipeline() {
        let app = app();

        let save = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/pipelines")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({ "spec_yaml": SPEC }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(save.status(), StatusCode::CREATED);

        let save2 = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/pipelines")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({ "spec_yaml": SPEC }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(save2.status(), StatusCode::CREATED);

        let list = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/pipelines")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(list.status(), StatusCode::OK);
        let body = list.into_body().collect().await.unwrap().to_bytes();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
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
        let res = app()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/pipelines")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({ "spec_yaml": bad }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[tokio::test]
    async fn missing_pipeline_404() {
        let res = app()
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
}
