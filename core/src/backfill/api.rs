//! Backfill API router (FR-2.1, audit B8): mounted by `serve` on
//! `server.bind:api_port` (loopback by default). Every route is protected by
//! the same bearer token env (`server.mcp_bearer_env`) as the MCP HTTP
//! transport; missing/wrong tokens get `401` before handlers run and are
//! never logged.

use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, Request, State};
use axum::http::StatusCode;
use axum::http::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::{Value, json};

use super::orchestrator::{BackfillError, BackfillOrchestrator, BackfillRequest};
use super::store::{self, BackfillJobRecord};

#[derive(Clone)]
struct ApiState {
    orchestrator: Arc<BackfillOrchestrator>,
}

#[derive(Debug, Deserialize)]
struct CreateBackfillBody {
    source_id: String,
    #[serde(default)]
    chat_id: Option<String>,
    from_ts: i64,
    to_ts: i64,
}

#[derive(Debug, Deserialize, Default)]
struct ListBackfillQuery {
    source_id: Option<String>,
    chat_id: Option<String>,
    status: Option<String>,
}

/// Build the backfill API router with bearer authentication.
pub fn router(orchestrator: Arc<BackfillOrchestrator>, bearer_token: impl Into<String>) -> Router {
    let token: String = bearer_token.into();
    let expected: Arc<str> = Arc::from(token.trim());
    let state = ApiState { orchestrator };
    Router::new()
        .route("/api/v1/backfill", post(create_backfill).get(list_backfill))
        .route("/api/v1/backfill/{job_id}", get(get_backfill))
        .route("/api/v1/backfill/status/{job_id}", get(get_backfill))
        .with_state(state)
        .layer(middleware::from_fn_with_state(expected, require_bearer))
}

fn job_json(job: &BackfillJobRecord) -> Value {
    let stats = serde_json::to_value(job.parsed_stats()).unwrap_or(Value::Null);
    json!({
        "job_id": job.job_id,
        "source_id": job.source_id,
        "chat_id": job.chat_id,
        "from_ts": job.from_ts,
        "to_ts": job.to_ts,
        "cursor": job.cursor,
        "status": job.status,
        "stats": stats,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
    })
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({"error": message.into()}))).into_response()
}

async fn create_backfill(
    State(state): State<ApiState>,
    payload: Result<Json<CreateBackfillBody>, JsonRejection>,
) -> Response {
    let Json(body) = match payload {
        Ok(payload) => payload,
        Err(error) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                format!("invalid backfill request body: {error}"),
            );
        }
    };
    let request = BackfillRequest {
        source_id: body.source_id,
        chat_id: body.chat_id,
        from_ts: body.from_ts,
        to_ts: body.to_ts,
    };
    match state.orchestrator.submit_job(request).await {
        Ok(job) => (StatusCode::ACCEPTED, Json(job_json(&job))).into_response(),
        Err(BackfillError::InvalidRequest(message)) => {
            error_response(StatusCode::BAD_REQUEST, message)
        }
        Err(error) => {
            tracing::error!(
                plugin = "backfill",
                error = %error,
                "failed to create backfill job"
            );
            error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
        }
    }
}

async fn get_backfill(State(state): State<ApiState>, Path(job_id): Path<String>) -> Response {
    match store::get_job(state.orchestrator.pool(), &job_id).await {
        Ok(Some(job)) => (StatusCode::OK, Json(job_json(&job))).into_response(),
        Ok(None) => error_response(
            StatusCode::NOT_FOUND,
            format!("backfill job not found: {job_id}"),
        ),
        Err(error) => {
            tracing::error!(
                plugin = "backfill",
                job_id = %job_id,
                error = %error,
                "failed to read backfill job"
            );
            error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
        }
    }
}

async fn list_backfill(
    State(state): State<ApiState>,
    Query(query): Query<ListBackfillQuery>,
) -> Response {
    match store::list_jobs(
        state.orchestrator.pool(),
        query.source_id.as_deref(),
        query.chat_id.as_deref(),
        query.status.as_deref(),
    )
    .await
    {
        Ok(jobs) => {
            let items: Vec<Value> = jobs.iter().map(job_json).collect();
            (StatusCode::OK, Json(Value::Array(items))).into_response()
        }
        Err(error) => {
            tracing::error!(
                plugin = "backfill",
                error = %error,
                "failed to list backfill jobs"
            );
            error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
        }
    }
}

async fn require_bearer(
    State(expected): State<Arc<str>>,
    request: Request,
    next: Next,
) -> Response {
    let provided = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_bearer);
    let authorized = provided.is_some_and(|token| {
        constant_time_eq(token.as_bytes(), expected.as_bytes()) && !expected.is_empty()
    });
    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            [(WWW_AUTHENTICATE, "Bearer")],
            Json(json!({"error": "unauthorized"})),
        )
            .into_response();
    }
    next.run(request).await
}

fn parse_bearer(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (lhs, rhs) in left.iter().zip(right.iter()) {
        difference |= lhs ^ rhs;
    }
    difference == 0
}
