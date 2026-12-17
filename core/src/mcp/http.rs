//! Streamable HTTP transport for the MCP server (task 15).
//!
//! The router is mounted on `/mcp` and requires `Authorization: Bearer <token>`
//! on every request. Missing or wrong bearer tokens are rejected with `401`
//! before the MCP service sees the request (NFR-6). Binding is done by the
//! caller (`serve` binds `server.bind:server.mcp_port`, loopback by default).

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::http::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use serde_json::json;

use crate::db::DbPool;
use crate::mcp::server::ChatSinkMcp;
use crate::plugin_tools::PluginToolRegistry;

type McpHttpService = StreamableHttpService<ChatSinkMcp, LocalSessionManager>;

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

/// Build the Streamable HTTP MCP router (`POST/GET/DELETE /mcp`).
pub fn router(pool: Arc<DbPool>, bearer_token: impl Into<String>) -> Router {
    router_with_registry(pool, bearer_token, PluginToolRegistry::new())
}

/// Build the HTTP MCP router sharing a plugin tool registry with the plugin
/// loader (install/enable/disable/uninstall changes are visible live).
pub fn router_with_registry(
    pool: Arc<DbPool>,
    bearer_token: impl Into<String>,
    registry: PluginToolRegistry,
) -> Router {
    let expected: Arc<str> = Arc::from(bearer_token.into());
    let config = StreamableHttpServerConfig::default().with_json_response(true);
    let service: McpHttpService = StreamableHttpService::new(
        move || Ok(ChatSinkMcp::with_registry(pool.clone(), registry.clone())),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    Router::new()
        .route_service("/mcp", service)
        .layer(middleware::from_fn_with_state(expected, require_bearer))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_parser_accepts_only_bearer_scheme() {
        assert_eq!(parse_bearer("Bearer secret"), Some("secret"));
        assert_eq!(parse_bearer("bearer   secret "), Some("secret"));
        assert_eq!(parse_bearer("Basic secret"), None);
        assert_eq!(parse_bearer("Bearer "), None);
        assert_eq!(parse_bearer("Bearer"), None);
        assert_eq!(parse_bearer(""), None);
    }

    #[test]
    fn constant_time_compare_checks_length_and_content() {
        assert!(constant_time_eq(b"token", b"token"));
        assert!(!constant_time_eq(b"token", b"tokeN"));
        assert!(!constant_time_eq(b"token", b"tok"));
    }
}
