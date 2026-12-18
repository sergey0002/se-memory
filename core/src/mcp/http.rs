//! Streamable HTTP transport for the MCP server (tasks 15 + 18).
//!
//! The global router is mounted on `/mcp` and requires
//! `Authorization: Bearer <token>` on every request (or, since task 18, a
//! valid per-session binding token, which additionally binds that request to
//! a server-resolved session scope). The per-session variant (way B) is
//! mounted on `/mcp/s/{binding_token}` (and `/mcp/s` with the binding token as
//! bearer): the token is validated against `session_bindings.token_hash` and
//! `revoked_at` on every request, never taken from tool arguments. Binding is
//! done by the caller (`serve` binds `server.bind:server.mcp_port`, loopback
//! by default). Tokens are never logged.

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

use crate::config::SessionToolsConfig;
use crate::db::DbPool;
use crate::mcp::server::ChatSinkMcp;
use crate::plugin_tools::PluginToolRegistry;
use crate::sessions::SessionRegistry;

type McpHttpService = StreamableHttpService<ChatSinkMcp, LocalSessionManager>;

#[derive(Clone)]
struct GlobalAuthState {
    expected: Arc<str>,
    pool: Arc<DbPool>,
}

async fn require_bearer(
    State(state): State<GlobalAuthState>,
    mut request: Request,
    next: Next,
) -> Response {
    let provided = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_bearer);
    if let Some(token) = provided {
        // Global bearer: keeps task-15 behavior and yields no session scope.
        if !state.expected.is_empty()
            && constant_time_eq(token.as_bytes(), state.expected.as_bytes())
        {
            return next.run(request).await;
        }
        // A per-session binding token (way B) may also authenticate through
        // `Authorization: Bearer`; it is verified against the DB on every
        // request and supplies the request's session scope.
        let mcp_session_id = request
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok());
        if let Ok(scope) = SessionRegistry::new(&state.pool)
            .authenticate_http_token(token, mcp_session_id)
            .await
        {
            request.extensions_mut().insert(scope);
            return next.run(request).await;
        }
    }
    unauthorized()
}

async fn require_session_binding(
    State(pool): State<Arc<DbPool>>,
    mut request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    let path_token = path
        .strip_prefix("/mcp/s/")
        .filter(|token| !token.is_empty() && !token.contains('/'));
    let bearer = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_bearer);
    let token = match path_token {
        Some(token) => Some(token),
        None => bearer,
    };
    let Some(token) = token else {
        return unauthorized();
    };
    let mcp_session_id = request
        .headers()
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok());
    match SessionRegistry::new(&pool)
        .authenticate_http_token(token, mcp_session_id)
        .await
    {
        Ok(scope) => {
            request.extensions_mut().insert(scope);
            next.run(request).await
        }
        Err(_) => unauthorized(),
    }
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(WWW_AUTHENTICATE, "Bearer")],
        Json(json!({"error": "unauthorized"})),
    )
        .into_response()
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

/// Build the Streamable HTTP MCP router (`POST/GET/DELETE /mcp`, plus the
/// per-session bindings `/mcp/s/{token}` and `/mcp/s`).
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
    router_with_registry_and_session_tools(
        pool,
        bearer_token,
        registry,
        SessionToolsConfig::default(),
    )
}

/// Same as [`router_with_registry`] with explicit session-tool budgets/caps
/// from `config.session_tools` (task 20).
pub fn router_with_registry_and_session_tools(
    pool: Arc<DbPool>,
    bearer_token: impl Into<String>,
    registry: PluginToolRegistry,
    session_tools: SessionToolsConfig,
) -> Router {
    router_with_registry_session_tools_and_ai(pool, bearer_token, registry, session_tools, None)
}

/// Full variant with session tools config and optional AI summary context
/// (task 20 lifecycle wiring).
pub fn router_with_registry_session_tools_and_ai(
    pool: Arc<DbPool>,
    bearer_token: impl Into<String>,
    registry: PluginToolRegistry,
    session_tools: SessionToolsConfig,
    ai_summary: Option<crate::session_mcp::SummaryAiContext>,
) -> Router {
    router_with_registry_session_tools_ai_and_semantic(
        pool,
        bearer_token,
        registry,
        session_tools,
        ai_summary,
        None,
    )
}

/// Same as [`router_with_registry_session_tools_and_ai`] plus the optional
/// semantic vector retriever (task 24). Without a retriever `semantic_search`
/// and vector-enabled `session_recall` degrade to FTS with fallback markers.
pub fn router_with_registry_session_tools_ai_and_semantic(
    pool: Arc<DbPool>,
    bearer_token: impl Into<String>,
    registry: PluginToolRegistry,
    session_tools: SessionToolsConfig,
    ai_summary: Option<crate::session_mcp::SummaryAiContext>,
    semantic_retriever: Option<Arc<dyn crate::semantic::SemanticRetriever>>,
) -> Router {
    let expected: Arc<str> = Arc::from(bearer_token.into());
    let config = StreamableHttpServerConfig::default().with_json_response(true);
    let service_pool = pool.clone();
    let service: McpHttpService = StreamableHttpService::new(
        move || {
            Ok(
                ChatSinkMcp::with_registry(service_pool.clone(), registry.clone())
                    .with_session_tools_config(session_tools.clone())
                    .with_ai_summary_context(ai_summary.clone())
                    .with_semantic_retriever(semantic_retriever.clone()),
            )
        },
        Arc::new(LocalSessionManager::default()),
        config,
    );
    let global_state = GlobalAuthState {
        expected,
        pool: pool.clone(),
    };
    let global = Router::new()
        .route_service("/mcp", service.clone())
        .layer(middleware::from_fn_with_state(global_state, require_bearer));
    let session = Router::new()
        .route_service("/mcp/s/{token}", service.clone())
        .route_service("/mcp/s", service)
        .layer(middleware::from_fn_with_state(
            pool,
            require_session_binding,
        ));
    global.merge(session)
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
