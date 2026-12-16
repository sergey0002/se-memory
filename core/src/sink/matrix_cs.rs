//! Matrix Client-Server API surface used by appservices to write events.
//!
//! The appservice `/transactions` endpoint is intentionally absent: Matrix
//! homeservers call that endpoint on appservices, while this sink is the
//! homeserver in the connector relationship.

use std::path::Path;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::put;
use axum::{Json, Router};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::config::AppConfig;
use crate::db::DbPool;
use crate::ingest::{HookDispatcher, IngestError, Ingestor, NoopHookDispatcher, NormalizedEvent};
use crate::repo::{Appservice, Repository, SendTxn, Source};

#[derive(Clone)]
struct AppState<H> {
    pool: Arc<DbPool>,
    server_name: String,
    hooks: H,
}

/// Build the appservice CS API router with the default no-op hook
/// dispatcher. Task 08 injects its dispatcher via [`router_with_hooks`].
pub fn router(pool: Arc<DbPool>, server_name: impl Into<String>) -> Router {
    router_with_hooks(pool, server_name, NoopHookDispatcher)
}

/// Build the CS API router with an injected [`HookDispatcher`], so the HTTP
/// path runs the same pre/post-commit hooks as `Ingestor::with_hooks`.
pub fn router_with_hooks<H>(pool: Arc<DbPool>, server_name: impl Into<String>, hooks: H) -> Router
where
    H: HookDispatcher + Clone + 'static,
{
    let state = AppState {
        pool,
        server_name: server_name.into(),
        hooks,
    };
    Router::new()
        .route(
            "/_matrix/client/v3/rooms/{room_id}/send/{event_type}/{txn_id}",
            put(send_event),
        )
        .route(
            "/_matrix/client/r0/rooms/{room_id}/send/{event_type}/{txn_id}",
            put(send_event),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/state/{event_type}/{state_key}",
            put(state_event),
        )
        // Matrix permits an empty state_key: canonical path without a
        // trailing slash, plus the trailing-slash form for compatibility.
        .route(
            "/_matrix/client/v3/rooms/{room_id}/state/{event_type}",
            put(state_event_empty_key),
        )
        .route(
            "/_matrix/client/v3/rooms/{room_id}/state/{event_type}/",
            put(state_event_empty_key),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct SendQuery {
    user_id: Option<String>,
}

async fn send_event<H>(
    State(state): State<AppState<H>>,
    AxumPath((room_id, event_type, txn_id)): AxumPath<(String, String, String)>,
    Query(query): Query<SendQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let auth = match authorize(&state, &headers, query.user_id.as_deref()).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    let content = match parse_content(&body) {
        Ok(content) => content,
        Err(response) => return response,
    };
    let event_id = format!("${}", crate::new_ulid());
    let ts = chrono::Utc::now().timestamp_millis();
    let envelope = json!({
        "event_id": event_id,
        "room_id": room_id,
        "sender": auth.user_id,
        "type": event_type,
        "origin_server_ts": ts,
        "content": content,
    });
    let event =
        match NormalizedEvent::from_matrix(&auth.appservice.source_id, "live", envelope, None) {
            Ok(event) => event,
            Err(err) => return ingest_error_response(err),
        };
    let send = SendTxn {
        token_hash: auth.appservice.token_hash,
        user_id: auth.user_id,
        room_id,
        event_type,
        txn_id,
        event_id: Some(event_id),
    };
    match Ingestor::with_hooks(&state.pool, state.hooks.clone())
        .ingest_send(&auth.appservice.source_id, &event, &send)
        .await
    {
        Ok(event_id) => (StatusCode::OK, Json(json!({"event_id": event_id}))).into_response(),
        Err(err) => ingest_error_response(err),
    }
}

async fn state_event<H>(
    State(state): State<AppState<H>>,
    AxumPath((room_id, event_type, state_key)): AxumPath<(String, String, String)>,
    Query(query): Query<SendQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    write_state_event(state, room_id, event_type, state_key, query, headers, body).await
}

async fn state_event_empty_key<H>(
    State(state): State<AppState<H>>,
    AxumPath((room_id, event_type)): AxumPath<(String, String)>,
    Query(query): Query<SendQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    write_state_event(
        state,
        room_id,
        event_type,
        String::new(),
        query,
        headers,
        body,
    )
    .await
}

async fn write_state_event<H>(
    state: AppState<H>,
    room_id: String,
    event_type: String,
    state_key: String,
    query: SendQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let auth = match authorize(&state, &headers, query.user_id.as_deref()).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    let content = match parse_content(&body) {
        Ok(content) => content,
        Err(response) => return response,
    };
    let event_id = format!("${}", crate::new_ulid());
    let envelope = json!({
        "event_id": event_id,
        "room_id": room_id,
        "sender": auth.user_id,
        "type": event_type,
        "origin_server_ts": chrono::Utc::now().timestamp_millis(),
        "state_key": state_key,
        "content": content,
    });
    let event =
        match NormalizedEvent::from_matrix(&auth.appservice.source_id, "live", envelope, None) {
            Ok(event) => event,
            Err(err) => return ingest_error_response(err),
        };
    match Ingestor::with_hooks(&state.pool, state.hooks.clone())
        .ingest(&auth.appservice.source_id, "live", &[event])
        .await
    {
        Ok(_) => (StatusCode::OK, Json(json!({"event_id": event_id}))).into_response(),
        Err(err) => ingest_error_response(err),
    }
}

fn parse_content(body: &[u8]) -> Result<Value, Response> {
    let content: Value = serde_json::from_slice(body).map_err(|_| {
        matrix_error(
            StatusCode::BAD_REQUEST,
            "M_BAD_JSON",
            "Request body must be valid JSON",
        )
    })?;
    if !content.is_object() {
        return Err(matrix_error(
            StatusCode::BAD_REQUEST,
            "M_BAD_JSON",
            "Event content must be a JSON object",
        ));
    }
    Ok(content)
}

struct AuthorizedAppservice {
    appservice: Appservice,
    user_id: String,
}

async fn authorize<H>(
    state: &AppState<H>,
    headers: &HeaderMap,
    requested_user_id: Option<&str>,
) -> Result<AuthorizedAppservice, Response> {
    let token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(bearer_token);
    let Some(token) = token else {
        return Err(unknown_token());
    };
    let hash = hash_token(token);
    let appservice = Repository::new(&state.pool)
        .get_appservice_by_token_hash(&hash)
        .await
        .map_err(|_| internal_error())?
        .ok_or_else(unknown_token)?;

    let (user_id, explicit) = match requested_user_id {
        Some(user_id) => (user_id.to_owned(), true),
        None => (
            format!("@{}:{}", appservice.sender_localpart, state.server_name),
            false,
        ),
    };
    // The appservice's own sender_localpart identity is always allowed;
    // only an explicitly asserted ?user_id= must fall into the users namespace.
    if explicit && !is_in_users_namespace(&appservice.namespaces, &user_id) {
        return Err(matrix_error(
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "user_id is outside this appservice's users namespace",
        ));
    }
    Ok(AuthorizedAppservice {
        appservice,
        user_id,
    })
}

fn bearer_token(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("bearer") && !token.trim().is_empty()).then(|| token.trim())
}

fn hash_token(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

#[derive(Debug, Deserialize)]
struct NamespaceEntry {
    exclusive: bool,
    regex: String,
}

#[derive(Debug, Deserialize)]
struct Namespaces {
    #[serde(default)]
    users: Vec<NamespaceEntry>,
}

fn is_in_users_namespace(serialized: &str, user_id: &str) -> bool {
    let Ok(namespaces) = serde_json::from_str::<Namespaces>(serialized) else {
        return false;
    };
    namespaces.users.iter().any(|entry| {
        // `exclusive` is part of the registration schema and retained in the
        // database. Namespace authorization is based on the regex itself.
        let _exclusive = entry.exclusive;
        Regex::new(&format!(r"\A(?:{})\z", entry.regex)).is_ok_and(|regex| regex.is_match(user_id))
    })
}

fn ingest_error_response(err: IngestError) -> Response {
    match err {
        IngestError::InvalidEvent(_) => matrix_error(
            StatusCode::BAD_REQUEST,
            "M_BAD_JSON",
            "Invalid Matrix event",
        ),
        _ => {
            tracing::error!(plugin = %"core", "Matrix CS ingest failed");
            internal_error()
        }
    }
}

fn unknown_token() -> Response {
    matrix_error(
        StatusCode::UNAUTHORIZED,
        "M_UNKNOWN_TOKEN",
        "Unknown or missing appservice access token",
    )
}

fn internal_error() -> Response {
    matrix_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "M_UNKNOWN",
        "Internal server error",
    )
}

fn matrix_error(status: StatusCode, errcode: &str, error: &str) -> Response {
    (status, Json(json!({"errcode": errcode, "error": error}))).into_response()
}

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("failed to scan connector registrations: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid Matrix appservice registration in {0}")]
    InvalidRegistration(String),
    #[error(transparent)]
    Repository(#[from] crate::repo::RepoError),
}

#[derive(Debug, Deserialize)]
struct RegistrationFile {
    id: String,
    as_token: String,
    sender_localpart: String,
    namespaces: Value,
}

#[derive(Debug, Deserialize, Default)]
struct ConnectorManifest {
    source_id: Option<String>,
    id: Option<String>,
}

/// Scan `<connectors_dir>/*/registration.yaml`, register the source rows
/// required by ingest, and upsert appservice records with only token hashes.
pub async fn load_and_register(
    pool: &DbPool,
    connectors_dir: &Path,
) -> Result<usize, RegistryError> {
    let mut registration_paths = Vec::new();
    match std::fs::read_dir(connectors_dir) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    let registration = entry.path().join("registration.yaml");
                    if registration.is_file() {
                        registration_paths.push(registration);
                    }
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err.into()),
    }
    registration_paths.sort();

    // A rescan replaces the appservice registry: rotated as_token hashes and
    // removed connectors must not remain valid. Server startup runs this
    // before listening, so no requests observe the brief empty window.
    pool.execute("DELETE FROM core_appservices")
        .await
        .map_err(crate::repo::RepoError::from)?;
    let repository = Repository::new(pool);
    for path in &registration_paths {
        let contents = std::fs::read_to_string(path)?;
        let registration: RegistrationFile = serde_yaml::from_str(&contents)
            .map_err(|_| RegistryError::InvalidRegistration(path.display().to_string()))?;
        if registration.id.is_empty()
            || registration.as_token.is_empty()
            || registration.sender_localpart.is_empty()
        {
            return Err(RegistryError::InvalidRegistration(
                path.display().to_string(),
            ));
        }
        validate_namespaces(&registration.namespaces)
            .map_err(|_| RegistryError::InvalidRegistration(path.display().to_string()))?;

        let connector_dir = path
            .parent()
            .ok_or_else(|| RegistryError::InvalidRegistration(path.display().to_string()))?;
        let connector = connector_dir
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(&registration.id)
            .to_owned();
        let source_id = source_id_for(connector_dir, &registration.id)?;
        let now = chrono::Utc::now().to_rfc3339();
        repository
            .upsert_source(&Source {
                source_id: source_id.clone(),
                source_type: "matrix".into(),
                external_id: Some(registration.id.clone()),
                display_name: Some(connector.clone()),
                avatar_sha256: None,
                config: None,
                created_at: now.clone(),
                updated_at: now.clone(),
            })
            .await?;
        repository
            .upsert_appservice(&Appservice {
                token_hash: hash_token(&registration.as_token),
                source_id,
                appservice_id: registration.id,
                connector,
                sender_localpart: registration.sender_localpart,
                namespaces: serde_json::to_string(&registration.namespaces)
                    .expect("Value serialization cannot fail"),
                registered_at: now,
            })
            .await?;
    }
    Ok(registration_paths.len())
}

fn source_id_for(connector_dir: &Path, appservice_id: &str) -> Result<String, RegistryError> {
    let manifest_path = connector_dir.join("manifest.yaml");
    if !manifest_path.exists() {
        return Ok(format!("matrix:{appservice_id}"));
    }
    let contents = std::fs::read_to_string(&manifest_path)?;
    let manifest: ConnectorManifest = serde_yaml::from_str(&contents)
        .map_err(|_| RegistryError::InvalidRegistration(manifest_path.display().to_string()))?;
    Ok(manifest
        .source_id
        .filter(|value| !value.is_empty())
        .or(manifest.id.filter(|value| !value.is_empty()))
        .unwrap_or_else(|| format!("matrix:{appservice_id}")))
}

fn validate_namespaces(namespaces: &Value) -> Result<(), ()> {
    let parsed: Namespaces = serde_json::from_value(namespaces.clone()).map_err(|_| ())?;
    for entry in parsed.users {
        Regex::new(&format!(r"\A(?:{})\z", entry.regex)).map_err(|_| ())?;
    }
    Ok(())
}

/// Convenience startup hook using the configured connector directory.
pub async fn register_configured_connectors(
    pool: &DbPool,
    config: &AppConfig,
) -> Result<usize, RegistryError> {
    load_and_register(pool, Path::new(&config.connectors_dir)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::HookError;

    #[test]
    fn namespace_regex_matches_full_string_and_fails_closed() {
        let namespaces = json!({
            "users": [{"exclusive": false, "regex": "@bridge_.*:example\\.org"}]
        })
        .to_string();
        assert!(is_in_users_namespace(
            &namespaces,
            "@bridge_user:example.org"
        ));
        assert!(!is_in_users_namespace(
            &namespaces,
            "prefix@bridge_user:example.org"
        ));
        assert!(!is_in_users_namespace(
            r#"{"users":[{"exclusive":true,"regex":"["}]}"#,
            "@bridge_user:example.org"
        ));
        assert!(!is_in_users_namespace(
            "not json",
            "@bridge_user:example.org"
        ));
    }

    #[test]
    fn bearer_header_scheme_is_case_insensitive_and_requires_token() {
        assert_eq!(bearer_token("Bearer abc"), Some("abc"));
        assert_eq!(bearer_token("bearer abc"), Some("abc"));
        assert_eq!(bearer_token("Basic abc"), None);
        assert_eq!(bearer_token("Bearer "), None);
        assert_eq!(bearer_token("Bearer"), None);
    }

    #[tokio::test]
    async fn malformed_content_and_ingest_failures_use_matrix_error_envelopes() {
        let invalid_json = parse_content(b"{").unwrap_err();
        assert_eq!(invalid_json.status(), StatusCode::BAD_REQUEST);
        let invalid_content = parse_content(b"[]").unwrap_err();
        assert_eq!(invalid_content.status(), StatusCode::BAD_REQUEST);

        for (response, expected_status, expected_code) in [
            (
                ingest_error_response(IngestError::InvalidEvent("bad".into())),
                StatusCode::BAD_REQUEST,
                "M_BAD_JSON",
            ),
            (
                ingest_error_response(IngestError::Hook(HookError::new("rejected"))),
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
            ),
        ] {
            assert_eq!(response.status(), expected_status);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["errcode"], expected_code);
            assert!(body["error"].is_string());
        }
    }
}
