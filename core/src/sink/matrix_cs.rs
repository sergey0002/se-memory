//! Matrix Client-Server API surface used by appservices to write events.
//!
//! The appservice `/transactions` endpoint is intentionally absent: Matrix
//! homeservers call that endpoint on appservices, while this sink is the
//! homeserver in the connector relationship.

use std::fs::{self, OpenOptions};
use std::future::poll_fn;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::rejection::QueryRejection;
use axum::extract::{DefaultBodyLimit, OriginalUri, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::config::AppConfig;
use crate::db::DbPool;
use crate::ingest::{HookDispatcher, IngestError, Ingestor, NoopHookDispatcher, NormalizedEvent};
use crate::repo::{Appservice, Chat, FileRecord, Participant, Repository, SendTxn, Source};

const MAX_UPLOAD_BYTES: usize = 20 * 1024 * 1024;
const SUPPORTED_VERSIONS: &[&str] = &[
    "r0.0.1", "r0.1.0", "r0.2.0", "r0.3.0", "r0.4.0", "r0.5.0", "r0.6.0", "r0.6.1", "v1.1", "v1.2",
    "v1.3", "v1.4", "v1.5", "v1.6", "v1.7", "v1.8", "v1.9", "v1.10", "v1.11",
];

#[derive(Clone)]
struct AppState<H> {
    pool: Arc<DbPool>,
    server_name: String,
    files_dir: PathBuf,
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
    router_with_hooks_and_files_dir(pool, server_name, PathBuf::from("data/files"), hooks)
}

/// Build the combined Matrix CS sink and minimal homeserver shim using an
/// explicit local media CAS root.
pub fn router_with_files_dir(
    pool: Arc<DbPool>,
    server_name: impl Into<String>,
    files_dir: impl Into<PathBuf>,
) -> Router {
    router_with_hooks_and_files_dir(pool, server_name, files_dir, NoopHookDispatcher)
}

/// Hook-enabled variant of [`router_with_files_dir`].
pub fn router_with_hooks_and_files_dir<H>(
    pool: Arc<DbPool>,
    server_name: impl Into<String>,
    files_dir: impl Into<PathBuf>,
    hooks: H,
) -> Router
where
    H: HookDispatcher + Clone + 'static,
{
    let state = AppState {
        pool,
        server_name: server_name.into(),
        files_dir: files_dir.into(),
        hooks,
    };
    Router::new()
        .route("/_matrix/client/versions", get(versions))
        .route("/_matrix/client/v3/account/whoami", get(whoami))
        .route("/_matrix/client/v3/register", post(register))
        .route("/_matrix/client/v3/createRoom", post(create_room::<H>))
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
        .route(
            "/_matrix/client/v3/profile/{user_id}",
            get(get_profile::<H>).put(put_displayname::<H>),
        )
        .route(
            "/_matrix/client/v3/profile/{user_id}/displayname",
            get(get_displayname::<H>).put(put_displayname::<H>),
        )
        .route(
            "/_matrix/client/v3/profile/{user_id}/avatar_url",
            get(get_avatar_url::<H>).put(put_avatar_url::<H>),
        )
        .route("/_matrix/client/v3/joined_rooms", get(joined_rooms::<H>))
        .route("/_matrix/client/v3/sync", get(sync::<H>))
        .route("/_matrix/client/v1/media/config", get(media_config::<H>))
        .route(
            "/_matrix/client/v1/appservice/{appservice_id}/ping",
            post(appservice_ping::<H>),
        )
        .route("/_matrix/media/v3/upload", post(upload_media::<H>))
        .route("/_matrix/media/r0/upload", post(upload_media::<H>))
        .route(
            "/_matrix/media/v3/download/{server}/{media_id}",
            get(download_media::<H>),
        )
        .route(
            "/_matrix/media/r0/download/{server}/{media_id}",
            get(download_media::<H>),
        )
        .fallback(unrecognized)
        .method_not_allowed_fallback(method_not_allowed)
        .layer(DefaultBodyLimit::max(MAX_UPLOAD_BYTES))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct SendQuery {
    user_id: Option<String>,
}

fn send_query(query: Result<Query<SendQuery>, QueryRejection>) -> Result<SendQuery, Response> {
    query.map(|Query(query)| query).map_err(|_| {
        matrix_error(
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Invalid query parameters",
        )
    })
}

async fn send_event<H>(
    State(state): State<AppState<H>>,
    AxumPath((room_id, event_type, txn_id)): AxumPath<(String, String, String)>,
    query: Result<Query<SendQuery>, QueryRejection>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let query = match send_query(query) {
        Ok(query) => query,
        Err(response) => return response,
    };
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
    query: Result<Query<SendQuery>, QueryRejection>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let query = match send_query(query) {
        Ok(query) => query,
        Err(response) => return response,
    };
    write_state_event(state, room_id, event_type, state_key, query, headers, body).await
}

async fn state_event_empty_key<H>(
    State(state): State<AppState<H>>,
    AxumPath((room_id, event_type)): AxumPath<(String, String)>,
    query: Result<Query<SendQuery>, QueryRejection>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let query = match send_query(query) {
        Ok(query) => query,
        Err(response) => return response,
    };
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

async fn versions() -> Json<Value> {
    Json(json!({
        "versions": SUPPORTED_VERSIONS,
        "unstable_features": {}
    }))
}

/// `GET /_matrix/client/v3/account/whoami` with the appservice `as_token`
/// (MSC4190 style `?user_id=`). bridgev2 verifies its own identity at startup
/// right after `/register` and aborts if this returns 404.
async fn whoami<H>(
    State(state): State<AppState<H>>,
    Query(query): Query<SendQuery>,
    headers: HeaderMap,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    match authorize(&state, &headers, query.user_id.as_deref()).await {
        Ok(auth) => (StatusCode::OK, Json(json!({"user_id": auth.user_id}))).into_response(),
        Err(response) => response,
    }
}

#[derive(Debug, Deserialize)]
struct RegisterQuery {
    kind: Option<String>,
    user_id: Option<String>,
}

async fn register<H>(
    State(state): State<AppState<H>>,
    Query(query): Query<RegisterQuery>,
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
    if query
        .kind
        .as_deref()
        .is_some_and(|kind| kind != "appservice")
    {
        return matrix_error(
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Only appservice registration is supported",
        );
    }
    if !body.is_empty() && serde_json::from_slice::<Value>(&body).is_err() {
        return matrix_error(
            StatusCode::BAD_REQUEST,
            "M_BAD_JSON",
            "Request body must be valid JSON",
        );
    }
    // The appservice token is the only credential this shim stores. Returning
    // it as the fake client access token lets the bridge use the same registry
    // authorization for subsequent CS API calls without storing another secret.
    (
        StatusCode::OK,
        Json(json!({
            "user_id": auth.user_id,
            "access_token": auth.access_token,
            "home_server": state.server_name,
            "device_id": format!("SEMEMORY{}", crate::new_ulid()),
        })),
    )
        .into_response()
}

#[derive(Debug, Deserialize, Default)]
struct CreateRoomBody {
    name: Option<String>,
    topic: Option<String>,
    room_alias_name: Option<String>,
}

async fn create_room<H>(
    State(state): State<AppState<H>>,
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
    let request: CreateRoomBody = if body.is_empty() {
        CreateRoomBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(request) => request,
            Err(_) => {
                return matrix_error(
                    StatusCode::BAD_REQUEST,
                    "M_BAD_JSON",
                    "Request body must be valid JSON",
                );
            }
        }
    };
    let room_id = format!("!{}:{}", crate::new_ulid(), state.server_name);
    let now = chrono::Utc::now().to_rfc3339();
    let metadata = request
        .room_alias_name
        .as_deref()
        .map(|alias| json!({"room_alias_name": alias}).to_string());
    let chat = Chat {
        chat_id: room_id.clone(),
        source_id: auth.appservice.source_id,
        external_id: Some(room_id.clone()),
        chat_type: "room".to_owned(),
        title: request.name,
        topic: request.topic,
        avatar_sha256: None,
        is_archived: false,
        last_activity_ts: None,
        backfill_cursor: None,
        metadata,
        created_at: now.clone(),
        updated_at: now,
    };
    match Repository::new(&state.pool).upsert_chat(&chat).await {
        Ok(()) => (StatusCode::OK, Json(json!({"room_id": room_id}))).into_response(),
        Err(_) => internal_error(),
    }
}

async fn joined_rooms<H>(
    State(state): State<AppState<H>>,
    Query(query): Query<SendQuery>,
    headers: HeaderMap,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let auth = match authorize(&state, &headers, query.user_id.as_deref()).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    match Repository::new(&state.pool)
        .list_chats_by_source(&auth.appservice.source_id)
        .await
    {
        Ok(chats) => (
            StatusCode::OK,
            Json(json!({"joined_rooms": chats.into_iter().map(|chat| chat.chat_id).collect::<Vec<_>>()})),
        )
            .into_response(),
        Err(_) => internal_error(),
    }
}

async fn sync<H>(
    State(state): State<AppState<H>>,
    Query(query): Query<SendQuery>,
    headers: HeaderMap,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    if let Err(response) = authorize(&state, &headers, query.user_id.as_deref()).await {
        return response;
    }
    (
        StatusCode::OK,
        Json(json!({
            "next_batch": format!("s_{}", crate::new_ulid()),
            "rooms": {"join": {}}
        })),
    )
        .into_response()
}

async fn media_config<H>(
    State(state): State<AppState<H>>,
    Query(query): Query<SendQuery>,
    headers: HeaderMap,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    if let Err(response) = authorize(&state, &headers, query.user_id.as_deref()).await {
        return response;
    }
    (
        StatusCode::OK,
        Json(json!({"m.upload.size": MAX_UPLOAD_BYTES})),
    )
        .into_response()
}

async fn appservice_ping<H>(
    State(state): State<AppState<H>>,
    AxumPath(appservice_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let auth = match authorize(&state, &headers, None).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    if auth.appservice.appservice_id != appservice_id {
        return matrix_error(
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "Appservice ID does not match the access token",
        );
    }
    (StatusCode::OK, Json(json!({"duration_ms": 0}))).into_response()
}

async fn get_profile<H>(
    State(state): State<AppState<H>>,
    AxumPath(user_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    profile_response(state, user_id, headers).await
}

async fn get_displayname<H>(
    State(state): State<AppState<H>>,
    AxumPath(user_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    profile_response(state, user_id, headers).await
}

async fn profile_response<H>(state: AppState<H>, user_id: String, headers: HeaderMap) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let auth = match authorize_profile_user(&state, &headers, &user_id).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    match Repository::new(&state.pool)
        .get_participant(&auth.appservice.source_id, &user_id)
        .await
    {
        Ok(Some(participant)) => {
            let mut response = serde_json::Map::new();
            if let Some(displayname) = participant.display_name {
                response.insert("displayname".into(), json!(displayname));
            }
            (StatusCode::OK, Json(Value::Object(response))).into_response()
        }
        Ok(None) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(_) => internal_error(),
    }
}

#[derive(Debug, Deserialize)]
struct DisplaynameBody {
    displayname: String,
}

async fn put_displayname<H>(
    State(state): State<AppState<H>>,
    AxumPath(user_id): AxumPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    let auth = match authorize_profile_user(&state, &headers, &user_id).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    let body: DisplaynameBody = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(_) => {
            return matrix_error(
                StatusCode::BAD_REQUEST,
                "M_BAD_JSON",
                "displayname must be a JSON string",
            );
        }
    };
    let repository = Repository::new(&state.pool);
    let now = chrono::Utc::now().to_rfc3339();
    let mut participant = match repository
        .get_participant(&auth.appservice.source_id, &user_id)
        .await
    {
        Ok(Some(participant)) => participant,
        Ok(None) => Participant {
            participant_id: user_id.clone(),
            source_id: auth.appservice.source_id.clone(),
            external_id: Some(user_id),
            display_name: None,
            username: None,
            avatar_sha256: None,
            is_bot: false,
            metadata: None,
            created_at: now.clone(),
            updated_at: now.clone(),
        },
        Err(_) => return internal_error(),
    };
    participant.display_name = Some(body.displayname);
    participant.updated_at = now;
    match repository.upsert_participant(&participant).await {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(_) => internal_error(),
    }
}

/// `GET /_matrix/client/v3/profile/{user_id}/avatar_url`. Matrix profile
/// avatars (`mxc://` URLs) are not mirrored by the HS-shim, so this reports
/// no avatar instead of 404 (bridgev2 checks it during bot profile update).
async fn get_avatar_url<H>(
    State(state): State<AppState<H>>,
    AxumPath(user_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    if let Err(response) = authorize_profile_user(&state, &headers, &user_id).await {
        return response;
    }
    (StatusCode::OK, Json(json!({}))).into_response()
}

/// `PUT /_matrix/client/v3/profile/{user_id}/avatar_url`. Accepted for
/// bridge startup compatibility (the bridge sets its configured bot avatar);
/// the `mxc://` value is validated but not persisted or downloaded.
async fn put_avatar_url<H>(
    State(state): State<AppState<H>>,
    AxumPath(user_id): AxumPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    if let Err(response) = authorize_profile_user(&state, &headers, &user_id).await {
        return response;
    }
    let Ok(body) = serde_json::from_slice::<Value>(&body) else {
        return matrix_error(
            StatusCode::BAD_REQUEST,
            "M_BAD_JSON",
            "avatar_url body must be a JSON object",
        );
    };
    let valid = body.as_object().is_some_and(|object| {
        object.is_empty()
            || object
                .get("avatar_url")
                .is_none_or(|value| value.is_null() || value.is_string())
    });
    if !valid {
        return matrix_error(
            StatusCode::BAD_REQUEST,
            "M_BAD_JSON",
            "avatar_url must be a JSON string or null",
        );
    }
    (StatusCode::OK, Json(json!({}))).into_response()
}

async fn authorize_profile_user<H>(
    state: &AppState<H>,
    headers: &HeaderMap,
    user_id: &str,
) -> Result<AuthorizedAppservice, Response> {
    let auth = authorize(state, headers, None).await?;
    let sender = format!(
        "@{}:{}",
        auth.appservice.sender_localpart, state.server_name
    );
    if user_id != sender && !is_in_users_namespace(&auth.appservice.namespaces, user_id) {
        return Err(matrix_error(
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "user_id is outside this appservice's users namespace",
        ));
    }
    Ok(auth)
}

#[derive(Debug, Deserialize)]
struct UploadQuery {
    user_id: Option<String>,
    #[allow(dead_code)]
    filename: Option<String>,
}

async fn upload_media<H>(
    State(state): State<AppState<H>>,
    Query(query): Query<UploadQuery>,
    headers: HeaderMap,
    body: Body,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    if let Err(response) = authorize(&state, &headers, query.user_id.as_deref()).await {
        return response;
    }
    if fs::create_dir_all(&state.files_dir).is_err() {
        return internal_error();
    }
    let temp_path = state
        .files_dir
        .join(format!(".upload-{}.tmp", crate::new_ulid()));
    let mut temp_file = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp_path)
    {
        Ok(file) => file,
        Err(_) => return internal_error(),
    };
    let mut hasher = Sha256::new();
    let mut total_bytes = 0usize;
    if let Err(response) =
        stream_body_to_temp(&mut temp_file, body, &mut hasher, &mut total_bytes).await
    {
        drop(temp_file);
        let _ = fs::remove_file(&temp_path);
        return response;
    }
    if temp_file.sync_all().is_err() {
        drop(temp_file);
        let _ = fs::remove_file(&temp_path);
        return internal_error();
    }
    drop(temp_file);

    let sha256 = hex::encode(hasher.finalize());
    let relative_path = cas_relative_path(&sha256);
    let absolute_path = state.files_dir.join(&relative_path);
    if let Some(parent) = absolute_path.parent()
        && let Err(_) = fs::create_dir_all(parent)
    {
        let _ = fs::remove_file(&temp_path);
        return internal_error();
    }
    let preexisting = absolute_path.exists();
    if publish_cas_temp(&temp_path, &absolute_path).is_err() {
        let _ = fs::remove_file(&temp_path);
        return internal_error();
    }
    let created_cas_file = !preexisting;

    let mime_type = content_type(&headers);
    let file = FileRecord {
        sha256: sha256.clone(),
        disk_path: relative_path.to_string_lossy().replace('\\', "/"),
        thumb_path: None,
        mime_type,
        size_bytes: total_bytes as i64,
        width: None,
        height: None,
        duration_ms: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    let mxc = format!("mxc://{}/{}", state.server_name, sha256);
    let repository = Repository::new(&state.pool);
    if repository.insert_file(&file).await.is_err() {
        // Best-effort cleanup: only remove an object this upload published,
        // never a pre-existing/deduplicated CAS file. Crash/races between
        // publication and DB insert can still leave orphans for GC.
        if created_cas_file {
            let _ = fs::remove_file(&absolute_path);
        }
        return internal_error();
    }
    if repository.upsert_media_map(&mxc, &sha256).await.is_err() {
        // The published object is referenced by the inserted files row, so
        // keep it; a retry of the same upload can recreate the media map.
        return internal_error();
    }
    (StatusCode::OK, Json(json!({"content_uri": mxc}))).into_response()
}

async fn stream_body_to_temp(
    file: &mut fs::File,
    mut body: Body,
    hasher: &mut Sha256,
    total_bytes: &mut usize,
) -> Result<(), Response> {
    loop {
        let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
        let Some(frame) = frame else {
            return Ok(());
        };
        let frame = frame.map_err(|_| internal_error())?;
        let Ok(chunk) = frame.into_data() else {
            continue;
        };
        if chunk.is_empty() {
            continue;
        }
        if chunk.len() > MAX_UPLOAD_BYTES.saturating_sub(*total_bytes) {
            return Err(matrix_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "M_TOO_LARGE",
                "Media upload exceeds the 20 MiB limit",
            ));
        }
        file.write_all(&chunk).map_err(|_| internal_error())?;
        hasher.update(&chunk);
        *total_bytes += chunk.len();
    }
}

async fn download_media<H>(
    State(state): State<AppState<H>>,
    AxumPath((server, media_id)): AxumPath<(String, String)>,
) -> Response
where
    H: HookDispatcher + Clone + 'static,
{
    if server != state.server_name || !is_sha256(&media_id) {
        return media_not_found();
    }
    let mxc = format!("mxc://{server}/{media_id}");
    let file = match Repository::new(&state.pool).get_media_file(&mxc).await {
        Ok(Some(file)) => file,
        Ok(None) => return media_not_found(),
        Err(_) => return internal_error(),
    };
    if !is_sha256(&file.sha256) || file.sha256 != media_id {
        return media_not_found();
    }
    let expected_path = cas_relative_path(&file.sha256);
    if Path::new(&file.disk_path) != expected_path {
        return media_not_found();
    }
    let bytes = match fs::read(state.files_dir.join(expected_path)) {
        Ok(bytes) => bytes,
        Err(_) => return media_not_found(),
    };
    let mime = axum::http::HeaderValue::from_str(&file.mime_type)
        .unwrap_or_else(|_| axum::http::HeaderValue::from_static("application/octet-stream"));
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, mime)],
        bytes,
    )
        .into_response()
}

fn cas_relative_path(sha256: &str) -> PathBuf {
    PathBuf::from(&sha256[0..2])
        .join(&sha256[2..4])
        .join(format!("{sha256}.bin"))
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn content_type(headers: &HeaderMap) -> String {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim)
        .filter(|value| {
            !value.is_empty()
                && value.contains('/')
                && value.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'+' | b'.')
                })
        })
        .unwrap_or("application/octet-stream")
        .to_owned()
}

fn publish_cas_temp(temp_path: &Path, final_path: &Path) -> std::io::Result<bool> {
    if final_path.exists() {
        fs::remove_file(temp_path)?;
        Ok(false)
    } else {
        // Same-directory rename publishes the completed temporary file.
        // A concurrent upload has the same SHA-256 and therefore identical
        // bytes; replacing that path is safe and keeps one CAS object.
        fs::rename(temp_path, final_path)?;
        Ok(true)
    }
}

fn media_not_found() -> Response {
    matrix_error(
        StatusCode::NOT_FOUND,
        "M_NOT_FOUND",
        "Media not found in local CAS",
    )
}

fn sanitized_path_class(path: &str) -> &'static str {
    if path.starts_with("/_matrix/") {
        "/_matrix/*"
    } else {
        "/<unmatched>"
    }
}

async fn unrecognized(method: Method, OriginalUri(uri): OriginalUri) -> Response {
    let path_class = sanitized_path_class(uri.path());
    tracing::warn!(
        plugin = %"core",
        method = %method,
        path = path_class,
        "unrecognized Matrix API path"
    );
    matrix_error(
        StatusCode::NOT_FOUND,
        "M_UNRECOGNIZED",
        "Unrecognized request",
    )
}

async fn method_not_allowed(method: Method, OriginalUri(uri): OriginalUri) -> Response {
    let path_class = sanitized_path_class(uri.path());
    tracing::warn!(
        plugin = %"core",
        method = %method,
        path = path_class,
        "method not allowed for Matrix API path"
    );
    matrix_error(
        StatusCode::METHOD_NOT_ALLOWED,
        "M_UNRECOGNIZED",
        "Method not allowed for this endpoint",
    )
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
    access_token: String,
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
    let access_token = token.to_owned();
    let hash = hash_token(token);
    let appservice = Repository::new(&state.pool)
        .get_appservice_by_token_hash(&hash)
        .await
        .map_err(|_| internal_error())?
        .ok_or_else(unknown_token)?;

    let sender = format!("@{}:{}", appservice.sender_localpart, state.server_name);
    let (user_id, explicit) = match requested_user_id {
        Some(user_id) => (user_id.to_owned(), true),
        None => (sender.clone(), false),
    };
    // The appservice's own sender_localpart identity is always allowed (even
    // when explicitly asserted as ?user_id=, as bridgev2 does); other explicit
    // user IDs must fall into the users namespace.
    if explicit && user_id != sender && !is_in_users_namespace(&appservice.namespaces, &user_id) {
        return Err(matrix_error(
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "user_id is outside this appservice's users namespace",
        ));
    }
    Ok(AuthorizedAppservice {
        appservice,
        user_id,
        access_token,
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
    #[error("unsafe Matrix appservice registration in {0}")]
    UnsafeRegistration(String),
    #[error(
        "insecure permissions on Matrix appservice registration {0}: real tokens require owner-only mode (0600 or stricter, no group/other bits; chmod 600)"
    )]
    InsecurePermissions(String),
    #[error(transparent)]
    Repository(#[from] crate::repo::RepoError),
}

/// Real appservice registration files carry `as_token`/`hs_token` and must be
/// owner-only: `mode & 0o077 == 0` (0600 or stricter such as 0400). The
/// tracked repository stub uses `REPLACE_ME_*` placeholders for BOTH tokens
/// and is exempt so a fresh checkout with `connectors_dir: matrix_connectors`
/// still starts; replace tokens on the real stand and `chmod 600` the file.
/// Symlinks are rejected and metadata is read from the same opened fd that is
/// parsed (lstat/fstat dev+ino match on Unix).
fn is_placeholder_token(token: &str) -> bool {
    token.trim().starts_with("REPLACE_ME_")
}

fn read_registration_secure(path: &Path) -> Result<(String, std::fs::Metadata), RegistryError> {
    let link_meta = std::fs::symlink_metadata(path)?;
    if link_meta.file_type().is_symlink() {
        return Err(RegistryError::UnsafeRegistration(format!(
            "{}: symlink registration files are not allowed",
            path.display()
        )));
    }
    if !link_meta.is_file() {
        return Err(RegistryError::UnsafeRegistration(format!(
            "{}: registration path is not a regular file",
            path.display()
        )));
    }
    let mut file = std::fs::File::open(path)?;
    let file_meta = file.metadata()?;
    if !file_meta.is_file() {
        return Err(RegistryError::UnsafeRegistration(format!(
            "{}: registration path is not a regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if link_meta.dev() != file_meta.dev() || link_meta.ino() != file_meta.ino() {
            return Err(RegistryError::UnsafeRegistration(format!(
                "{}: registration file changed while being opened",
                path.display()
            )));
        }
    }
    let mut contents = String::new();
    std::io::Read::read_to_string(&mut file, &mut contents)?;
    Ok((contents, file_meta))
}

fn validate_registration_permissions(
    path: &Path,
    metadata: &std::fs::Metadata,
    as_token: &str,
    hs_token: Option<&str>,
) -> Result<(), RegistryError> {
    let both_placeholders =
        is_placeholder_token(as_token) && hs_token.is_some_and(is_placeholder_token);
    if both_placeholders {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(RegistryError::InsecurePermissions(format!(
                "{} (mode {:04o})",
                path.display(),
                mode
            )));
        }
    }
    #[cfg(not(unix))]
    let _ = (path, metadata);
    Ok(())
}

#[derive(Debug, Deserialize)]
struct RegistrationFile {
    id: String,
    as_token: String,
    #[serde(default)]
    hs_token: Option<String>,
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
                    // Include symlinks/non-files here too so secure reading
                    // rejects them explicitly instead of silently skipping.
                    if std::fs::symlink_metadata(&registration).is_ok() {
                        registration_paths.push(registration);
                    }
                }
            }
        }
        // A missing connectors directory means an empty registry: the atomic
        // replacement below still clears stale appservice token hashes.
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    registration_paths.sort();

    // Read and validate every registration before touching the database so
    // a broken connector cannot clear or partially replace a working registry.
    let mut entries = Vec::with_capacity(registration_paths.len());
    for path in &registration_paths {
        let (contents, metadata) = read_registration_secure(path)?;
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
        validate_registration_permissions(
            path,
            &metadata,
            &registration.as_token,
            registration.hs_token.as_deref(),
        )?;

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
        entries.push((
            Source {
                source_id: source_id.clone(),
                source_type: "matrix".into(),
                external_id: Some(registration.id.clone()),
                display_name: Some(connector.clone()),
                avatar_sha256: None,
                config: None,
                created_at: now.clone(),
                updated_at: now.clone(),
            },
            Appservice {
                token_hash: hash_token(&registration.as_token),
                source_id,
                appservice_id: registration.id,
                connector,
                sender_localpart: registration.sender_localpart,
                namespaces: serde_json::to_string(&registration.namespaces)
                    .expect("Value serialization cannot fail"),
                registered_at: now,
            },
        ));
    }
    Repository::new(pool)
        .replace_appservice_registry(&entries)
        .await?;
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

    #[test]
    fn media_path_validation_content_type_and_atomic_publication() {
        let sha = "0123456789abcdef".repeat(4);
        assert!(is_sha256(&sha));
        assert!(!is_sha256(&sha.to_uppercase()));
        assert!(!is_sha256("../etc/passwd"));
        assert_eq!(
            cas_relative_path(&sha),
            PathBuf::from("01/23").join(format!("{sha}.bin"))
        );

        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "image/png".parse().unwrap(),
        );
        assert_eq!(content_type(&headers), "image/png");
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "not a mime".parse().unwrap(),
        );
        assert_eq!(content_type(&headers), "application/octet-stream");
        headers.remove(axum::http::header::CONTENT_TYPE);
        assert_eq!(content_type(&headers), "application/octet-stream");

        let root = std::env::temp_dir().join(format!(
            "se-memory-cas-helper-{}",
            crate::new_ulid().to_lowercase()
        ));
        fs::create_dir_all(&root).unwrap();
        let path = root.join(cas_relative_path(&sha));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let first_temp = root.join(".first.tmp");
        fs::write(&first_temp, b"immutable test bytes").unwrap();
        assert!(publish_cas_temp(&first_temp, &path).unwrap());
        let second_temp = root.join(".second.tmp");
        fs::write(&second_temp, b"immutable test bytes").unwrap();
        assert!(!publish_cas_temp(&second_temp, &path).unwrap());
        assert!(!second_temp.exists());
        assert_eq!(fs::read(path).unwrap(), b"immutable test bytes");
    }

    #[tokio::test]
    async fn unknown_non_matrix_path_is_also_matrix_json_404() {
        let response = unrecognized(
            Method::GET,
            OriginalUri("/not-matrix?token=hidden".parse().unwrap()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}
