#![cfg(feature = "jira")]

//! Acceptance tests for task 26 (Jira connector plugin + builtin polling
//! driver). SQLite + local axum Jira REST mock; no live Jira/network/secrets.

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row as _;

use se_memory_core::backfill::ConnectorDriver;
use se_memory_core::config::{AppConfig, DbDriver, DbUrlConfig, HooksConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::HookEngine;
use se_memory_core::ingest::NormalizedEvent;
use se_memory_core::jira::{
    JiraAuth, JiraConnectorDriver, JiraDriverContext, JiraError, JiraInstanceType, JiraSettings,
};
use se_memory_core::new_ulid;
use se_memory_core::plugin_tools::PluginToolRegistry;
use se_memory_core::plugins::{PluginLoader, load_manifest};
use se_memory_core::projects::ProjectRepository;
use se_memory_core::repo::{Chat, Event, Message, Participant, Repository, Source};

const TOKEN: &str = "jira-test-mcp-token";
const NOW: &str = "2026-01-01T00:00:00Z";

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

struct LogBufferGuard(Arc<Mutex<Vec<u8>>>);

impl Write for LogBufferGuard {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogBufferGuard;

    fn make_writer(&'a self) -> Self::Writer {
        LogBufferGuard(Arc::clone(&self.0))
    }
}

static LOG_BUFFER: OnceLock<LogBuffer> = OnceLock::new();

fn logs() -> String {
    let buffer = LOG_BUFFER.get_or_init(|| {
        let buffer = LogBuffer::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(buffer.clone())
            .finish();
        use tracing_subscriber::util::SubscriberInitExt as _;
        let _ = subscriber.try_init();
        buffer
    });
    String::from_utf8(
        buffer
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone(),
    )
    .unwrap_or_default()
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-jira-{label}-{}-{}",
        std::process::id(),
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create jira test dir");
    dir
}

fn plugin_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("plugins")
        .join("jira_connector")
}

async fn fresh_pool(dir: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
    db::init(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
    )
    .await
    .expect("init sqlite test db")
}

async fn create_project(pool: &DbPool, project_id: &str, name: &str) {
    let dialect = pool.dialect();
    let sql = format!(
        "INSERT INTO projects (project_id, name, description, status, metadata, created_at, updated_at) VALUES ({}, {}, NULL, 'active', NULL, {}, {})",
        dialect.placeholder(1),
        dialect.placeholder(2),
        dialect.placeholder(3),
        dialect.placeholder(4)
    );
    match pool {
        DbPool::Sqlite(pool) => {
            sqlx::query(&sql)
                .bind(project_id)
                .bind(name)
                .bind(NOW)
                .bind(NOW)
                .execute(pool)
                .await
                .unwrap();
        }
        DbPool::Postgres(pool) => {
            sqlx::query(&sql)
                .bind(project_id)
                .bind(name)
                .bind(NOW)
                .bind(NOW)
                .execute(pool)
                .await
                .unwrap();
        }
        DbPool::MySql(pool) => {
            sqlx::query(&sql)
                .bind(project_id)
                .bind(name)
                .bind(NOW)
                .bind(NOW)
                .execute(pool)
                .await
                .unwrap();
        }
    }
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::new();
    for chunk in input.chunks(3) {
        let bytes = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        output.push(TABLE[(bytes[0] >> 2) as usize] as char);
        output.push(TABLE[(((bytes[0] & 0x03) << 4) | (bytes[1] >> 4)) as usize] as char);
        if chunk.len() > 1 {
            output.push(TABLE[(((bytes[1] & 0x0f) << 2) | (bytes[2] >> 6)) as usize] as char);
        } else {
            output.push('=');
        }
        if chunk.len() > 2 {
            output.push(TABLE[(bytes[2] & 0x3f) as usize] as char);
        } else {
            output.push('=');
        }
    }
    output
}

#[derive(Clone)]
struct MockState {
    expected_auth: String,
    issues: Vec<Value>,
    comments: HashMap<String, Vec<Value>>,
    attachments: HashMap<String, (String, Vec<u8>)>,
    search_requests: usize,
    comment_requests: usize,
    attachment_requests: usize,
    auth_headers: Vec<String>,
    force_status: Option<u16>,
    delay_ms: u64,
}

type SharedMock = Arc<Mutex<MockState>>;

fn check_auth(state: &MockState, headers: &HeaderMap) -> Result<String, StatusCode> {
    let provided = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    if provided == state.expected_auth {
        Ok(provided)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn mock_search(
    State(state): State<SharedMock>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let delay;
    {
        let mut guard = state.lock().unwrap();
        guard.search_requests += 1;
        if let Some(header) = headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
        {
            guard.auth_headers.push(header.to_string());
        }
        if let Some(status) = guard.force_status {
            return StatusCode::from_u16(status).unwrap().into_response();
        }
        if let Err(status) = check_auth(&guard, &headers) {
            return status.into_response();
        }
        delay = guard.delay_ms;
    }
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let guard = state.lock().unwrap();
    if let Some(status) = guard.force_status {
        return StatusCode::from_u16(status).unwrap().into_response();
    }
    let start_at = query
        .get("startAt")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let max_results = query
        .get("maxResults")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(50)
        .max(1);
    let total = guard.issues.len();
    let end = (start_at + max_results).min(total);
    let page = if start_at >= total {
        Vec::new()
    } else {
        guard.issues[start_at..end].to_vec()
    };
    Json(json!({
        "startAt": start_at,
        "maxResults": max_results,
        "total": total,
        "issues": page,
    }))
    .into_response()
}

async fn mock_comments(
    State(state): State<SharedMock>,
    AxumPath(key): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let mut guard = state.lock().unwrap();
    guard.comment_requests += 1;
    if let Some(header) = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        guard.auth_headers.push(header.to_string());
    }
    if let Some(status) = guard.force_status {
        return StatusCode::from_u16(status).unwrap().into_response();
    }
    if let Err(status) = check_auth(&guard, &headers) {
        return status.into_response();
    }
    let comments = guard.comments.get(&key).cloned().unwrap_or_default();
    let start_at = query
        .get("startAt")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let max_results = query
        .get("maxResults")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(50)
        .max(1);
    let total = comments.len();
    let end = (start_at + max_results).min(total);
    let page = if start_at >= total {
        Vec::new()
    } else {
        comments[start_at..end].to_vec()
    };
    Json(json!({
        "startAt": start_at,
        "maxResults": max_results,
        "total": total,
        "comments": page,
    }))
    .into_response()
}

async fn mock_attachment(
    State(state): State<SharedMock>,
    AxumPath((id, filename)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let mut guard = state.lock().unwrap();
    guard.attachment_requests += 1;
    if let Some(header) = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        guard.auth_headers.push(header.to_string());
    }
    if let Some(status) = guard.force_status {
        return StatusCode::from_u16(status).unwrap().into_response();
    }
    if let Err(status) = check_auth(&guard, &headers) {
        return status.into_response();
    }
    let key = format!("{id}/{filename}");
    match guard.attachments.get(&key).cloned() {
        Some((mime, bytes)) => ([(CONTENT_TYPE, mime)], bytes).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn mock_router(state: SharedMock) -> Router {
    Router::new()
        .route("/rest/api/3/search", get(mock_search))
        .route("/rest/api/2/search", get(mock_search))
        .route("/rest/api/3/issue/{key}/comment", get(mock_comments))
        .route("/rest/api/2/issue/{key}/comment", get(mock_comments))
        .route("/secure/attachment/{id}/{filename}", get(mock_attachment))
        .with_state(state)
}

fn issue_fixture(
    base_url: &str,
    key: &str,
    summary: &str,
    description: &str,
    status: &str,
    updated: &str,
    attachments: Vec<Value>,
) -> Value {
    let project = key.split_once('-').map(|(p, _)| p).unwrap_or("PROJ");
    json!({
        "id": format!("id-{key}"),
        "key": key,
        "self": format!("{base_url}/rest/api/3/issue/{key}"),
        "fields": {
            "project": {"key": project},
            "summary": summary,
            "description": description,
            "status": {"name": status, "statusCategory": {"key": "new", "name": "To Do"}},
            "assignee": {"displayName": "Alice", "accountId": "alice"},
            "priority": {"name": "High"},
            "sprint": {"name": "Sprint 1"},
            "issuetype": {"name": "Bug"},
            "reporter": {"displayName": "Bob", "accountId": "bob"},
            "created": "2026-01-01T00:00:00.000+0000",
            "updated": updated,
            "attachment": attachments,
        }
    })
}

fn comment_fixture(id: &str, author: &str, body: &str, created: &str, updated: &str) -> Value {
    json!({
        "id": id,
        "author": {"displayName": author, "accountId": author.to_lowercase()},
        "body": body,
        "created": created,
        "updated": updated,
    })
}

fn settings_for(
    base_url: &str,
    instance_type: JiraInstanceType,
    page_size: u32,
    bindings: &[(&str, &str)],
    timeout_s: u64,
) -> JiraSettings {
    JiraSettings {
        instance_type,
        base_url: base_url.to_string(),
        email_env: "JIRA_EMAIL".into(),
        api_token_env: "JIRA_API_TOKEN".into(),
        personal_access_token_env: "JIRA_PAT".into(),
        jql: "project = PROJ ORDER BY updated ASC".into(),
        poll_interval_s: 60,
        request_timeout_s: timeout_s,
        page_size,
        max_attachment_bytes: 1024 * 1024,
        project_bindings: bindings
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    }
}

fn cloud_lookup<'a>(email: &'a str, token: &'a str) -> impl Fn(&str) -> Option<String> + 'a {
    move |name| match name {
        "JIRA_EMAIL" => Some(email.to_string()),
        "JIRA_API_TOKEN" => Some(token.to_string()),
        _ => None,
    }
}

fn sqlite(pool: &DbPool) -> &sqlx::SqlitePool {
    match pool {
        DbPool::Sqlite(pool) => pool,
        _ => unreachable!("SQLite test pool expected"),
    }
}

struct Setup {
    dir: PathBuf,
    pool: DbPool,
    hooks: HookEngine,
    registry: PluginToolRegistry,
    loader: PluginLoader,
    descriptor: se_memory_core::plugins::PluginDescriptor,
    base_url: String,
    state: SharedMock,
    server: tokio::task::JoinHandle<()>,
}

impl Setup {
    async fn finish(self) {
        self.server.abort();
        self.pool.close().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn setup_fixture(
    label: &str,
    expected_auth: String,
    issues: Vec<Value>,
    comments: HashMap<String, Vec<Value>>,
    attachments: HashMap<String, (String, Vec<u8>)>,
) -> Setup {
    let _ = logs();
    let dir = temp_dir(label);
    let pool = fresh_pool(&dir).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let registry = PluginToolRegistry::new();
    let loader =
        PluginLoader::new(pool.clone(), Some(hooks.clone())).with_tool_registry(registry.clone());
    let descriptor = load_manifest(&plugin_dir()).expect("load jira_connector manifest");
    let config = AppConfig::default();
    loader
        .install(&descriptor, &config)
        .await
        .expect("install jira_connector plugin");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock Jira");
    let address = listener.local_addr().unwrap();
    let base_url = format!("http://{address}");
    let state = Arc::new(Mutex::new(MockState {
        expected_auth,
        issues,
        comments,
        attachments,
        search_requests: 0,
        comment_requests: 0,
        attachment_requests: 0,
        auth_headers: Vec::new(),
        force_status: None,
        delay_ms: 0,
    }));
    let app = mock_router(state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Setup {
        dir,
        pool,
        hooks,
        registry,
        loader,
        descriptor,
        base_url,
        state,
        server,
    }
}

fn build_driver(setup: &Setup, settings: JiraSettings, auth: JiraAuth) -> JiraConnectorDriver {
    JiraConnectorDriver::new(JiraDriverContext {
        source_id: "jira_main".into(),
        descriptor: setup.descriptor.clone(),
        settings,
        auth,
        pool: setup.pool.clone(),
        files_dir: setup.dir.join("files"),
        server_name: "localhost".into(),
        hooks: Some(setup.hooks.clone()),
    })
    .expect("construct jira driver")
}

async fn poll_and_get_issue(
    pool: &DbPool,
    registry: &PluginToolRegistry,
    issue_key: &str,
) -> Value {
    registry
        .execute(
            "get_issue",
            pool,
            &json!({"issue_key": issue_key, "limit": 50}),
        )
        .await
        .expect("get_issue plugin tool")
}

async fn seed_tg_message(
    pool: &DbPool,
    chat_id: &str,
    sender_id: &str,
    event_id: &str,
    ts: i64,
    text: &str,
) {
    let repo = Repository::new(pool);
    repo.upsert_source(&Source {
        source_id: "tg-src".into(),
        source_type: "matrix".into(),
        external_id: Some("tg-src-ext".into()),
        display_name: Some("Telegram".into()),
        avatar_sha256: None,
        config: None,
        created_at: NOW.into(),
        updated_at: NOW.into(),
    })
    .await
    .unwrap();
    let repo = Repository::new(pool);
    if repo.get_chat(chat_id).await.unwrap().is_none() {
        repo.upsert_chat(&Chat {
            chat_id: chat_id.into(),
            source_id: "tg-src".into(),
            external_id: Some(chat_id.into()),
            chat_type: "group".into(),
            title: Some("TG chat".into()),
            topic: None,
            avatar_sha256: None,
            is_archived: false,
            last_activity_ts: Some(ts),
            backfill_cursor: None,
            metadata: None,
            created_at: NOW.into(),
            updated_at: NOW.into(),
        })
        .await
        .unwrap();
    }
    if repo
        .get_participant("tg-src", sender_id)
        .await
        .unwrap()
        .is_none()
    {
        repo.upsert_participant(&Participant {
            participant_id: sender_id.into(),
            source_id: "tg-src".into(),
            external_id: Some(sender_id.into()),
            display_name: Some(sender_id.into()),
            username: Some(sender_id.into()),
            avatar_sha256: None,
            is_bot: false,
            metadata: None,
            created_at: NOW.into(),
            updated_at: NOW.into(),
        })
        .await
        .unwrap();
    }
    let repo = Repository::new(pool);
    repo.insert_event_and_message(
        &Event {
            event_id: event_id.into(),
            chat_id: chat_id.into(),
            sender_id: Some(sender_id.into()),
            event_type: "m.room.message".into(),
            origin_server_ts: ts,
            received_at: NOW.into(),
            provenance: "live".into(),
            json: json!({"event_id": event_id, "room_id": chat_id, "type": "m.room.message"})
                .to_string(),
        },
        &Message {
            event_id: event_id.into(),
            chat_id: chat_id.into(),
            sender_id: Some(sender_id.into()),
            origin_server_ts: ts,
            msg_type: "text".into(),
            text_body: Some(text.into()),
            reply_to_event_id: None,
            thread_root_id: None,
            is_edited: false,
            is_deleted: false,
            edit_ts: None,
            provenance: "live".into(),
            project_id: None,
            metadata: None,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn poll_fixture_ingests_issue_comments_properties_and_attachment() {
    let email = "alice@example.com";
    let token = format!("cloud-secret-{}", new_ulid().to_lowercase());
    let expected_auth = format!(
        "Basic {}",
        base64_encode(format!("{email}:{token}").as_bytes())
    );
    let placeholder_base = "http://127.0.0.1:0";
    let issue = issue_fixture(
        placeholder_base,
        "PROJ-1",
        "Fix login",
        "Initial description",
        "Open",
        "2026-01-01T00:05:00.000+0000",
        vec![json!({
            "id": "att1",
            "filename": "log.txt",
            "mimeType": "text/plain",
            "size": 11,
            "content": format!("{placeholder_base}/secure/attachment/att1/log.txt"),
            "created": "2026-01-01T00:03:00.000+0000",
        })],
    );
    let mut comments = HashMap::new();
    let mut comment_one = comment_fixture(
        "1001",
        "Alice",
        "Looks good",
        "2026-01-01T00:01:00.000+0000",
        "2026-01-01T00:01:00.000+0000",
    );
    comment_one["attachments"] = json!([{
        "id": "catt1",
        "filename": "note.txt",
        "mimeType": "text/plain",
        "size": 12,
        "content": format!("{placeholder_base}/secure/attachment/catt1/note.txt"),
        "created": "2026-01-01T00:01:30.000+0000",
    }]);
    comments.insert(
        "PROJ-1".into(),
        vec![
            comment_one,
            comment_fixture(
                "1002",
                "Bob",
                "Please add tests",
                "2026-01-01T00:02:00.000+0000",
                "2026-01-01T00:02:00.000+0000",
            ),
        ],
    );
    let mut attachments = HashMap::new();
    attachments.insert(
        "att1/log.txt".into(),
        ("text/plain".into(), b"hello log\n".to_vec()),
    );
    attachments.insert(
        "catt1/note.txt".into(),
        ("text/plain".into(), b"comment file".to_vec()),
    );
    let setup = setup_fixture("poll", expected_auth, vec![issue], comments, attachments).await;
    // The mock base URL is only known after binding; patch fixture URLs.
    {
        let mut state = setup.state.lock().unwrap();
        let base = setup.base_url.clone();
        let issue = &mut state.issues[0];
        issue["self"] = json!(format!("{base}/rest/api/3/issue/PROJ-1"));
        issue["fields"]["attachment"][0]["content"] =
            json!(format!("{base}/secure/attachment/att1/log.txt"));
        state.comments.get_mut("PROJ-1").unwrap()[0]["attachments"][0]["content"] =
            json!(format!("{base}/secure/attachment/catt1/note.txt"));
    }
    create_project(&setup.pool, "project_alpha", "Alpha").await;

    let settings = settings_for(
        &setup.base_url,
        JiraInstanceType::Cloud,
        50,
        &[("PROJ", "project_alpha")],
        5,
    );
    let auth = JiraAuth::resolve(&settings, &cloud_lookup(email, &token)).expect("resolve auth");
    let driver = build_driver(&setup, settings, auth);
    let status = ConnectorDriver::start(&driver).await.expect("start driver");
    assert!(status.running);
    let stats = driver.poll_once().await.expect("poll once");
    assert_eq!(stats.issues_seen, 1);
    assert_eq!(stats.issues_processed, 1);
    assert_eq!(stats.issues_skipped, 0);
    assert_eq!(stats.events_generated, 6);
    assert_eq!(stats.events_inserted, 6);
    assert_eq!(stats.messages_projected, 6);

    let sqlite_pool = sqlite(&setup.pool);
    let chat_row = sqlx::query(
        "SELECT chat_id, chat_type, external_id, title, backfill_cursor FROM chats WHERE source_id = 'jira_main' AND external_id = 'PROJ-1'",
    )
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    let chat_id: String = chat_row.get("chat_id");
    let chat_type: String = chat_row.get("chat_type");
    let external_id: String = chat_row.get("external_id");
    let title: String = chat_row.get("title");
    let cursor: Option<String> = chat_row.get("backfill_cursor");
    assert_eq!(chat_type, "issue");
    assert_eq!(external_id, "PROJ-1");
    assert_eq!(title, "PROJ-1: Fix login");
    assert_eq!(cursor.as_deref(), Some("1767225900000"));

    let message_rows = sqlx::query(
        "SELECT event_id, msg_type, text_body, provenance, is_edited, project_id FROM messages WHERE chat_id = ? ORDER BY origin_server_ts ASC, event_id ASC",
    )
    .bind(&chat_id)
    .fetch_all(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(message_rows.len(), 6);
    let msg_types: Vec<String> = message_rows.iter().map(|row| row.get("msg_type")).collect();
    assert!(msg_types.contains(&"comment".to_string()));
    assert!(msg_types.contains(&"system".to_string()));
    assert!(msg_types.contains(&"file".to_string()));
    for row in &message_rows {
        assert_eq!(row.get::<String, _>("provenance"), "live");
        assert_eq!(
            row.get::<Option<String>, _>("project_id").as_deref(),
            Some("project_alpha")
        );
    }
    let description_text: String = message_rows
        .iter()
        .find(|row| row.get::<String, _>("event_id") == "jira:jira_main:PROJ-1:desc")
        .map(|row| row.get::<Option<String>, _>("text_body").unwrap())
        .expect("description message");
    assert_eq!(description_text, "Initial description");
    let status_message = message_rows
        .iter()
        .find(|row| row.get::<String, _>("msg_type") == "system")
        .expect("status system message");
    assert_eq!(
        status_message
            .get::<Option<String>, _>("text_body")
            .as_deref(),
        Some("Issue status: Open")
    );
    assert!(
        message_rows.iter().any(|row| {
            row.get::<String, _>("event_id") == "jira:jira_main:PROJ-1:comment:1001"
                && row.get::<Option<String>, _>("text_body").as_deref() == Some("Looks good")
        }),
        "comment 1001 projected"
    );

    let issue_row = sqlx::query(
        "SELECT project_key, summary, status, status_category, assignee, priority, sprint, issue_type, reporter, description, updated_ts FROM jira_connector_issues WHERE source_id = 'jira_main' AND issue_key = 'PROJ-1'",
    )
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(
        issue_row.get::<Option<String>, _>("project_key").as_deref(),
        Some("PROJ")
    );
    assert_eq!(
        issue_row.get::<Option<String>, _>("status").as_deref(),
        Some("Open")
    );
    assert_eq!(
        issue_row.get::<Option<String>, _>("assignee").as_deref(),
        Some("Alice")
    );
    assert_eq!(
        issue_row.get::<Option<String>, _>("priority").as_deref(),
        Some("High")
    );
    assert_eq!(
        issue_row.get::<Option<String>, _>("sprint").as_deref(),
        Some("Sprint 1")
    );
    assert_eq!(
        issue_row.get::<Option<String>, _>("issue_type").as_deref(),
        Some("Bug")
    );
    assert_eq!(
        issue_row.get::<Option<String>, _>("reporter").as_deref(),
        Some("Bob")
    );
    assert_eq!(issue_row.get::<i64, _>("updated_ts"), 1_767_225_900_000);

    let comment_rows = sqlx::query(
        "SELECT comment_id, author, body, event_id FROM jira_connector_comments ORDER BY comment_id",
    )
    .fetch_all(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(comment_rows.len(), 2);
    assert_eq!(comment_rows[0].get::<String, _>("author"), "Alice");
    assert_eq!(
        comment_rows[0].get::<String, _>("event_id"),
        "jira:jira_main:PROJ-1:comment:1001"
    );

    // Attachment went to CAS + files + attachments with an mxc mapping.
    let expected_sha = hex::encode(Sha256::digest(b"hello log\n"));
    let file_row =
        sqlx::query("SELECT sha256, disk_path, mime_type, size_bytes FROM files WHERE sha256 = ?")
            .bind(&expected_sha)
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    let sha256: String = file_row.get("sha256");
    assert_eq!(sha256, expected_sha);
    let disk_path: String = file_row.get("disk_path");
    assert_eq!(
        disk_path,
        format!("{}/{}/{}.bin", &sha256[0..2], &sha256[2..4], sha256)
    );
    assert_eq!(
        std::fs::read(setup.dir.join("files").join(&disk_path)).unwrap(),
        b"hello log\n"
    );
    assert_eq!(file_row.get::<String, _>("mime_type"), "text/plain");
    assert_eq!(file_row.get::<i64, _>("size_bytes"), 10);
    let attachment_row = sqlx::query(
        "SELECT attachment_id, event_id, sha256, filename, role FROM attachments WHERE filename = 'log.txt'",
    )
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(
        attachment_row.get::<String, _>("event_id"),
        "jira:jira_main:PROJ-1:attachment:att1"
    );
    assert_eq!(
        attachment_row
            .get::<Option<String>, _>("filename")
            .as_deref(),
        Some("log.txt")
    );
    assert_eq!(attachment_row.get::<String, _>("role"), "file");
    let comment_attachment =
        sqlx::query("SELECT event_id, filename, role FROM attachments WHERE filename = 'note.txt'")
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    assert_eq!(
        comment_attachment.get::<String, _>("event_id"),
        "jira:jira_main:PROJ-1:comment:1001:attachment:catt1"
    );
    assert_eq!(comment_attachment.get::<String, _>("role"), "file");
    let media_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM core_media_map")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    assert_eq!(media_count, 2);

    // Project binding and fast-path project_id.
    let project_chat_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM project_chats WHERE project_id = 'project_alpha' AND chat_id = ?",
    )
    .bind(&chat_id)
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(project_chat_count, 1);

    // get_issue declarative tool returns issue properties + compact comments.
    let rows = poll_and_get_issue(&setup.pool, &setup.registry, "PROJ-1").await;
    let rows = rows.as_array().expect("array rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["issue_key"], "PROJ-1");
    assert_eq!(rows[0]["status"], "Open");
    assert_eq!(rows[0]["assignee"], "Alice");
    assert_eq!(rows[0]["priority"], "High");
    assert_eq!(rows[0]["sprint"], "Sprint 1");
    assert_eq!(rows[0]["comment_id"], "1001");
    assert_eq!(rows[0]["comment_body"], "Looks good");
    assert_eq!(rows[1]["comment_id"], "1002");
    assert_eq!(rows[1]["comment_author"], "Bob");

    // Credentials never leaked into logs.
    let captured = logs();
    assert!(
        !captured.contains(&token),
        "Jira API token leaked into logs"
    );
    assert!(!captured.contains(email), "Jira email leaked into logs");

    setup.finish().await;
}

#[tokio::test]
async fn pagination_incremental_idempotent_repoll_and_comment_edit() {
    let token = format!("increment-secret-{}", new_ulid().to_lowercase());
    let email = "inc@example.com";
    let expected_auth = format!(
        "Basic {}",
        base64_encode(format!("{email}:{token}").as_bytes())
    );
    let placeholder = "http://127.0.0.1:0";
    let issues = vec![
        issue_fixture(
            placeholder,
            "PROJ-1",
            "One",
            "Desc one",
            "Open",
            "2026-01-01T00:05:00.000+0000",
            vec![],
        ),
        issue_fixture(
            placeholder,
            "PROJ-2",
            "Two",
            "Desc two",
            "Open",
            "2026-01-01T00:06:00.000+0000",
            vec![],
        ),
        issue_fixture(
            placeholder,
            "PROJ-3",
            "Three",
            "Desc three",
            "Open",
            "2026-01-01T00:07:00.000+0000",
            vec![],
        ),
    ];
    let mut comments = HashMap::new();
    comments.insert(
        "PROJ-1".into(),
        vec![
            comment_fixture(
                "1001",
                "Alice",
                "First comment",
                "2026-01-01T00:01:00.000+0000",
                "2026-01-01T00:01:00.000+0000",
            ),
            comment_fixture(
                "1002",
                "Bob",
                "Second comment",
                "2026-01-01T00:02:00.000+0000",
                "2026-01-01T00:02:00.000+0000",
            ),
        ],
    );
    comments.insert(
        "PROJ-2".into(),
        vec![comment_fixture(
            "2001",
            "Alice",
            "Two comment",
            "2026-01-01T00:03:00.000+0000",
            "2026-01-01T00:03:00.000+0000",
        )],
    );
    comments.insert(
        "PROJ-3".into(),
        vec![comment_fixture(
            "3001",
            "Bob",
            "Three comment",
            "2026-01-01T00:04:00.000+0000",
            "2026-01-01T00:04:00.000+0000",
        )],
    );
    let setup = setup_fixture("increment", expected_auth, issues, comments, HashMap::new()).await;
    let settings = settings_for(
        &setup.base_url,
        JiraInstanceType::Cloud,
        2,
        &[("PROJ", "project_alpha")],
        5,
    );
    let auth = JiraAuth::resolve(&settings, &cloud_lookup(email, &token)).expect("auth");
    let driver = build_driver(&setup, settings, auth);
    let stats = driver.poll_once().await.expect("first poll");
    assert_eq!(stats.issues_seen, 3);
    assert_eq!(stats.issues_processed, 3);
    let sqlite_pool = sqlite(&setup.pool);
    let search_requests_after_first = setup.state.lock().unwrap().search_requests;
    assert!(
        search_requests_after_first >= 2,
        "pagination must fetch two pages"
    );
    let chats_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM chats WHERE chat_type = 'issue'")
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    assert_eq!(chats_count, 3);
    let events_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    let messages_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    let comment_requests_after_first = setup.state.lock().unwrap().comment_requests;
    assert_eq!(comment_requests_after_first, 3);

    // Re-poll the same increment: no duplicates, no extra comment fetches.
    let again = driver.poll_once().await.expect("repeat poll");
    assert_eq!(again.issues_seen, 3);
    assert_eq!(again.issues_processed, 0);
    assert_eq!(again.issues_skipped, 3);
    assert_eq!(again.events_generated, 0);
    assert_eq!(again.events_inserted, 0);
    assert_eq!(again.messages_projected, 0);
    assert!(setup.state.lock().unwrap().search_requests > search_requests_after_first);
    assert_eq!(
        setup.state.lock().unwrap().comment_requests,
        comment_requests_after_first
    );
    let events_after_repeat: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    let messages_after_repeat: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    assert_eq!(events_after_repeat, events_count);
    assert_eq!(messages_after_repeat, messages_count);

    // Update PROJ-1: description edit, comment edit, status transition.
    {
        let mut state = setup.state.lock().unwrap();
        let issue = &mut state.issues[0];
        issue["fields"]["description"] = json!("Updated description");
        issue["fields"]["status"]["name"] = json!("Closed");
        issue["fields"]["updated"] = json!("2026-01-01T00:10:00.000+0000");
        let comments = state.comments.get_mut("PROJ-1").unwrap();
        comments[1]["body"] = json!("Second comment edited");
        comments[1]["updated"] = json!("2026-01-01T00:09:00.000+0000");
    }
    let changed = driver.poll_once().await.expect("incremental poll");
    assert_eq!(changed.issues_seen, 3);
    assert_eq!(changed.issues_processed, 1);
    assert_eq!(changed.issues_skipped, 2);
    assert_eq!(changed.events_generated, 3);
    assert_eq!(changed.events_inserted, 3);
    assert_eq!(changed.messages_projected, 1);
    let messages_after_edit: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    let events_after_edit: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    // Only the new status system message adds a projected row.
    assert_eq!(messages_after_edit, messages_count + 1);

    let desc_row = sqlx::query(
        "SELECT text_body, is_edited, edit_ts FROM messages WHERE event_id = 'jira:jira_main:PROJ-1:desc'",
    )
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(
        desc_row.get::<Option<String>, _>("text_body").as_deref(),
        Some("Updated description")
    );
    assert!(desc_row.get::<bool, _>("is_edited"));
    assert_eq!(
        desc_row.get::<Option<i64>, _>("edit_ts"),
        Some(1_767_226_200_000)
    );

    let comment_row = sqlx::query(
        "SELECT text_body, is_edited, edit_ts FROM messages WHERE event_id = 'jira:jira_main:PROJ-1:comment:1002'",
    )
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(
        comment_row.get::<Option<String>, _>("text_body").as_deref(),
        Some("Second comment edited")
    );
    assert!(comment_row.get::<bool, _>("is_edited"));
    assert_eq!(
        comment_row.get::<Option<i64>, _>("edit_ts"),
        Some(1_767_226_140_000)
    );
    let edit_event_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM events WHERE event_id = 'jira:jira_main:PROJ-1:comment:1002:edit:1767226140000'",
    )
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(edit_event_count, 1);
    let status_row = sqlx::query(
        "SELECT msg_type, text_body FROM messages WHERE event_id = 'jira:jira_main:PROJ-1:status:1767226200000'",
    )
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(status_row.get::<String, _>("msg_type"), "system");
    assert_eq!(
        status_row.get::<Option<String>, _>("text_body").as_deref(),
        Some("Status changed: Open -> Closed")
    );
    let stored_comment: (String, i64) = sqlx::query_as(
        "SELECT body, updated_ts FROM jira_connector_comments WHERE issue_key = 'PROJ-1' AND comment_id = '1002'",
    )
    .fetch_one(sqlite_pool)
    .await
    .unwrap();
    assert_eq!(stored_comment.0, "Second comment edited");
    assert_eq!(stored_comment.1, 1_767_226_140_000);
    let stored_status: String =
        sqlx::query_scalar("SELECT status FROM jira_connector_issues WHERE issue_key = 'PROJ-1'")
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    assert_eq!(stored_status, "Closed");
    let cursor: Option<String> =
        sqlx::query_scalar("SELECT backfill_cursor FROM chats WHERE external_id = 'PROJ-1'")
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    assert_eq!(cursor.as_deref(), Some("1767226200000"));

    // Repoll after update does not grow anything.
    let stable = driver.poll_once().await.expect("stable poll");
    assert_eq!(stable.issues_processed, 0);
    let messages_after_stable: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    let events_after_stable: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    assert_eq!(messages_after_stable, messages_after_edit);
    assert_eq!(events_after_stable, events_after_edit);

    setup.finish().await;
}

#[tokio::test]
async fn cloud_and_server_dc_auth_headers_and_missing_env() {
    let _ = logs();
    let cloud_email = "cloud@example.com";
    let cloud_token = format!("cloud-auth-secret-{}", new_ulid().to_lowercase());
    let cloud_issue = issue_fixture(
        "http://127.0.0.1:0",
        "PROJ-10",
        "Cloud issue",
        "Cloud desc",
        "Open",
        "2026-01-01T00:05:00.000+0000",
        vec![],
    );
    let cloud_setup = setup_fixture(
        "auth-cloud",
        format!(
            "Basic {}",
            base64_encode(format!("{cloud_email}:{cloud_token}").as_bytes())
        ),
        vec![cloud_issue],
        HashMap::new(),
        HashMap::new(),
    )
    .await;
    let cloud_settings = settings_for(&cloud_setup.base_url, JiraInstanceType::Cloud, 50, &[], 5);
    let cloud_auth =
        JiraAuth::resolve(&cloud_settings, &cloud_lookup(cloud_email, &cloud_token)).unwrap();
    let cloud_driver = build_driver(&cloud_setup, cloud_settings, cloud_auth);
    cloud_driver.poll_once().await.expect("cloud poll");
    let headers = cloud_setup.state.lock().unwrap().auth_headers.clone();
    assert!(!headers.is_empty());
    assert!(headers.iter().all(|header| header
        == &format!(
            "Basic {}",
            base64_encode(format!("{cloud_email}:{cloud_token}").as_bytes())
        )));
    cloud_setup.finish().await;

    let pat = format!("pat-secret-{}", new_ulid().to_lowercase());
    let server_issue = issue_fixture(
        "http://127.0.0.1:0",
        "PROJ-11",
        "Server issue",
        "Server desc",
        "Open",
        "2026-01-01T00:05:00.000+0000",
        vec![],
    );
    let server_setup = setup_fixture(
        "auth-server",
        format!("Bearer {pat}"),
        vec![server_issue],
        HashMap::new(),
        HashMap::new(),
    )
    .await;
    let server_settings = settings_for(
        &server_setup.base_url,
        JiraInstanceType::ServerDc,
        50,
        &[],
        5,
    );
    let server_auth = JiraAuth::resolve(&server_settings, &|name| {
        (name == "JIRA_PAT").then(|| pat.clone())
    })
    .unwrap();
    let server_driver = build_driver(&server_setup, server_settings.clone(), server_auth);
    server_driver.poll_once().await.expect("server poll");
    let headers = server_setup.state.lock().unwrap().auth_headers.clone();
    assert!(!headers.is_empty());
    assert!(
        headers
            .iter()
            .all(|header| header == &format!("Bearer {pat}"))
    );

    // Missing env: explicit error naming the env variable, no secret leak.
    let missing = JiraAuth::resolve(&server_settings, &|_| None).unwrap_err();
    assert!(matches!(missing, JiraError::MissingCredentials(_)));
    assert!(missing.to_string().contains("JIRA_PAT"));
    let captured = logs();
    assert!(!captured.contains(&cloud_token));
    assert!(!captured.contains(&pat));
    server_setup.finish().await;
}

#[tokio::test]
async fn api_failure_and_timeout_do_not_advance_cursor_or_leak_secret() {
    let email = "fail@example.com";
    let token = format!("fail-secret-{}", new_ulid().to_lowercase());
    let expected_auth = format!(
        "Basic {}",
        base64_encode(format!("{email}:{token}").as_bytes())
    );
    let issue = issue_fixture(
        "http://127.0.0.1:0",
        "PROJ-20",
        "Failure issue",
        "Desc",
        "Open",
        "2026-01-01T00:05:00.000+0000",
        vec![],
    );
    let setup = setup_fixture(
        "failure",
        expected_auth,
        vec![issue],
        HashMap::new(),
        HashMap::new(),
    )
    .await;
    let settings = settings_for(&setup.base_url, JiraInstanceType::Cloud, 50, &[], 1);
    let auth = JiraAuth::resolve(&settings, &cloud_lookup(email, &token)).unwrap();
    let driver = build_driver(&setup, settings, auth);
    driver.poll_once().await.expect("initial poll");
    let sqlite_pool = sqlite(&setup.pool);
    let cursor_before: Option<String> =
        sqlx::query_scalar("SELECT backfill_cursor FROM chats WHERE external_id = 'PROJ-20'")
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    let messages_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();

    // Server error / 401 on next increment: cursor and data stay unchanged.
    {
        let mut state = setup.state.lock().unwrap();
        let issue = &mut state.issues[0];
        issue["fields"]["description"] = json!("Changed description");
        issue["fields"]["updated"] = json!("2026-01-01T00:20:00.000+0000");
        state.force_status = Some(401);
    }
    let error = driver.poll_once().await.unwrap_err();
    assert_eq!(error, JiraError::HttpStatus { status: 401 });
    let cursor_after: Option<String> =
        sqlx::query_scalar("SELECT backfill_cursor FROM chats WHERE external_id = 'PROJ-20'")
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    assert_eq!(cursor_after, cursor_before);
    let messages_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(sqlite_pool)
        .await
        .unwrap();
    assert_eq!(messages_after, messages_before);

    // Timeout behaves the same and is classified retryable.
    {
        let mut state = setup.state.lock().unwrap();
        state.force_status = None;
        state.delay_ms = 1_200;
    }
    let timeout_error = driver.poll_once().await.unwrap_err();
    assert!(
        matches!(timeout_error, JiraError::Timeout { .. }),
        "{timeout_error:?}"
    );
    assert!(timeout_error.is_retryable());
    let cursor_after_timeout: Option<String> =
        sqlx::query_scalar("SELECT backfill_cursor FROM chats WHERE external_id = 'PROJ-20'")
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    assert_eq!(cursor_after_timeout, cursor_before);

    // Recovery: next poll applies the pending increment.
    setup.state.lock().unwrap().delay_ms = 0;
    let recovered = driver.poll_once().await.expect("poll after errors");
    assert_eq!(recovered.issues_processed, 1);
    let cursor_recovered: Option<String> =
        sqlx::query_scalar("SELECT backfill_cursor FROM chats WHERE external_id = 'PROJ-20'")
            .fetch_one(sqlite_pool)
            .await
            .unwrap();
    assert_eq!(cursor_recovered.as_deref(), Some("1767226800000"));
    let captured = logs();
    assert!(
        !captured.contains(&token),
        "secret leaked into logs after API errors"
    );
    assert!(!error.to_string().contains(&token));
    assert!(!timeout_error.to_string().contains(&token));
    setup.finish().await;
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn mcp_unified_project_feed_get_issue_and_plugin_lifecycle() {
    use axum::body::to_bytes;
    use axum::http::Request;
    use tower::ServiceExt;

    use se_memory_core::mcp::http::router_with_registry;

    let email = "mcp@example.com";
    let token = format!("mcp-jira-secret-{}", new_ulid().to_lowercase());
    let expected_auth = format!(
        "Basic {}",
        base64_encode(format!("{email}:{token}").as_bytes())
    );
    let placeholder = "http://127.0.0.1:0";
    let issue = issue_fixture(
        placeholder,
        "PROJ-30",
        "Unified feed",
        "Issue description",
        "Open",
        "2026-01-01T00:05:00.000+0000",
        vec![],
    );
    let mut comments = HashMap::new();
    comments.insert(
        "PROJ-30".into(),
        vec![comment_fixture(
            "3001",
            "Alice",
            "Jira comment",
            "2026-01-01T00:01:00.000+0000",
            "2026-01-01T00:01:00.000+0000",
        )],
    );
    let setup = setup_fixture("mcp", expected_auth, vec![issue], comments, HashMap::new()).await;
    create_project(&setup.pool, "project_alpha", "Alpha").await;

    // Seed a TG chat in the same project with messages around Jira events.
    seed_tg_message(
        &setup.pool,
        "tg-chat",
        "tg-alice",
        "tg-ev-1",
        1_767_225_630_000, // 00:00:30
        "TG before jira comment",
    )
    .await;
    seed_tg_message(
        &setup.pool,
        "tg-chat",
        "tg-alice",
        "tg-ev-2",
        1_767_225_750_000, // 00:02:30
        "TG after jira comment",
    )
    .await;
    ProjectRepository::new(&setup.pool)
        .assign_chat("project_alpha", "tg-chat", "primary", None)
        .await
        .unwrap();

    let settings = settings_for(
        &setup.base_url,
        JiraInstanceType::Cloud,
        50,
        &[("PROJ", "project_alpha")],
        5,
    );
    let auth = JiraAuth::resolve(&settings, &cloud_lookup(email, &token)).unwrap();
    let driver = build_driver(&setup, settings, auth);
    driver.poll_once().await.expect("poll for MCP");

    let app = router_with_registry(Arc::new(setup.pool.clone()), TOKEN, setup.registry.clone());
    async fn post_rpc(
        app: &Router,
        body: &Value,
        session: Option<&str>,
    ) -> (StatusCode, Value, Option<String>) {
        let mut builder = Request::builder()
            .method("POST")
            .uri("http://127.0.0.1/mcp")
            .header("host", "127.0.0.1")
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("authorization", format!("Bearer {TOKEN}"));
        if let Some(session) = session {
            builder = builder.header("mcp-session-id", session);
        }
        let response = app
            .clone()
            .oneshot(builder.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let session_header = response
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value = if content_type.starts_with("application/json") {
            serde_json::from_slice(&bytes).unwrap()
        } else {
            let text = String::from_utf8(bytes.to_vec()).unwrap();
            let data = text
                .lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(str::trim)
                .find(|line| line.starts_with('{'))
                .unwrap();
            serde_json::from_str(data).unwrap()
        };
        (status, value, session_header)
    }
    let init = post_rpc(
        &app,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "jira-test", "version": "0.1.0"}
            }
        }),
        None,
    )
    .await;
    let session = init.2.expect("initialize session header");
    let ack = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("http://127.0.0.1/mcp")
                .header("host", "127.0.0.1")
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("mcp-session-id", &session)
                .body(Body::from(
                    json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(ack.status().is_success());

    let list_names = |body: &Value| -> Vec<String> {
        body["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_string())
            .collect()
    };
    let (_, list, _) = post_rpc(
        &app,
        &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        Some(&session),
    )
    .await;
    let names = list_names(&list);
    assert!(names.contains(&"get_issue".to_string()));
    assert!(names.contains(&"get_messages".to_string()));

    let (_, feed_response, _) = post_rpc(
        &app,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "get_messages",
                "arguments": {
                    "project_id": "project_alpha",
                    "fields": "id,chat,ts,text,type,provenance,project",
                    "limit": 100
                }
            }
        }),
        Some(&session),
    )
    .await;
    assert_eq!(feed_response["result"]["isError"], false);
    let feed_text = feed_response["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let feed: Value = serde_json::from_str(feed_text).unwrap();
    let messages = feed["messages"].as_array().unwrap();
    let texts: Vec<String> = messages
        .iter()
        .map(|message| message["text"].as_str().unwrap_or("").to_string())
        .collect();
    assert!(texts.contains(&"TG before jira comment".to_string()));
    assert!(texts.contains(&"Issue description".to_string()));
    assert!(texts.contains(&"Jira comment".to_string()));
    assert!(texts.contains(&"TG after jira comment".to_string()));
    let timestamps: Vec<i64> = messages
        .iter()
        .map(|message| message["ts"].as_i64().unwrap())
        .collect();
    let mut sorted = timestamps.clone();
    sorted.sort();
    assert_eq!(timestamps, sorted, "project feed must be chronological");
    assert!(messages.iter().any(|m| m["type"] == "comment"));
    assert!(messages.iter().any(|m| m["type"] == "system"));
    assert!(messages.iter().any(|m| m["type"] == "text"));
    assert!(messages.iter().all(|m| m["project"] == "project_alpha"));
    assert!(messages.iter().all(|m| m["provenance"] == "live"));

    let (_, issue_response, _) = post_rpc(
        &app,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "get_issue", "arguments": {"issue_key": "PROJ-30", "limit": 10}}
        }),
        Some(&session),
    )
    .await;
    assert_eq!(issue_response["result"]["isError"], false);
    let issue_text = issue_response["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let issue_rows: Value = serde_json::from_str(issue_text).unwrap();
    let rows = issue_rows.as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["issue_key"], "PROJ-30");
    assert_eq!(rows[0]["status"], "Open");
    assert_eq!(rows[0]["comment_id"], "3001");
    assert_eq!(rows[0]["comment_body"], "Jira comment");

    // Disable removes the tool but preserves plugin tables.
    setup.loader.disable("jira_connector").await.unwrap();
    let (_, list, _) = post_rpc(
        &app,
        &json!({"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {}}),
        Some(&session),
    )
    .await;
    assert!(!list_names(&list).contains(&"get_issue".to_string()));
    let table_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('jira_connector_issues','jira_connector_comments')",
    )
    .fetch_one(sqlite(&setup.pool))
    .await
    .unwrap();
    assert_eq!(table_count, 2);

    // Enable restores the tool and it still works.
    setup
        .loader
        .enable(&setup.descriptor, &AppConfig::default())
        .await
        .unwrap();
    let (_, list, _) = post_rpc(
        &app,
        &json!({"jsonrpc": "2.0", "id": 6, "method": "tools/list", "params": {}}),
        Some(&session),
    )
    .await;
    assert!(list_names(&list).contains(&"get_issue".to_string()));
    let (_, issue_response, _) = post_rpc(
        &app,
        &json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {"name": "get_issue", "arguments": {"issue_key": "PROJ-30", "limit": 10}}
        }),
        Some(&session),
    )
    .await;
    assert_eq!(issue_response["result"]["isError"], false);

    // Uninstall removes tool and only plugin tables.
    setup
        .loader
        .uninstall(&setup.descriptor, false)
        .await
        .unwrap();
    let (_, list, _) = post_rpc(
        &app,
        &json!({"jsonrpc": "2.0", "id": 8, "method": "tools/list", "params": {}}),
        Some(&session),
    )
    .await;
    assert!(!list_names(&list).contains(&"get_issue".to_string()));
    let table_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('jira_connector_issues','jira_connector_comments')",
    )
    .fetch_one(sqlite(&setup.pool))
    .await
    .unwrap();
    assert_eq!(table_count, 0);
    let core_messages: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(sqlite(&setup.pool))
        .await
        .unwrap();
    assert!(
        core_messages >= 4,
        "core tables are untouched by plugin uninstall"
    );

    setup.finish().await;
}

#[test]
fn plugin_config_validates_and_stores_only_env_names() {
    let descriptor = load_manifest(&plugin_dir()).expect("load manifest");
    let settings = JiraSettings::from_descriptor(&descriptor).expect("plugin config validates");
    assert_eq!(settings.instance_type, JiraInstanceType::Cloud);
    assert_eq!(settings.email_env, "JIRA_EMAIL");
    assert_eq!(settings.api_token_env, "JIRA_API_TOKEN");
    assert_eq!(settings.personal_access_token_env, "JIRA_PAT");
    assert_eq!(settings.page_size, 50);
    assert_eq!(
        settings.project_bindings.get("PROJ").map(String::as_str),
        Some("project_alpha")
    );
    let raw = std::fs::read_to_string(plugin_dir().join("config.yaml")).unwrap();
    assert!(raw.contains("email_env: JIRA_EMAIL"));
    assert!(raw.contains("api_token_env: JIRA_API_TOKEN"));
    assert!(raw.contains("personal_access_token_env: JIRA_PAT"));
    assert!(!raw.contains("api_token:"));
    assert!(!raw.contains("password:"));
}

#[tokio::test]
async fn drive_trait_lifecycle_start_status_stop() {
    let setup = setup_fixture(
        "trait",
        "Basic x".into(),
        vec![],
        HashMap::new(),
        HashMap::new(),
    )
    .await;
    let settings = settings_for(&setup.base_url, JiraInstanceType::Cloud, 50, &[], 5);
    let auth = JiraAuth::resolve(&settings, &cloud_lookup("trait@example.com", "t")).unwrap();
    let driver = build_driver(&setup, settings, auth);
    assert_eq!(ConnectorDriver::source_id(&driver), "jira_main");
    let status = ConnectorDriver::start(&driver).await.unwrap();
    assert!(status.running);
    assert_eq!(status.source_id, "jira_main");
    ConnectorDriver::stop(&driver).await.unwrap();
    assert!(!ConnectorDriver::status(&driver).await.unwrap().running);
    // Polling-only MVP: range backfill is explicitly unsupported.
    let err = ConnectorDriver::backfill(
        &driver,
        se_memory_core::backfill::BackfillRange {
            job_id: "job".into(),
            source_id: "jira_main".into(),
            chat_id: None,
            from_ts: 0,
            to_ts: i64::MAX,
            cursor: None,
        },
        &NoopSink,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        se_memory_core::backfill::DriverError::UnsupportedMode { .. }
    ));
    setup.finish().await;
}

struct NoopSink;

#[async_trait::async_trait]
impl se_memory_core::backfill::BackfillBatchSink for NoopSink {
    async fn write_batch(
        &self,
        _events: Vec<NormalizedEvent>,
        _next_cursor: Option<String>,
    ) -> Result<se_memory_core::backfill::BatchInsertion, se_memory_core::backfill::DriverError>
    {
        Ok(Default::default())
    }

    async fn progress(&self, _message: &str) {}
}

async fn external_backend_smoke(driver: DbDriver, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip jira_connector integration for {driver:?}: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip jira_connector integration for {driver:?}: {env_name} is empty");
        return;
    }
    let _ = logs();
    let suffix = new_ulid().to_lowercase();
    let mut config = AppConfig::default();
    config.db.driver = driver.as_str().into();
    let section = DbUrlConfig {
        url_env: env_name.into(),
        pool: 2,
    };
    match driver {
        DbDriver::Postgres => config.db.postgres = Some(section),
        DbDriver::Mysql => config.db.mysql = Some(section),
        DbDriver::Sqlite => unreachable!(),
    }
    let url_for_lookup = url.clone();
    let pool = db::init_with_env(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
        &|name| (name == env_name).then(|| url_for_lookup.clone()),
    )
    .await
    .unwrap_or_else(|error| panic!("{driver:?} connect/migrate failed: {error}"));
    let dir = temp_dir("external");
    let registry = PluginToolRegistry::new();
    let loader = PluginLoader::new(pool.clone(), None).with_tool_registry(registry.clone());
    let descriptor = load_manifest(&plugin_dir()).unwrap();
    match loader.install(&descriptor, &AppConfig::default()).await {
        Ok(_) => {}
        Err(se_memory_core::plugins::PluginError::AlreadyInstalled(_)) => {}
        Err(error) => panic!("{driver:?} plugin install failed: {error}"),
    }
    let project_id = format!("jira_smoke_proj_{suffix}");
    create_project(&pool, &project_id, "Jira smoke").await;
    let source_id = format!("jira_smoke_{suffix}");
    let issue_key = format!("SMOKE-{}", &suffix[..8]);
    let issue = issue_fixture(
        "http://127.0.0.1:0",
        &issue_key,
        "Smoke issue",
        "Smoke description",
        "Open",
        "2026-01-01T00:05:00.000+0000",
        vec![],
    );
    let mut comments = HashMap::new();
    comments.insert(
        issue_key.clone(),
        vec![comment_fixture(
            "9001",
            "Alice",
            "Smoke comment",
            "2026-01-01T00:01:00.000+0000",
            "2026-01-01T00:01:00.000+0000",
        )],
    );
    let expected_auth = format!("Bearer smoke-pat-{suffix}");
    let setup_placeholder = expected_auth.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(Mutex::new(MockState {
        expected_auth: setup_placeholder,
        issues: vec![issue],
        comments,
        attachments: HashMap::new(),
        search_requests: 0,
        comment_requests: 0,
        attachment_requests: 0,
        auth_headers: Vec::new(),
        force_status: None,
        delay_ms: 0,
    }));
    let app = mock_router(state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let settings = JiraSettings {
        instance_type: JiraInstanceType::ServerDc,
        base_url: base_url.clone(),
        email_env: "JIRA_EMAIL".into(),
        api_token_env: "JIRA_API_TOKEN".into(),
        personal_access_token_env: "JIRA_PAT".into(),
        jql: format!("key = {issue_key}"),
        poll_interval_s: 60,
        request_timeout_s: 5,
        page_size: 50,
        max_attachment_bytes: 1024 * 1024,
        project_bindings: HashMap::from([(
            issue_key.split_once('-').unwrap().0.to_string(),
            project_id.clone(),
        )])
        .into_iter()
        .collect(),
    };
    let pat = expected_auth.trim_start_matches("Bearer ").to_string();
    let auth =
        JiraAuth::resolve(&settings, &|name| (name == "JIRA_PAT").then(|| pat.clone())).unwrap();
    let driver = JiraConnectorDriver::new(JiraDriverContext {
        source_id: source_id.clone(),
        descriptor: descriptor.clone(),
        settings,
        auth,
        pool: pool.clone(),
        files_dir: dir.join("files"),
        server_name: "localhost".into(),
        hooks: None,
    })
    .unwrap();
    let stats = driver
        .poll_once()
        .await
        .unwrap_or_else(|error| panic!("{driver:?} poll failed: {error}"));
    assert_eq!(stats.issues_processed, 1);
    let rows = registry
        .execute(
            "get_issue",
            &pool,
            &json!({"issue_key": issue_key, "limit": 10}),
        )
        .await
        .unwrap_or_else(|error| panic!("{driver:?} get_issue failed: {error}"));
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["comment_id"], "9001");
    server.abort();
    let _ = loader.uninstall(&descriptor, false).await;
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn postgres_jira_connector_smoke_env_gated() {
    external_backend_smoke(DbDriver::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_jira_connector_smoke_env_gated() {
    external_backend_smoke(DbDriver::Mysql, "SEMEMORY_TEST_MYSQL_URL").await;
}
