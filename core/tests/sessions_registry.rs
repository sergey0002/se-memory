//! Session registry, bindings and MCP session scope tests (task 18).
//!
//! SQLite always runs; PostgreSQL/MySQL smoke tests run only when
//! `SEMEMORY_TEST_PG_URL` / `SEMEMORY_TEST_MYSQL_URL` is set.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use se_memory_core::DbDriver;
use se_memory_core::config::{AppConfig, DbUrlConfig, HooksConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler};
use se_memory_core::ingest::{HookError, HookTx};
use se_memory_core::new_ulid;
use se_memory_core::sessions::{
    CreateBinding, RegisterSession, SESSION_BINDING_TOKEN_ENV, SESSION_ID_ENV, SESSION_TOKEN_ENV,
    SessionError, SessionRegistry, StdioSessionEnv, generate_binding_token, hash_binding_token,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-sessions-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create sessions test dir");
    dir
}

fn migration_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

async fn fresh_pool(dir: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
    db::init(&config, &migration_dir())
        .await
        .expect("init sqlite test db")
}

async fn insert_project(pool: &DbPool, project_id: &str, name: &str) {
    let now = "2026-12-17T00:00:00Z";
    pool.execute(&format!(
        "INSERT INTO projects (project_id, name, description, status, metadata, created_at, updated_at) \
         VALUES ('{project_id}', '{name}', NULL, 'active', NULL, '{now}', '{now}')"
    ))
    .await
    .expect("insert project");
}

#[tokio::test]
async fn migrations_create_session_tables_columns_and_fks_and_are_idempotent() {
    let dir = temp_dir("schema");
    let pool = fresh_pool(&dir).await;
    assert!(
        db::migrate(&pool, &migration_dir())
            .await
            .unwrap()
            .is_empty()
    );

    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite");
    };
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN (\
         'agent_sessions','session_bindings','compaction_events','session_state',\
         'session_notes','session_checkpoints','summary_nodes','session_leases',\
         'core_file_cursors') ORDER BY name",
    )
    .fetch_all(sqlite)
    .await
    .unwrap();
    assert_eq!(
        tables,
        vec![
            "agent_sessions",
            "compaction_events",
            "core_file_cursors",
            "session_bindings",
            "session_checkpoints",
            "session_leases",
            "session_notes",
            "session_state",
            "summary_nodes",
        ]
    );

    // messages gained token_count (default 0), salience and normalized_body.
    let message_columns: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT name, dflt_value FROM pragma_table_info('messages') WHERE name IN ('token_count','salience','normalized_body') ORDER BY name",
    )
    .fetch_all(sqlite)
    .await
    .unwrap();
    assert_eq!(
        message_columns,
        vec![
            ("normalized_body".to_string(), None),
            ("salience".to_string(), None),
            ("token_count".to_string(), Some("0".to_string())),
        ]
    );

    // FK from agent_sessions.chat_id to chats and from session_bindings to
    // agent_sessions exists on the portable schema.
    let session_chat_fk: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pragma_foreign_key_list('agent_sessions') \
         WHERE \"table\"='chats' AND \"from\"='chat_id'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(session_chat_fk, 1);
    let binding_session_fk: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pragma_foreign_key_list('session_bindings') \
         WHERE \"table\"='agent_sessions' AND \"from\"='session_id'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(binding_session_fk, 1);
    let unique_token_index: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='idx_session_bindings_token'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(unique_token_index, 1);

    // Exercise the extended session-memory DDL with a real session row.
    insert_project(&pool, "proj-schema", "Schema").await;
    let registry = SessionRegistry::new(&pool);
    let session = registry
        .register(RegisterSession::new("claude_code", "schema-session"))
        .await
        .unwrap();
    pool.execute(&format!(
        "INSERT INTO compaction_events (compaction_id, session_id, trigger_kind, summary_text, model, prompt_hash, created_at) \
         VALUES ('cmp-1', '{}', 'manual', 'summary', 'model-x', 'hash-x', 'now')",
        session.session_id
    ))
    .await
    .unwrap();
    pool.execute(&format!(
        "INSERT INTO session_state (session_id, brief_md, open_questions, version, updated_at) \
         VALUES ('{}', 'brief', '[\"q?\"]', 0, 'now')",
        session.session_id
    ))
    .await
    .unwrap();
    pool.execute(&format!(
        "INSERT INTO session_notes (note_id, session_id, kind, body, pinned, evidence, supersedes, created_at, created_by) \
         VALUES ('n-1', '{}', 'decision', 'do not trust model session_id', TRUE, '[\"e1\"]', NULL, 'now', 'agent')",
        session.session_id
    ))
    .await
    .unwrap();
    pool.execute(&format!(
        "INSERT INTO session_checkpoints (checkpoint_id, session_id, parent_checkpoint_id, trigger_kind, covered_to_event_id, state_json, token_estimate, created_at) \
         VALUES ('c-1', '{}', NULL, 'pre_compact', 'e9', '{{}}', 10, 'now')",
        session.session_id
    ))
    .await
    .unwrap();
    pool.execute(&format!(
        "INSERT INTO summary_nodes (summary_id, scope_type, scope_id, level, from_event_id, to_event_id, body, token_count, model, prompt_hash, created_at) \
         VALUES ('s-1', 'session', '{}', 1, 'e1', 'e9', 'node', 4, 'm', 'p', 'now')",
        session.session_id
    ))
    .await
    .unwrap();
    pool.execute(&format!(
        "INSERT INTO session_leases (lease_id, project_id, resource, session_id, expires_at, created_at) \
         VALUES ('l-1', 'proj-schema', 'file', '{}', 'later', 'now')",
        session.session_id
    ))
    .await
    .unwrap();
    pool.execute(
        "INSERT INTO core_file_cursors (source_id, path, device, inode, byte_offset, last_uuid, updated_at) \
         VALUES ('src-1', '/tmp/session.jsonl', 1, 2, 128, 'uuid-1', 'now')",
    )
    .await
    .unwrap();

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn register_session_is_idempotent_and_links_chat_project_parent_and_kind() {
    let dir = temp_dir("register");
    let pool = fresh_pool(&dir).await;
    insert_project(&pool, "proj-1", "Project One").await;
    insert_project(&pool, "proj-2", "Project Two").await;
    let registry = SessionRegistry::new(&pool);

    let mut input = RegisterSession::new("claude_code", "external-abc");
    input.project_id = Some("proj-1".into());
    input.cwd = Some("/work/repo".into());
    input.repo = Some("repo".into());
    input.branch = Some("main".into());
    input.model = Some("claude-sonnet".into());
    input.context_limit_tokens = Some(200_000);
    input.compact_threshold_tokens = Some(128_000);
    input.title = Some("Session title".into());
    let first = registry.register(input.clone()).await.unwrap();
    assert_eq!(first.harness, "claude_code");
    assert_eq!(first.external_session_id, "external-abc");
    assert_eq!(first.project_id.as_deref(), Some("proj-1"));
    assert_eq!(first.agent_kind, "main");
    assert_eq!(first.status, "active");
    assert_eq!(first.context_limit_tokens, Some(200_000));
    assert_eq!(first.compact_threshold_tokens, Some(128_000));
    assert!(!first.started_at.is_empty());

    // Session is a chats(chat_type='session') row under a synthetic source.
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite");
    };
    let (chat_type, source_id, external_id, title): (String, String, String, String) =
        sqlx::query_as(
            "SELECT chat_type, source_id, external_id, title FROM chats WHERE chat_id = ?",
        )
        .bind(&first.chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(chat_type, "session");
    assert_eq!(source_id, "sessions:claude_code");
    assert_eq!(external_id, "external-abc");
    assert_eq!(title, "Session title");
    let project_role: Option<String> = sqlx::query_scalar(
        "SELECT role FROM project_chats WHERE project_id = 'proj-1' AND chat_id = ?",
    )
    .bind(&first.chat_id)
    .fetch_optional(sqlite)
    .await
    .unwrap();
    assert_eq!(project_role.as_deref(), Some("session"));

    // Repeated registration with the same (harness, external id) updates the
    // same row and does not create duplicate sessions or chats.
    input.model = Some("claude-opus".into());
    input.status = Some("compacted".into());
    input.project_id = Some("proj-2".into());
    let second = registry.register(input.clone()).await.unwrap();
    assert_eq!(second.session_id, first.session_id);
    assert_eq!(second.chat_id, first.chat_id);
    assert_eq!(second.model.as_deref(), Some("claude-opus"));
    assert_eq!(second.status, "compacted");
    assert_eq!(second.project_id.as_deref(), Some("proj-2"));
    assert_eq!(second.started_at, first.started_at);
    let session_count: i64 = pool
        .fetch("SELECT COUNT(*) FROM agent_sessions")
        .await
        .unwrap();
    assert_eq!(session_count, 1);
    let chat_count: i64 = pool
        .fetch("SELECT COUNT(*) FROM chats WHERE chat_type = 'session'")
        .await
        .unwrap();
    assert_eq!(chat_count, 1);
    // Moving the session to another project replaces its session-role link.
    let old_link: i64 = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM project_chats WHERE project_id='proj-1' AND chat_id='{}'",
            first.chat_id
        ))
        .await
        .unwrap();
    assert_eq!(old_link, 0);
    let new_link: i64 = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM project_chats WHERE project_id='proj-2' AND chat_id='{}'",
            first.chat_id
        ))
        .await
        .unwrap();
    assert_eq!(new_link, 1);

    // Same external id under another harness is a different session.
    let other = registry
        .register(RegisterSession::new("codex", "external-abc"))
        .await
        .unwrap();
    assert_ne!(other.session_id, first.session_id);
    assert_ne!(other.chat_id, first.chat_id);

    // Parent/subagent/reviewer/worker kinds and parent linkage.
    let mut child = RegisterSession::new("claude_code", "sub-1");
    child.parent_session_id = Some(first.session_id.clone());
    child.agent_kind = Some("subagent".into());
    let sub = registry.register(child).await.unwrap();
    assert_eq!(
        sub.parent_session_id.as_deref(),
        Some(first.session_id.as_str())
    );
    assert_eq!(sub.agent_kind, "subagent");

    let mut reviewer = RegisterSession::new("claude_code", "rev-1");
    reviewer.agent_kind = Some("reviewer".into());
    assert_eq!(
        registry.register(reviewer).await.unwrap().agent_kind,
        "reviewer"
    );
    let mut worker = RegisterSession::new("claude_code", "wrk-1");
    worker.agent_kind = Some("worker".into());
    assert_eq!(
        registry.register(worker).await.unwrap().agent_kind,
        "worker"
    );

    // Validation: invalid kind, unknown project, unknown parent, invalid FK
    // (direct SQL insert with unknown chat is rejected by FK as well).
    let mut bad_kind = RegisterSession::new("claude_code", "bad-kind");
    bad_kind.agent_kind = Some("boss".into());
    assert!(matches!(
        registry.register(bad_kind).await,
        Err(SessionError::InvalidField(_))
    ));
    let mut missing_project = RegisterSession::new("claude_code", "bad-project");
    missing_project.project_id = Some("does-not-exist".into());
    assert!(matches!(
        registry.register(missing_project).await,
        Err(SessionError::ProjectNotFound(_))
    ));
    let mut missing_parent = RegisterSession::new("claude_code", "bad-parent");
    missing_parent.parent_session_id = Some("missing-parent".into());
    assert!(matches!(
        registry.register(missing_parent).await,
        Err(SessionError::ParentNotFound(_))
    ));
    assert!(
        registry
            .get_session("missing-session")
            .await
            .unwrap()
            .is_none()
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn bindings_store_only_hash_audit_transports_matrix_and_stdin_env_resolution() {
    let dir = temp_dir("bindings");
    let pool = fresh_pool(&dir).await;
    insert_project(&pool, "proj-1", "Project One").await;
    let registry = SessionRegistry::new(&pool);
    let mut input = RegisterSession::new("claude_code", "binding-session");
    input.project_id = Some("proj-1".into());
    let session = registry.register(input).await.unwrap();

    let http_binding = registry
        .create_binding(CreateBinding::new(&session.session_id, "http"))
        .await
        .unwrap();
    let token = &http_binding.token;
    assert_eq!(token.len(), 68);
    let hex_part = token.strip_prefix("csb_").expect("token prefix");
    assert_eq!(hex_part.len(), 64);
    assert!(
        hex_part
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "token must be csb_ + 64 lowercase hex chars: {token}"
    );
    let second_token = generate_binding_token().unwrap();
    assert!(second_token.starts_with("csb_"));
    assert_ne!(&second_token, token);
    let expected_hash = hex::encode(Sha256::digest(token.as_bytes()));
    assert_eq!(expected_hash.len(), 64);
    assert_eq!(hash_binding_token(token), expected_hash);
    assert_eq!(hash_binding_token("same").len(), 64);
    assert_ne!(hash_binding_token("a"), hash_binding_token("b"));
    let debug = format!("{http_binding:?}");
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains(token));
    let binding = registry
        .get_binding(&http_binding.binding.binding_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(binding.session_id, session.session_id);
    assert_eq!(binding.transport, "http");
    assert!(binding.last_seen_at.is_none());
    assert!(binding.revoked_at.is_none());
    assert!(binding.mcp_session_id.is_some());
    assert_ne!(binding.mcp_session_id.as_deref(), Some(""));

    // Only the SHA-256 hash is stored; plaintext token never appears in DB.
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite");
    };
    let stored_hash: String =
        sqlx::query_scalar("SELECT token_hash FROM session_bindings WHERE binding_id = ?")
            .bind(&binding.binding_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(stored_hash, expected_hash);
    assert_ne!(stored_hash, http_binding.token);
    assert!(!stored_hash.contains(&http_binding.token));
    assert!(
        !http_binding
            .binding
            .binding_id
            .contains(&http_binding.token)
    );
    // Unique index on token_hash rejects a duplicate hash.
    let duplicate = sqlx::query(
        "INSERT INTO session_bindings (binding_id, session_id, token_hash, transport, created_at) \
         VALUES (?, ?, ?, 'http', 'now')",
    )
    .bind(new_ulid())
    .bind(&session.session_id)
    .bind(&stored_hash)
    .execute(sqlite)
    .await;
    assert!(duplicate.is_err());

    // Other transports and Matrix room/thread mapping.
    let stdio_binding = registry
        .create_binding(CreateBinding::new(&session.session_id, "stdio"))
        .await
        .unwrap();
    let matrix_binding = registry
        .create_binding(CreateBinding::matrix_room(
            &session.session_id,
            "!room:example.org",
            Some("$root".into()),
        ))
        .await
        .unwrap();
    let matrix_room_binding = registry
        .create_binding(CreateBinding::matrix_room(
            &session.session_id,
            "!room2:example.org",
            None,
        ))
        .await
        .unwrap();
    assert_eq!(matrix_binding.binding.transport, "matrix");
    assert_eq!(
        matrix_binding.binding.room_id.as_deref(),
        Some("!room:example.org")
    );
    assert_eq!(
        matrix_binding.binding.thread_root_event_id.as_deref(),
        Some("$root")
    );
    // Another active matrix binding for the same room/thread is rejected
    // instead of silently shadowing the existing session mapping.
    assert!(matches!(
        registry
            .create_binding(CreateBinding::matrix_room(
                &session.session_id,
                "!room:example.org",
                Some("$root".into()),
            ))
            .await,
        Err(SessionError::BindingConflict)
    ));
    assert!(matches!(
        registry
            .create_binding(CreateBinding::matrix_room(
                &session.session_id,
                "!room2:example.org",
                None,
            ))
            .await,
        Err(SessionError::BindingConflict)
    ));
    assert_ne!(
        http_binding.binding.mcp_session_id,
        stdio_binding.binding.mcp_session_id
    );
    assert!(
        registry
            .create_binding(CreateBinding::new(&session.session_id, "carrier-pigeon"))
            .await
            .is_err()
    );
    assert!(
        registry
            .create_binding(CreateBinding::new(&session.session_id, "matrix"))
            .await
            .is_err()
    );
    assert!(
        registry
            .create_binding(CreateBinding::new("missing-session", "http"))
            .await
            .is_err()
    );
    assert_eq!(
        registry
            .list_bindings_for_session(&session.session_id)
            .await
            .unwrap()
            .len(),
        4
    );

    // Authenticate token, audit client_name and last_seen_at.
    let scope = registry
        .authenticate_token(&http_binding.token)
        .await
        .unwrap();
    assert_eq!(scope.session_id, session.session_id);
    assert_eq!(scope.chat_id, session.chat_id);
    assert_eq!(scope.project_id.as_deref(), Some("proj-1"));
    assert_eq!(scope.harness, "claude_code");
    assert_eq!(scope.agent_kind, "main");
    assert_eq!(scope.status, "active");
    assert_eq!(scope.binding_id, binding.binding_id);
    assert_eq!(scope.transport, "http");
    let touched = registry
        .get_binding(&binding.binding_id)
        .await
        .unwrap()
        .unwrap();
    assert!(touched.last_seen_at.is_some());

    registry
        .record_client_name(&binding.binding_id, Some("claude-code"))
        .await
        .unwrap();
    let audited = registry
        .get_binding(&binding.binding_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(audited.client_name.as_deref(), Some("claude-code"));

    let http_scope = registry
        .authenticate_http_token(&http_binding.token, Some("mcp-transport-1"))
        .await
        .unwrap();
    assert_eq!(http_scope.session_id, session.session_id);
    assert_eq!(
        registry
            .get_binding(&binding.binding_id)
            .await
            .unwrap()
            .unwrap()
            .mcp_session_id
            .as_deref(),
        Some("mcp-transport-1")
    );

    // Transport-scoped auth: matrix tokens never authenticate as bearer/stdio,
    // and HTTP/stdio tokens are not interchangeable across channels.
    assert!(matches!(
        registry.authenticate_token(&matrix_binding.token).await,
        Err(SessionError::TransportMismatch)
    ));
    assert!(matches!(
        registry
            .authenticate_http_token(&matrix_binding.token, None)
            .await,
        Err(SessionError::TransportMismatch)
    ));
    assert!(matches!(
        registry
            .authenticate_http_token(&stdio_binding.token, None)
            .await,
        Err(SessionError::TransportMismatch)
    ));
    assert!(matches!(
        StdioSessionEnv::new(
            Some(session.session_id.clone()),
            Some(http_binding.token.clone())
        )
        .resolve(&pool)
        .await,
        Err(SessionError::TransportMismatch)
    ));

    // Variant C env: stdio ID + token, ID mismatch, missing token, blank env.
    let env = StdioSessionEnv::from_lookup(|name| match name {
        SESSION_ID_ENV => Some(session.session_id.clone()),
        SESSION_TOKEN_ENV => Some(stdio_binding.token.clone()),
        _ => None,
    });
    assert!(!env.is_empty());
    let env_scope = env.resolve(&pool).await.unwrap().unwrap();
    assert_eq!(env_scope.session_id, session.session_id);
    assert_eq!(env_scope.transport, "stdio");
    let mismatch = StdioSessionEnv::new(
        Some("other-session".into()),
        Some(stdio_binding.token.clone()),
    );
    assert!(matches!(
        mismatch.resolve(&pool).await,
        Err(SessionError::SessionMismatch)
    ));
    let no_token = StdioSessionEnv::new(Some(session.session_id.clone()), None);
    assert!(matches!(
        no_token.resolve(&pool).await,
        Err(SessionError::MissingSessionToken)
    ));
    assert!(
        StdioSessionEnv::default()
            .resolve(&pool)
            .await
            .unwrap()
            .is_none()
    );
    let alias_env = StdioSessionEnv::from_lookup(|name| match name {
        SESSION_BINDING_TOKEN_ENV => Some(stdio_binding.token.clone()),
        _ => None,
    });
    assert_eq!(
        alias_env.resolve(&pool).await.unwrap().unwrap().session_id,
        session.session_id
    );

    // Variant A: Matrix room (+ thread root) resolution.
    let matrix_scope = registry
        .resolve_matrix("!room:example.org", Some("$root"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(matrix_scope.session_id, session.session_id);
    assert_eq!(matrix_scope.binding_id, matrix_binding.binding.binding_id);
    assert_eq!(matrix_scope.transport, "matrix");
    assert!(
        registry
            .resolve_matrix("!room:example.org", None)
            .await
            .unwrap()
            .is_none()
    );
    let room_scope = registry
        .resolve_matrix("!room2:example.org", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        room_scope.binding_id,
        matrix_room_binding.binding.binding_id
    );
    assert!(
        registry
            .resolve_matrix("!unknown:example.org", None)
            .await
            .unwrap()
            .is_none()
    );

    // Revoke closes token auth; revoking a channel's own binding is required.
    assert!(registry.revoke_binding(&binding.binding_id).await.unwrap());
    assert!(!registry.revoke_binding(&binding.binding_id).await.unwrap());
    assert!(matches!(
        registry.authenticate_token(&http_binding.token).await,
        Err(SessionError::BindingRevoked)
    ));
    assert_eq!(
        env.resolve(&pool).await.unwrap().unwrap().session_id,
        session.session_id
    );
    assert!(
        registry
            .get_binding(&binding.binding_id)
            .await
            .unwrap()
            .unwrap()
            .revoked_at
            .is_some()
    );
    assert!(matches!(
        registry.authenticate_token("not-a-token").await,
        Err(SessionError::InvalidToken)
    ));
    assert!(registry.revoke_token(&stdio_binding.token).await.unwrap());
    assert!(!registry.revoke_token(&stdio_binding.token).await.unwrap());
    assert!(matches!(
        env.resolve(&pool).await,
        Err(SessionError::BindingRevoked)
    ));
    assert!(
        registry
            .revoke_binding(&matrix_binding.binding.binding_id)
            .await
            .unwrap()
    );
    assert!(
        registry
            .resolve_matrix("!room:example.org", Some("$root"))
            .await
            .unwrap()
            .is_none()
    );
    // After revoking the old active matrix binding the room/thread can be
    // explicitly rebound to a deterministic new session.
    let mut input2 = RegisterSession::new("claude_code", "binding-session-2");
    input2.project_id = Some("proj-1".into());
    let session2 = registry.register(input2).await.unwrap();
    let rebound = registry
        .create_binding(CreateBinding::matrix_room(
            &session2.session_id,
            "!room:example.org",
            Some("$root".into()),
        ))
        .await
        .unwrap();
    let rebound_scope = registry
        .resolve_matrix("!room:example.org", Some("$root"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rebound_scope.session_id, session2.session_id);
    assert_eq!(rebound_scope.binding_id, rebound.binding.binding_id);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

struct AssignmentObserver {
    calls: Arc<AtomicUsize>,
    payloads: Arc<Mutex<Vec<Value>>>,
}

#[async_trait]
impl InternalHandler for AssignmentObserver {
    async fn pre_commit(&self, _tx: &mut HookTx<'_>, event: &HookEvent) -> Result<(), HookError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.payloads.lock().unwrap().push(event.payload.clone());
        Ok(())
    }
}

struct RejectingHandler;

#[async_trait]
impl InternalHandler for RejectingHandler {
    async fn pre_commit(&self, _tx: &mut HookTx<'_>, _event: &HookEvent) -> Result<(), HookError> {
        Err(HookError::new("reject project assignment"))
    }
}

#[tokio::test]
async fn register_validates_fields_trims_values_and_updates_chat_title() {
    let dir = temp_dir("validate");
    let pool = fresh_pool(&dir).await;
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite");
    };
    insert_project(&pool, "p1", "Project One").await;
    let registry = SessionRegistry::new(&pool);

    let mut input = RegisterSession::new(" claude_code ", " ext-trim ");
    input.project_id = Some(" p1 ".into());
    input.cwd = Some("  /work/repo  ".into());
    input.repo = Some("  repo  ".into());
    input.branch = Some("  main  ".into());
    input.model = Some("  model-x  ".into());
    input.title = Some("  First title  ".into());
    input.context_limit_tokens = Some(1000);
    input.compact_threshold_tokens = Some(800);
    let session = registry.register(input).await.unwrap();
    assert_eq!(session.harness, "claude_code");
    assert_eq!(session.external_session_id, "ext-trim");
    assert_eq!(session.project_id.as_deref(), Some("p1"));
    assert_eq!(session.cwd.as_deref(), Some("/work/repo"));
    assert_eq!(session.repo.as_deref(), Some("repo"));
    assert_eq!(session.branch.as_deref(), Some("main"));
    assert_eq!(session.model.as_deref(), Some("model-x"));
    let (external_id, title): (String, String) =
        sqlx::query_as("SELECT external_id, title FROM chats WHERE chat_id = ?")
            .bind(&session.chat_id)
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(external_id, "ext-trim");
    assert_eq!(title, "First title");

    let mut retitle = RegisterSession::new("claude_code", "ext-trim");
    retitle.title = Some("  Second title  ".into());
    let updated = registry.register(retitle).await.unwrap();
    assert_eq!(updated.session_id, session.session_id);
    let title: String = sqlx::query_scalar("SELECT title FROM chats WHERE chat_id = ?")
        .bind(&session.chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(title, "Second title");

    // Registering again without a title preserves the stored title.
    registry
        .register(RegisterSession::new("claude_code", "ext-trim"))
        .await
        .unwrap();
    let title: String = sqlx::query_scalar("SELECT title FROM chats WHERE chat_id = ?")
        .bind(&session.chat_id)
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(title, "Second title");

    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_sessions")
        .fetch_one(sqlite)
        .await
        .unwrap();
    let long_branch = "x".repeat(256);
    let mut bad = RegisterSession::new("claude_code", "bad-branch");
    bad.branch = Some(long_branch);
    assert!(matches!(
        registry.register(bad).await,
        Err(SessionError::InvalidField(_))
    ));
    let long_model = "m".repeat(256);
    let mut bad = RegisterSession::new("claude_code", "bad-model");
    bad.model = Some(long_model);
    assert!(matches!(
        registry.register(bad).await,
        Err(SessionError::InvalidField(_))
    ));
    let mut bad = RegisterSession::new("claude_code", "bad-negative");
    bad.context_limit_tokens = Some(-1);
    assert!(matches!(
        registry.register(bad).await,
        Err(SessionError::InvalidField(_))
    ));
    let mut bad = RegisterSession::new("claude_code", "bad-threshold-negative");
    bad.compact_threshold_tokens = Some(-5);
    assert!(matches!(
        registry.register(bad).await,
        Err(SessionError::InvalidField(_))
    ));
    let mut bad = RegisterSession::new("claude_code", "bad-threshold-above");
    bad.context_limit_tokens = Some(100);
    bad.compact_threshold_tokens = Some(101);
    assert!(matches!(
        registry.register(bad).await,
        Err(SessionError::InvalidField(_))
    ));
    let mut bad = RegisterSession::new("claude_code", "bad-timestamp");
    bad.started_at = Some("t".repeat(65));
    assert!(matches!(
        registry.register(bad).await,
        Err(SessionError::InvalidField(_))
    ));
    let mut bad = RegisterSession::new(" claude code ", "bad-harness");
    bad.agent_kind = Some("main".into());
    assert!(matches!(
        registry.register(bad).await,
        Err(SessionError::InvalidField(_))
    ));
    let mut bad = RegisterSession::new("claude_code", "  ");
    bad.agent_kind = Some("main".into());
    assert!(matches!(
        registry.register(bad).await,
        Err(SessionError::InvalidField(_))
    ));
    let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_sessions")
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(after, before, "rejected inputs must not create sessions");

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn concurrent_registration_converges_to_one_session_and_chat() {
    let dir = temp_dir("concurrent");
    let pool = fresh_pool(&dir).await;
    let registry = SessionRegistry::new(&pool);
    let input_a = RegisterSession::new("claude_code", "concurrent-session");
    let input_b = RegisterSession::new("claude_code", "concurrent-session");
    let (left, right) = tokio::join!(registry.register(input_a), registry.register(input_b));
    let left = left.expect("left registration");
    let right = right.expect("right registration");
    assert_eq!(left.session_id, right.session_id);
    assert_eq!(left.chat_id, right.chat_id);
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite");
    };
    let sessions: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_sessions WHERE harness = 'claude_code' AND external_session_id = 'concurrent-session'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    let chats: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM chats WHERE source_id = 'sessions:claude_code' AND external_id = 'concurrent-session'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(sessions, 1);
    assert_eq!(chats, 1);
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn project_binding_uses_hook_contract_preserves_foreign_roles_and_rolls_back() {
    let dir = temp_dir("project-hook");
    let pool = fresh_pool(&dir).await;
    let DbPool::Sqlite(sqlite) = &pool else {
        panic!("expected sqlite");
    };
    insert_project(&pool, "p1", "Project One").await;
    insert_project(&pool, "p2", "Project Two").await;
    let calls = Arc::new(AtomicUsize::new(0));
    let payloads = Arc::new(Mutex::new(Vec::new()));
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    hooks.register_internal(
        HookRegistration::new("observer", "project.assigned", HookPhase::PreCommit),
        AssignmentObserver {
            calls: calls.clone(),
            payloads: payloads.clone(),
        },
    );
    let registry = SessionRegistry::with_hooks(&pool, &hooks);

    let mut input = RegisterSession::new("claude_code", "project-session");
    input.project_id = Some("p1".into());
    let session = registry.register(input).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        payloads.lock().unwrap().last().unwrap(),
        &serde_json::json!({"project_id": "p1", "chat_id": session.chat_id})
    );
    let role: Option<String> = sqlx::query_scalar(
        "SELECT role FROM project_chats WHERE project_id = 'p1' AND chat_id = ?",
    )
    .bind(&session.chat_id)
    .fetch_optional(sqlite)
    .await
    .unwrap();
    assert_eq!(role.as_deref(), Some("session"));

    // Turn the link into a foreign role; re-registering the same project must
    // not overwrite it or emit a duplicate assignment event.
    sqlx::query(
        "UPDATE project_chats SET role = 'primary' WHERE project_id = 'p1' AND chat_id = ?",
    )
    .bind(&session.chat_id)
    .execute(sqlite)
    .await
    .unwrap();
    let mut same = RegisterSession::new("claude_code", "project-session");
    same.project_id = Some("p1".into());
    registry.register(same).await.unwrap();
    let role: Option<String> = sqlx::query_scalar(
        "SELECT role FROM project_chats WHERE project_id = 'p1' AND chat_id = ?",
    )
    .bind(&session.chat_id)
    .fetch_optional(sqlite)
    .await
    .unwrap();
    assert_eq!(role.as_deref(), Some("primary"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Switching project keeps the foreign role on p1, adds p2/session and
    // records a project.assigned event for p2.
    let mut moved = RegisterSession::new("claude_code", "project-session");
    moved.project_id = Some("p2".into());
    let moved_session = registry.register(moved).await.unwrap();
    assert_eq!(moved_session.project_id.as_deref(), Some("p2"));
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT project_id, role FROM project_chats WHERE chat_id = ? ORDER BY project_id",
    )
    .bind(&session.chat_id)
    .fetch_all(sqlite)
    .await
    .unwrap();
    assert_eq!(
        rows,
        vec![
            ("p1".to_string(), Some("primary".to_string())),
            ("p2".to_string(), Some("session".to_string())),
        ]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        payloads.lock().unwrap().last().unwrap(),
        &serde_json::json!({"project_id": "p2", "chat_id": session.chat_id})
    );

    // Moving back removes only the p2 session-role link and preserves p1's
    // foreign role unchanged.
    let mut back = RegisterSession::new("claude_code", "project-session");
    back.project_id = Some("p1".into());
    registry.register(back).await.unwrap();
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT project_id, role FROM project_chats WHERE chat_id = ? ORDER BY project_id",
    )
    .bind(&session.chat_id)
    .fetch_all(sqlite)
    .await
    .unwrap();
    assert_eq!(rows, vec![("p1".to_string(), Some("primary".to_string()))]);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        payloads.lock().unwrap().last().unwrap(),
        &serde_json::json!({"project_id": "p2", "chat_id": session.chat_id})
    );

    // A rejecting hook rolls back source/chat/session/project_chats together.
    let reject_hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    reject_hooks.register_internal(
        HookRegistration::new("rejector", "project.assigned", HookPhase::PreCommit),
        RejectingHandler,
    );
    let rejecting = SessionRegistry::with_hooks(&pool, &reject_hooks);
    let mut rejected_input = RegisterSession::new("rejected_harness", "rejected-session");
    rejected_input.project_id = Some("p1".into());
    assert!(matches!(
        rejecting.register(rejected_input).await,
        Err(SessionError::Hook(_))
    ));
    let sessions: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM agent_sessions WHERE harness = 'rejected_harness' AND external_session_id = 'rejected-session'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    let chats: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM chats WHERE external_id = 'rejected-session'")
            .fetch_one(sqlite)
            .await
            .unwrap();
    let links: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM project_chats WHERE chat_id NOT IN (SELECT chat_id FROM chats)",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    let sources: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sources WHERE source_id = 'sessions:rejected_harness'",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(sessions, 0);
    assert_eq!(chats, 0);
    assert_eq!(links, 0);
    assert_eq!(sources, 0);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "mcp")]
mod http_scope {
    use std::sync::Arc;

    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use se_memory_core::mcp::http::router;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    use super::*;

    async fn read_jsonrpc_response(
        response: axum::response::Response,
    ) -> (StatusCode, Value, String) {
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read response body");
        let text = String::from_utf8_lossy(&bytes).into_owned();
        let value = serde_json::from_str(&text).unwrap_or_else(|_| {
            text.lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(str::trim)
                .find(|line| !line.is_empty() && line.starts_with('{'))
                .and_then(|line| serde_json::from_str(line).ok())
                .unwrap_or_else(|| json!({}))
        });
        (status, value, text)
    }

    fn mcp_request(
        path: &str,
        bearer: Option<&str>,
        body: &Value,
        session_id: Option<&str>,
    ) -> Request<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri(format!("http://127.0.0.1{path}"))
            .header("host", "127.0.0.1")
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream");
        if let Some(token) = bearer {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        if let Some(session_id) = session_id {
            builder = builder.header("mcp-session-id", session_id);
        }
        builder
            .body(Body::from(body.to_string()))
            .expect("build request")
    }

    async fn initialize(
        app: &axum::Router,
        path: &str,
        bearer: Option<&str>,
        client_name: &str,
    ) -> (Option<String>, Value) {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": client_name, "version": "0.1.0"}
            }
        });
        let response = app
            .clone()
            .oneshot(mcp_request(path, bearer, &body, None))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let session_id = response
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .map(ToString::to_string);
        let (_, value, text) = read_jsonrpc_response(response).await;
        assert_eq!(
            value["result"]["serverInfo"]["name"], "se-memory",
            "initialize response text={text} value={value}"
        );
        (session_id, value)
    }

    async fn whoami(
        app: &axum::Router,
        path: &str,
        bearer: Option<&str>,
        session_id: Option<&str>,
        arguments: Value,
    ) -> Value {
        let call = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "session_whoami", "arguments": arguments}
        });
        let response = app
            .clone()
            .oneshot(mcp_request(path, bearer, &call, session_id))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let (_, body, _) = read_jsonrpc_response(response).await;
        assert!(
            body.get("error").is_none(),
            "unexpected JSON-RPC error: {body}"
        );
        assert_eq!(body["result"]["isError"], false, "tool error: {body}");
        let text = body["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text).expect("whoami JSON")
    }

    #[tokio::test]
    async fn two_http_tokens_have_distinct_scopes_foreign_hint_is_ignored_and_revoke_is_immediate()
    {
        let dir = temp_dir("http-scope");
        let pool = fresh_pool(&dir).await;
        insert_project(&pool, "shared-project", "Shared").await;
        let registry = SessionRegistry::new(&pool);

        let mut input_a = RegisterSession::new("claude_code", "session-a");
        input_a.project_id = Some("shared-project".into());
        let session_a = registry.register(input_a).await.unwrap();
        let mut input_b = RegisterSession::new("claude_code", "session-b");
        input_b.project_id = Some("shared-project".into());
        let session_b = registry.register(input_b).await.unwrap();
        let binding_a = registry
            .create_binding(CreateBinding::new(&session_a.session_id, "http"))
            .await
            .unwrap();
        let binding_b = registry
            .create_binding(CreateBinding::new(&session_b.session_id, "http"))
            .await
            .unwrap();

        let app = router(Arc::new(pool.clone()), "global-bearer-secret");

        // Per-session URL endpoint (variant B) resolves scope from token alone.
        let path_a = format!("/mcp/s/{}", binding_a.token);
        let path_b = format!("/mcp/s/{}", binding_b.token);
        let (sid_a, _) = initialize(&app, &path_a, None, "claude-code-a").await;
        // Initialized notification carries the transport session id.
        let initialized = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        let ack = app
            .clone()
            .oneshot(mcp_request(&path_a, None, &initialized, sid_a.as_deref()))
            .await
            .unwrap();
        assert!(ack.status().is_success());

        // clientInfo is audit telemetry, token hash lookup still authenticates.
        let audited_a = registry
            .get_binding(&binding_a.binding.binding_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audited_a.client_name.as_deref(), Some("claude-code-a"));
        assert!(audited_a.last_seen_at.is_some());
        assert_eq!(audited_a.mcp_session_id.as_deref(), sid_a.as_deref());

        let who_a = whoami(
            &app,
            &path_a,
            None,
            sid_a.as_deref(),
            // Malicious foreign session_id hint must not change the scope.
            json!({"session_id": session_b.session_id}),
        )
        .await;
        assert_eq!(who_a["bound"], true);
        assert_eq!(who_a["scope"]["session_id"], session_a.session_id);
        assert_eq!(who_a["scope"]["project_id"], "shared-project");
        assert_eq!(who_a["binding"]["transport"], "http");

        let (sid_b, _) = initialize(&app, &path_b, None, "claude-code-b").await;
        let who_b = whoami(
            &app,
            &path_b,
            None,
            sid_b.as_deref(),
            json!({"session_id": session_a.session_id}),
        )
        .await;
        assert_eq!(who_b["bound"], true);
        assert_eq!(who_b["scope"]["session_id"], session_b.session_id);
        assert_eq!(who_b["scope"]["project_id"], "shared-project");
        assert_ne!(who_a["scope"]["session_id"], who_b["scope"]["session_id"]);

        // Binding token as bearer on /mcp also binds the scope; global bearer
        // on /mcp keeps working but grants no session scope.
        let token_b = binding_b.token.clone();
        let (sid_b_bearer, _) = initialize(&app, "/mcp", Some(&token_b), "client-b-bearer").await;
        let who_b_bearer = whoami(
            &app,
            "/mcp",
            Some(&token_b),
            sid_b_bearer.as_deref(),
            json!({}),
        )
        .await;
        assert_eq!(who_b_bearer["scope"]["session_id"], session_b.session_id);

        let (sid_global, _) =
            initialize(&app, "/mcp", Some("global-bearer-secret"), "global-client").await;
        let who_global = whoami(
            &app,
            "/mcp",
            Some("global-bearer-secret"),
            sid_global.as_deref(),
            json!({}),
        )
        .await;
        assert_eq!(who_global["bound"], false);
        assert!(who_global["scope"].is_null());

        // Bearer-only per-session route /mcp/s.
        let (sid_b_s, _) = initialize(&app, "/mcp/s", Some(&token_b), "client-b-s").await;
        let who_b_s = whoami(
            &app,
            "/mcp/s",
            Some(&token_b),
            sid_b_s.as_deref(),
            json!({}),
        )
        .await;
        assert_eq!(who_b_s["scope"]["session_id"], session_b.session_id);

        // Unknown/invalid per-session token is rejected with 401 and the
        // response body never echoes the token.
        let bad_token = "csb_deadbeef";
        let bad = app
            .clone()
            .oneshot(mcp_request(
                &format!("/mcp/s/{bad_token}"),
                None,
                &json!({"jsonrpc":"2.0","id":9,"method":"tools/list","params":{}}),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);
        let (_, _, body_text) = read_jsonrpc_response(bad).await;
        assert!(!body_text.contains(bad_token));

        // Revoke A: the next request with the already-initialized transport
        // session is rejected immediately (middleware checks revoked_at).
        assert!(
            registry
                .revoke_binding(&binding_a.binding.binding_id)
                .await
                .unwrap()
        );
        let revoked_call = app
            .clone()
            .oneshot(mcp_request(
                &path_a,
                None,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {"name": "session_whoami", "arguments": {}}
                }),
                sid_a.as_deref(),
            ))
            .await
            .unwrap();
        assert_eq!(revoked_call.status(), StatusCode::UNAUTHORIZED);
        let (_, _, body_text) = read_jsonrpc_response(revoked_call).await;
        assert!(!body_text.contains(&binding_a.token));
        let revoked_bearer = app
            .clone()
            .oneshot(mcp_request(
                "/mcp",
                Some(&binding_a.token),
                &json!({"jsonrpc":"2.0","id":11,"method":"tools/list","params":{}}),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(revoked_bearer.status(), StatusCode::UNAUTHORIZED);

        // Session B is unaffected.
        let who_b_after = whoami(&app, &path_b, None, sid_b.as_deref(), json!({})).await;
        assert_eq!(who_b_after["scope"]["session_id"], session_b.session_id);

        pool.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

async fn external_session_smoke(driver: DbDriver, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip session registry integration for {driver:?}: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip session registry integration for {driver:?}: {env_name} is empty");
        return;
    }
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
    let pool = db::connect_with_env(&config, &|name| {
        (name == env_name).then(|| url_for_lookup.clone())
    })
    .await
    .unwrap_or_else(|error| panic!("{driver:?} connection failed: {error}"));
    db::migrate(&pool, &migration_dir())
        .await
        .unwrap_or_else(|error| panic!("{driver:?} migration failed: {error}"));

    let registry = SessionRegistry::new(&pool);
    let harness = format!("test_{}", new_ulid().to_lowercase());
    let external = format!("ext-{}", new_ulid());
    let first = registry
        .register(RegisterSession::new(&harness, &external))
        .await
        .unwrap();
    let second = registry
        .register(RegisterSession::new(&harness, &external))
        .await
        .unwrap();
    assert_eq!(first.session_id, second.session_id);
    assert_eq!(first.chat_id, second.chat_id);
    let count: i64 = match &pool {
        DbPool::Postgres(pg) => sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_sessions WHERE harness = $1 AND external_session_id = $2",
        )
        .bind(&harness)
        .bind(&external)
        .fetch_one(pg)
        .await
        .unwrap(),
        DbPool::MySql(mysql) => sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_sessions WHERE harness = ? AND external_session_id = ?",
        )
        .bind(&harness)
        .bind(&external)
        .fetch_one(mysql)
        .await
        .unwrap(),
        DbPool::Sqlite(_) => unreachable!(),
    };
    assert_eq!(count, 1);

    let binding = registry
        .create_binding(CreateBinding::new(&first.session_id, "http"))
        .await
        .unwrap();
    let scope = registry.authenticate_token(&binding.token).await.unwrap();
    assert_eq!(scope.session_id, first.session_id);
    assert!(
        registry
            .revoke_binding(&binding.binding.binding_id)
            .await
            .unwrap()
    );
    assert!(matches!(
        registry.authenticate_token(&binding.token).await,
        Err(SessionError::BindingRevoked)
    ));

    // Cleanup the uniquely named test rows (best effort, FK order).
    let _ = registry.list_bindings_for_session(&first.session_id).await;
    match &pool {
        DbPool::Postgres(pg) => {
            sqlx::query("DELETE FROM session_bindings WHERE session_id = $1")
                .bind(&first.session_id)
                .execute(pg)
                .await
                .ok();
            sqlx::query("DELETE FROM agent_sessions WHERE session_id = $1")
                .bind(&first.session_id)
                .execute(pg)
                .await
                .ok();
            sqlx::query("DELETE FROM chats WHERE chat_id = $1")
                .bind(&first.chat_id)
                .execute(pg)
                .await
                .ok();
            sqlx::query("DELETE FROM sources WHERE source_id = $1")
                .bind(format!("sessions:{harness}"))
                .execute(pg)
                .await
                .ok();
        }
        DbPool::MySql(mysql) => {
            sqlx::query("DELETE FROM session_bindings WHERE session_id = ?")
                .bind(&first.session_id)
                .execute(mysql)
                .await
                .ok();
            sqlx::query("DELETE FROM agent_sessions WHERE session_id = ?")
                .bind(&first.session_id)
                .execute(mysql)
                .await
                .ok();
            sqlx::query("DELETE FROM chats WHERE chat_id = ?")
                .bind(&first.chat_id)
                .execute(mysql)
                .await
                .ok();
            sqlx::query("DELETE FROM sources WHERE source_id = ?")
                .bind(format!("sessions:{harness}"))
                .execute(mysql)
                .await
                .ok();
        }
        DbPool::Sqlite(_) => unreachable!(),
    }
    pool.close().await;
}

#[tokio::test]
async fn postgres_session_registry_env_gated() {
    external_session_smoke(DbDriver::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_session_registry_env_gated() {
    external_session_smoke(DbDriver::Mysql, "SEMEMORY_TEST_MYSQL_URL").await;
}
