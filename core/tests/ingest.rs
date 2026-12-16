//! Transactional Matrix ingest coverage. SQLite is always exercised against a
//! fresh temp database; PostgreSQL/MySQL use the same env-gated convention as
//! `schema.rs`.

use async_trait::async_trait;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use se_memory_core::config::{AppConfig, DbUrlConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::ingest::{
    HookDispatcher, HookError, HookOutcome, HookTx, IngestError, Ingestor, NormalizedEvent,
    deterministic_import_event_id,
};
use se_memory_core::repo::{Chat, FileRecord, Participant, Repository, SendTxn, Source};
use se_memory_core::{DbDriver, new_ulid};
use serde_json::{Value, json};

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "se-memory-ingest-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create isolated ingest test directory");
    path
}

fn migrations_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
}

fn sqlite_config(path: &Path) -> AppConfig {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = path.to_string_lossy().into_owned();
    config
}

fn source(source_id: &str) -> Source {
    let now = "2026-12-16T00:00:00Z".to_owned();
    Source {
        source_id: source_id.into(),
        source_type: "matrix".into(),
        external_id: Some(source_id.into()),
        display_name: Some("ingest integration".into()),
        avatar_sha256: None,
        config: None,
        created_at: now.clone(),
        updated_at: now,
    }
}

#[allow(clippy::too_many_arguments)]
fn event(
    source_id: &str,
    provenance: &str,
    event_id: &str,
    room_id: &str,
    sender: &str,
    event_type: &str,
    ts: i64,
    content: Value,
) -> NormalizedEvent {
    normalize(
        source_id,
        provenance,
        json!({
            "event_id": event_id,
            "room_id": room_id,
            "sender": sender,
            "type": event_type,
            "origin_server_ts": ts,
            "content": content,
        }),
        None,
    )
    .unwrap()
}

fn namespace_event_ids(value: &mut Value, source_id: &str) {
    match value {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                if matches!(key.as_str(), "event_id" | "redacts")
                    && let Some(id) = value.as_str()
                    && id.starts_with('$')
                {
                    *value = Value::String(format!("{source_id}{id}"));
                } else {
                    namespace_event_ids(value, source_id);
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                namespace_event_ids(value, source_id);
            }
        }
        _ => {}
    }
}

fn normalize(
    source_id: &str,
    provenance: &str,
    mut value: Value,
    external_id: Option<&str>,
) -> Result<NormalizedEvent, IngestError> {
    namespace_event_ids(&mut value, source_id);
    NormalizedEvent::from_matrix(source_id, provenance, value, external_id)
}

fn event_id(source_id: &str, suffix: &str) -> String {
    format!("{source_id}${suffix}")
}

async fn count_for_chat(pool: &DbPool, table: &str, chat_id: &str) -> i64 {
    let sql = format!(
        "SELECT COUNT(*) FROM {table} WHERE chat_id = {}",
        pool.dialect().placeholder(1)
    );
    match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        DbPool::Postgres(postgres) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .fetch_one(postgres)
            .await
            .unwrap(),
        DbPool::MySql(mysql) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .fetch_one(mysql)
            .await
            .unwrap(),
    }
}

async fn count_attachments_for_chat(pool: &DbPool, chat_id: &str) -> i64 {
    let sql = format!(
        "SELECT COUNT(*) FROM attachments a JOIN events e ON e.event_id = a.event_id WHERE e.chat_id = {}",
        pool.dialect().placeholder(1)
    );
    match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        DbPool::Postgres(postgres) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .fetch_one(postgres)
            .await
            .unwrap(),
        DbPool::MySql(mysql) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .fetch_one(mysql)
            .await
            .unwrap(),
    }
}

async fn count_reactions_for_event(pool: &DbPool, event_id: &str) -> i64 {
    let sql = format!(
        "SELECT COUNT(*) FROM reactions WHERE event_id = {}",
        pool.dialect().placeholder(1)
    );
    match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar(&sql)
            .bind(event_id)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        DbPool::Postgres(postgres) => sqlx::query_scalar(&sql)
            .bind(event_id)
            .fetch_one(postgres)
            .await
            .unwrap(),
        DbPool::MySql(mysql) => sqlx::query_scalar(&sql)
            .bind(event_id)
            .fetch_one(mysql)
            .await
            .unwrap(),
    }
}

async fn count_chat_participant(pool: &DbPool, chat_id: &str, participant_id: &str) -> i64 {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT COUNT(*) FROM chat_participants WHERE chat_id = {} AND participant_id = {}",
        dialect.placeholder(1),
        dialect.placeholder(2)
    );
    match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .bind(participant_id)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        DbPool::Postgres(postgres) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .bind(participant_id)
            .fetch_one(postgres)
            .await
            .unwrap(),
        DbPool::MySql(mysql) => sqlx::query_scalar(&sql)
            .bind(chat_id)
            .bind(participant_id)
            .fetch_one(mysql)
            .await
            .unwrap(),
    }
}

async fn event_sender_id(pool: &DbPool, event_id: &str) -> Option<String> {
    let sql = format!(
        "SELECT sender_id FROM events WHERE event_id = {}",
        pool.dialect().placeholder(1)
    );
    match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar::<_, Option<String>>(&sql)
            .bind(event_id)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        DbPool::Postgres(postgres) => sqlx::query_scalar::<_, Option<String>>(&sql)
            .bind(event_id)
            .fetch_one(postgres)
            .await
            .unwrap(),
        DbPool::MySql(mysql) => sqlx::query_scalar::<_, Option<String>>(&sql)
            .bind(event_id)
            .fetch_one(mysql)
            .await
            .unwrap(),
    }
}

#[derive(Clone, Copy)]
enum HookMode {
    Continue,
    Fail,
    Rollback,
}

struct TestHooks {
    mode: HookMode,
    pre_count: Arc<AtomicUsize>,
    post_count: Arc<AtomicUsize>,
}

impl TestHooks {
    fn new(mode: HookMode) -> Self {
        Self {
            mode,
            pre_count: Arc::new(AtomicUsize::new(0)),
            post_count: Arc::new(AtomicUsize::new(0)),
        }
    }
}

#[async_trait]
impl HookDispatcher for TestHooks {
    async fn pre_commit(
        &self,
        _tx: &mut HookTx<'_>,
        _events: &[NormalizedEvent],
    ) -> Result<HookOutcome, HookError> {
        self.pre_count.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            HookMode::Continue => Ok(HookOutcome::Continue),
            HookMode::Fail => Err(HookError::new("test requested failure")),
            HookMode::Rollback => Ok(HookOutcome::Rollback),
        }
    }

    async fn post_commit(&self, _events: &[NormalizedEvent]) {
        self.post_count.fetch_add(1, Ordering::SeqCst);
    }
}

async fn ingest_scenarios(pool: &DbPool) {
    let source_id = format!("source-{}", new_ulid());
    let room_id = format!("!room-{}:example.org", new_ulid().to_lowercase());
    Repository::new(pool)
        .upsert_source(&source(&source_id))
        .await
        .unwrap();

    let join = event(
        &source_id,
        "live",
        "$join",
        &room_id,
        "@alice:example.org",
        "m.room.member",
        1_765_843_200_000,
        json!({"membership":"join", "displayname":"Алиса"}),
    );
    let first = event(
        &source_id,
        "live",
        "$first",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_201_000,
        json!({"msgtype":"m.text", "body":"Исходное сообщение"}),
    );
    let reply = normalize(
        &source_id,
        "live",
        json!({
            "event_id":"$reply",
            "room_id":room_id,
            "sender":"@ghost:example.org",
            "type":"m.room.message",
            "origin_server_ts":1_765_843_202_000_i64,
            "content":{
                "msgtype":"m.text",
                "body":"Ответ",
                "m.relates_to":{"m.in_reply_to":{"event_id":"$first"}}
            }
        }),
        None,
    )
    .unwrap();
    let batch = vec![join.clone(), first.clone(), reply.clone()];
    let ingestor = Ingestor::new(pool);
    let report = ingestor.ingest(&source_id, "live", &batch).await.unwrap();
    assert_eq!(report.inserted_events, 3);
    assert_eq!(report.projected_messages, 2);
    assert_eq!(count_for_chat(pool, "events", &room_id).await, 3);
    assert_eq!(count_for_chat(pool, "messages", &room_id).await, 2);

    let repository = Repository::new(pool);
    let reply_projection = repository
        .get_message(&event_id(&source_id, "reply"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        reply_projection.reply_to_event_id.as_deref(),
        Some(event_id(&source_id, "first").as_str())
    );
    let member = repository.get_chat(&room_id).await.unwrap().unwrap();
    assert_eq!(member.title, None);
    let ghost: i64 = pool
        .fetch(&format!(
            "SELECT COUNT(*) FROM chat_participants WHERE chat_id = '{room_id}' AND participant_id = '@ghost:example.org'"
        ))
        .await
        .unwrap();
    assert_eq!(ghost, 1);
    let joined: Option<String> = match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar(
            "SELECT joined_at FROM chat_participants WHERE chat_id = ? AND participant_id = ?",
        )
        .bind(&room_id)
        .bind("@alice:example.org")
        .fetch_optional(sqlite)
        .await
        .unwrap(),
        DbPool::Postgres(postgres) => sqlx::query_scalar(
            "SELECT joined_at FROM chat_participants WHERE chat_id = $1 AND participant_id = $2",
        )
        .bind(&room_id)
        .bind("@alice:example.org")
        .fetch_optional(postgres)
        .await
        .unwrap(),
        DbPool::MySql(mysql) => sqlx::query_scalar(
            "SELECT joined_at FROM chat_participants WHERE chat_id = ? AND participant_id = ?",
        )
        .bind(&room_id)
        .bind("@alice:example.org")
        .fetch_optional(mysql)
        .await
        .unwrap(),
    };
    assert!(joined.is_some());

    let repeat = ingestor.ingest(&source_id, "live", &batch).await.unwrap();
    assert_eq!(repeat.inserted_events, 0);
    assert_eq!(repeat.projected_messages, 0);
    assert_eq!(count_for_chat(pool, "events", &room_id).await, 3);
    assert_eq!(count_for_chat(pool, "messages", &room_id).await, 2);
    let duplicate_with_new_content = event(
        &source_id,
        "live",
        "$first",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_201_000,
        json!({"msgtype":"m.text", "body":"retry with conflicting content"}),
    );
    ingestor
        .ingest(&source_id, "live", &[duplicate_with_new_content])
        .await
        .unwrap();
    assert_eq!(
        repository
            .get_message(&event_id(&source_id, "first"))
            .await
            .unwrap()
            .unwrap()
            .text_body
            .as_deref(),
        Some("Исходное сообщение")
    );

    let edit_without_original = event(
        &source_id,
        "live",
        "$orphan-edit",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_203_000,
        json!({
            "msgtype":"m.text",
            "body":"* edited but missing original",
            "m.new_content":{"msgtype":"m.text", "body":"Потерянная правка"},
            "m.relates_to":{"rel_type":"m.replace", "event_id":"$not-present"}
        }),
    );
    ingestor
        .ingest(&source_id, "live", &[edit_without_original])
        .await
        .unwrap();
    assert_eq!(count_for_chat(pool, "events", &room_id).await, 4);
    assert_eq!(count_for_chat(pool, "messages", &room_id).await, 2);

    let edit = event(
        &source_id,
        "live",
        "$edit",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_204_000,
        json!({
            "msgtype":"m.text",
            "body":"* правка",
            "m.new_content":{"msgtype":"m.text", "body":"Исправленный текст"},
            "m.relates_to":{"rel_type":"m.replace", "event_id":"$first"}
        }),
    );
    ingestor
        .ingest(&source_id, "live", std::slice::from_ref(&edit))
        .await
        .unwrap();
    let edited = repository
        .get_message(&event_id(&source_id, "first"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(edited.text_body.as_deref(), Some("Исправленный текст"));
    assert!(edited.is_edited);
    assert_eq!(edited.edit_ts, Some(1_765_843_204_000));
    let repeated_edit = ingestor.ingest(&source_id, "live", &[edit]).await.unwrap();
    assert_eq!(repeated_edit.inserted_events, 0);
    assert_eq!(repeated_edit.projected_messages, 0);
    let edited_after_repeat = repository
        .get_message(&event_id(&source_id, "first"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        edited_after_repeat.text_body.as_deref(),
        Some("Исправленный текст")
    );
    assert_eq!(edited_after_repeat.edit_ts, Some(1_765_843_204_000));

    let redaction = normalize(
        &source_id,
        "live",
        json!({
            "event_id":"$redaction",
            "room_id":room_id,
            "sender":"@alice:example.org",
            "type":"m.room.redaction",
            "origin_server_ts":1_765_843_205_000_i64,
            "redacts":"$reply",
            "content":{}
        }),
        None,
    )
    .unwrap();
    ingestor
        .ingest(&source_id, "live", std::slice::from_ref(&redaction))
        .await
        .unwrap();
    assert!(
        repository
            .get_message(&event_id(&source_id, "reply"))
            .await
            .unwrap()
            .unwrap()
            .is_deleted
    );
    let repeated_redaction = ingestor
        .ingest(&source_id, "live", &[redaction])
        .await
        .unwrap();
    assert_eq!(repeated_redaction.inserted_events, 0);
    assert_eq!(repeated_redaction.projected_messages, 0);
    assert!(
        repository
            .get_message(&event_id(&source_id, "reply"))
            .await
            .unwrap()
            .unwrap()
            .is_deleted
    );
    assert_eq!(count_for_chat(pool, "events", &room_id).await, 6);

    let leave = normalize(
        &source_id,
        "live",
        json!({
            "event_id":"$leave",
            "room_id":room_id,
            "sender":"@moderator:example.org",
            "state_key":"@alice:example.org",
            "type":"m.room.member",
            "origin_server_ts":1_765_843_205_100_i64,
            "content":{"membership":"leave"}
        }),
        None,
    )
    .unwrap();
    let room_name = normalize(
        &source_id,
        "live",
        json!({
            "event_id":"$room-name",
            "room_id":room_id,
            "sender":"@moderator:example.org",
            "state_key":"",
            "type":"m.room.name",
            "origin_server_ts":1_765_843_205_200_i64,
            "content":{"name":"Room title"}
        }),
        None,
    )
    .unwrap();
    let room_topic = normalize(
        &source_id,
        "live",
        json!({
            "event_id":"$room-topic",
            "room_id":room_id,
            "sender":"@moderator:example.org",
            "state_key":"",
            "type":"m.room.topic",
            "origin_server_ts":1_765_843_205_300_i64,
            "content":{"topic":"Room topic"}
        }),
        None,
    )
    .unwrap();
    ingestor
        .ingest(&source_id, "live", &[leave, room_name, room_topic])
        .await
        .unwrap();
    let room = repository.get_chat(&room_id).await.unwrap().unwrap();
    assert_eq!(room.title.as_deref(), Some("Room title"));
    assert_eq!(room.topic.as_deref(), Some("Room topic"));
    let left_at: Option<String> = match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar(
            "SELECT left_at FROM chat_participants WHERE chat_id = ? AND participant_id = ?",
        )
        .bind(&room_id)
        .bind("@alice:example.org")
        .fetch_optional(sqlite)
        .await
        .unwrap(),
        DbPool::Postgres(postgres) => sqlx::query_scalar(
            "SELECT left_at FROM chat_participants WHERE chat_id = $1 AND participant_id = $2",
        )
        .bind(&room_id)
        .bind("@alice:example.org")
        .fetch_optional(postgres)
        .await
        .unwrap(),
        DbPool::MySql(mysql) => sqlx::query_scalar(
            "SELECT left_at FROM chat_participants WHERE chat_id = ? AND participant_id = ?",
        )
        .bind(&room_id)
        .bind("@alice:example.org")
        .fetch_optional(mysql)
        .await
        .unwrap(),
    };
    assert!(left_at.is_some());

    // `project_id` is denormalized only when a chat has exactly one project.
    let project_id = format!("project-{}", new_ulid());
    let timestamp = "2026-12-16T00:00:00Z";
    let project_sql = format!(
        "INSERT INTO projects (project_id, name, created_at, updated_at) VALUES ('{project_id}', 'test', '{timestamp}', '{timestamp}')"
    );
    pool.execute(&project_sql).await.unwrap();
    let assign_sql = format!(
        "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ('{project_id}', '{room_id}', 'primary', '{timestamp}')"
    );
    pool.execute(&assign_sql).await.unwrap();

    let file_sha = format!("{:0<64}", new_ulid().to_lowercase());
    Repository::new(pool)
        .insert_file(&FileRecord {
            sha256: file_sha.clone(),
            disk_path: "cas/test-file".into(),
            thumb_path: None,
            mime_type: "image/png".into(),
            size_bytes: 12,
            width: Some(1),
            height: Some(1),
            duration_ms: None,
            created_at: timestamp.into(),
        })
        .await
        .unwrap();
    let mxc = format!("mxc://example.org/{}", new_ulid());
    match pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query("INSERT INTO core_media_map (mxc, sha256) VALUES (?, ?)")
                .bind(&mxc)
                .bind(&file_sha)
                .execute(sqlite)
                .await
                .unwrap();
        }
        DbPool::Postgres(postgres) => {
            sqlx::query("INSERT INTO core_media_map (mxc, sha256) VALUES ($1, $2)")
                .bind(&mxc)
                .bind(&file_sha)
                .execute(postgres)
                .await
                .unwrap();
        }
        DbPool::MySql(mysql) => {
            sqlx::query("INSERT INTO core_media_map (mxc, sha256) VALUES (?, ?)")
                .bind(&mxc)
                .bind(&file_sha)
                .execute(mysql)
                .await
                .unwrap();
        }
    }
    let image = event(
        &source_id,
        "live",
        "$image",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_206_000,
        json!({"msgtype":"m.image", "body":"diagram.png", "url":mxc}),
    );
    ingestor.ingest(&source_id, "live", &[image]).await.unwrap();
    assert_eq!(count_attachments_for_chat(pool, &room_id).await, 1);
    let image_projection = repository
        .get_message(&event_id(&source_id, "image"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(image_projection.msg_type, "image");
    assert_eq!(
        image_projection.project_id.as_deref(),
        Some(project_id.as_str())
    );
    assert!(
        image_projection
            .metadata
            .as_deref()
            .unwrap()
            .contains("mxc://example.org")
    );

    let external_mxc = format!("mxc://federated.example/{}", new_ulid());
    let external_image = event(
        &source_id,
        "live",
        "$external-image",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_206_100,
        json!({"msgtype":"m.image", "body":"remote.png", "url":external_mxc}),
    );
    ingestor
        .ingest(&source_id, "live", &[external_image])
        .await
        .unwrap();
    assert_eq!(count_attachments_for_chat(pool, &room_id).await, 1);
    assert!(
        repository
            .get_message(&event_id(&source_id, "external-image"))
            .await
            .unwrap()
            .unwrap()
            .metadata
            .unwrap()
            .contains("mxc://federated.example")
    );

    let thread = event(
        &source_id,
        "live",
        "$thread",
        &room_id,
        "@ghost:example.org",
        "m.room.message",
        1_765_843_206_200,
        json!({
            "msgtype":"m.text",
            "body":"thread reply",
            "m.relates_to":{
                "rel_type":"m.thread",
                "event_id":"$first",
                "m.in_reply_to":{"event_id":"$reply"}
            }
        }),
    );
    ingestor
        .ingest(&source_id, "live", &[thread])
        .await
        .unwrap();
    let thread_projection = repository
        .get_message(&event_id(&source_id, "thread"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        thread_projection.thread_root_id.as_deref(),
        Some(event_id(&source_id, "first").as_str())
    );
    assert_eq!(
        thread_projection.reply_to_event_id.as_deref(),
        Some(event_id(&source_id, "reply").as_str())
    );

    let reaction = event(
        &source_id,
        "live",
        "$reaction",
        &room_id,
        "@ghost:example.org",
        "m.reaction",
        1_765_843_206_300,
        json!({"m.relates_to":{"rel_type":"m.annotation", "event_id":"$first", "key":"👍"}}),
    );
    ingestor
        .ingest(&source_id, "live", &[reaction])
        .await
        .unwrap();
    assert_eq!(
        count_reactions_for_event(pool, &event_id(&source_id, "first")).await,
        1
    );

    let second_project = format!("project-{}", new_ulid());
    pool.execute(&format!(
        "INSERT INTO projects (project_id, name, created_at, updated_at) VALUES ('{second_project}', 'second', '{timestamp}', '{timestamp}')"
    ))
    .await
    .unwrap();
    pool.execute(&format!(
        "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ('{second_project}', '{room_id}', 'secondary', '{timestamp}')"
    ))
    .await
    .unwrap();
    let multi_project_message = event(
        &source_id,
        "live",
        "$multi-project",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_206_400,
        json!({"msgtype":"m.text", "body":"multi-project"}),
    );
    ingestor
        .ingest(&source_id, "live", &[multi_project_message])
        .await
        .unwrap();
    assert_eq!(
        repository
            .get_message(&event_id(&source_id, "multi-project"))
            .await
            .unwrap()
            .unwrap()
            .project_id,
        None
    );

    let import = normalize(
        &source_id,
        "import",
        json!({
            "room_id":room_id,
            "sender":"@alice:example.org",
            "type":"m.room.message",
            "origin_server_ts":1_765_843_207_000_i64,
            "content":{"msgtype":"m.text", "body":"imported"}
        }),
        Some("export-record-12"),
    )
    .unwrap();
    assert_eq!(
        import.event_id,
        deterministic_import_event_id(&source_id, "export-record-12")
    );
    ingestor
        .ingest(&source_id, "import", &[import])
        .await
        .unwrap();

    // One invalid reaction FK late in the batch proves preceding writes roll back.
    let rollback_msg = event(
        &source_id,
        "live",
        "$must-rollback",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_208_000,
        json!({"msgtype":"m.text", "body":"not committed"}),
    );
    let invalid_reaction = event(
        &source_id,
        "live",
        "$bad-reaction",
        &room_id,
        "@ghost:example.org",
        "m.reaction",
        1_765_843_209_000,
        json!({"m.relates_to":{"rel_type":"m.annotation", "event_id":"$missing", "key":"👍"}}),
    );
    let before_events = count_for_chat(pool, "events", &room_id).await;
    assert!(
        ingestor
            .ingest(
                &source_id,
                "live",
                &[rollback_msg.clone(), invalid_reaction]
            )
            .await
            .is_err()
    );
    assert_eq!(
        count_for_chat(pool, "events", &room_id).await,
        before_events
    );
    assert!(
        repository
            .get_message(&event_id(&source_id, "must-rollback"))
            .await
            .unwrap()
            .is_none()
    );

    // Hook error and explicit rollback both roll back; Continue commits and
    // invokes post_commit only after the transaction succeeds.
    let hook_event = event(
        &source_id,
        "live",
        "$hook",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_210_000,
        json!({"msgtype":"m.text", "body":"hook"}),
    );
    for mode in [HookMode::Fail, HookMode::Rollback] {
        let hooks = TestHooks::new(mode);
        let post_count = Arc::clone(&hooks.post_count);
        let hook_ingestor = Ingestor::with_hooks(pool, hooks);
        assert!(matches!(
            hook_ingestor
                .ingest(&source_id, "live", std::slice::from_ref(&hook_event))
                .await,
            Err(IngestError::Hook(_))
        ));
        assert_eq!(post_count.load(Ordering::SeqCst), 0);
        assert!(
            repository
                .get_message(&event_id(&source_id, "hook"))
                .await
                .unwrap()
                .is_none()
        );
    }
    let hooks = TestHooks::new(HookMode::Continue);
    let pre_count = Arc::clone(&hooks.pre_count);
    let post_count = Arc::clone(&hooks.post_count);
    let hook_ingestor = Ingestor::with_hooks(pool, hooks);
    hook_ingestor
        .ingest(&source_id, "live", std::slice::from_ref(&hook_event))
        .await
        .unwrap();
    assert_eq!(pre_count.load(Ordering::SeqCst), 1);
    assert_eq!(post_count.load(Ordering::SeqCst), 1);
    assert!(
        repository
            .get_message(&event_id(&source_id, "hook"))
            .await
            .unwrap()
            .is_some()
    );

    // CS-send idempotency path (also exercised by env-gated PG/MySQL smoke).
    let send_event_id = event_id(&source_id, "send-cs");
    let send_event = event(
        &source_id,
        "live",
        "$send-cs",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_240_000,
        json!({"msgtype":"m.text", "body":"send cs body"}),
    );
    let send = SendTxn {
        token_hash: format!("send-token-{source_id}"),
        user_id: "@alice:example.org".into(),
        room_id: room_id.clone(),
        event_type: "m.room.message".into(),
        txn_id: "send-txn-1".into(),
        event_id: Some(send_event_id.clone()),
    };
    let ingestor = Ingestor::new(pool);
    let first = ingestor
        .ingest_send(&source_id, &send_event, &send)
        .await
        .unwrap();
    assert_eq!(first, send_event_id);
    let repeat = ingestor
        .ingest_send(&source_id, &send_event, &send)
        .await
        .unwrap();
    assert_eq!(repeat, send_event_id);
    assert!(
        repository
            .get_message(&send_event_id)
            .await
            .unwrap()
            .is_some()
    );

    // Audit 04: pre-created chats/participants with the other unique key
    // (ULID PK + external_id, or sender PK + NULL external_id) are reused by
    // the ingest resolver instead of conflicting on PK/UNIQUE/FK.
    let created = "2026-12-16T00:00:00Z";

    let pre_ulid_source = format!("source-{}", new_ulid());
    repository
        .upsert_source(&source(&pre_ulid_source))
        .await
        .unwrap();
    let pre_ulid_room = format!("!pre-ulid-{}:example.org", new_ulid().to_lowercase());
    let pre_ulid_chat_pk = new_ulid();
    repository
        .upsert_chat(&Chat {
            chat_id: pre_ulid_chat_pk.clone(),
            source_id: pre_ulid_source.clone(),
            external_id: Some(pre_ulid_room.clone()),
            chat_type: "room".into(),
            title: Some("precreated".into()),
            topic: None,
            avatar_sha256: None,
            is_archived: false,
            last_activity_ts: None,
            backfill_cursor: None,
            metadata: None,
            created_at: created.into(),
            updated_at: created.into(),
        })
        .await
        .unwrap();
    let pre_ulid_chat_message = event(
        &pre_ulid_source,
        "live",
        "$pre-ulid-chat-msg",
        &pre_ulid_room,
        "@alice:example.org",
        "m.room.message",
        1_765_843_250_000,
        json!({"msgtype":"m.text", "body":"chat with ULID PK"}),
    );
    let pre_ulid_chat_report = ingestor
        .ingest(
            &pre_ulid_source,
            "live",
            std::slice::from_ref(&pre_ulid_chat_message),
        )
        .await
        .unwrap();
    assert_eq!(pre_ulid_chat_report.inserted_events, 1);
    assert_eq!(pre_ulid_chat_report.projected_messages, 1);
    assert_eq!(count_for_chat(pool, "events", &pre_ulid_chat_pk).await, 1);
    assert_eq!(count_for_chat(pool, "messages", &pre_ulid_chat_pk).await, 1);
    let pre_ulid_chat_message_id = event_id(&pre_ulid_source, "pre-ulid-chat-msg");
    let pre_ulid_chat_projection = repository
        .get_message(&pre_ulid_chat_message_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pre_ulid_chat_projection.chat_id, pre_ulid_chat_pk);
    assert_eq!(
        event_sender_id(pool, &pre_ulid_chat_message_id)
            .await
            .as_deref(),
        Some("@alice:example.org")
    );
    assert_eq!(
        count_chat_participant(pool, &pre_ulid_chat_pk, "@alice:example.org").await,
        1
    );
    let pre_ulid_chat = repository
        .get_chat(&pre_ulid_chat_pk)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pre_ulid_chat.external_id.as_deref(),
        Some(pre_ulid_room.as_str())
    );
    assert_eq!(pre_ulid_chat.title.as_deref(), Some("precreated"));
    assert!(repository.get_chat(&pre_ulid_room).await.unwrap().is_none());

    let null_ext_source = format!("source-{}", new_ulid());
    repository
        .upsert_source(&source(&null_ext_source))
        .await
        .unwrap();
    let null_ext_room = format!("!null-ext-{}:example.org", new_ulid().to_lowercase());
    repository
        .upsert_chat(&Chat {
            chat_id: null_ext_room.clone(),
            source_id: null_ext_source.clone(),
            external_id: None,
            chat_type: "room".into(),
            title: Some("precreated-null-external".into()),
            topic: None,
            avatar_sha256: None,
            is_archived: false,
            last_activity_ts: None,
            backfill_cursor: None,
            metadata: None,
            created_at: created.into(),
            updated_at: created.into(),
        })
        .await
        .unwrap();
    let null_ext_message = event(
        &null_ext_source,
        "live",
        "$pre-null-chat-msg",
        &null_ext_room,
        "@bob:example.org",
        "m.room.message",
        1_765_843_251_000,
        json!({"msgtype":"m.text", "body":"chat with NULL external_id"}),
    );
    let null_ext_report = ingestor
        .ingest(
            &null_ext_source,
            "live",
            std::slice::from_ref(&null_ext_message),
        )
        .await
        .unwrap();
    assert_eq!(null_ext_report.inserted_events, 1);
    assert_eq!(null_ext_report.projected_messages, 1);
    assert_eq!(count_for_chat(pool, "events", &null_ext_room).await, 1);
    assert_eq!(count_for_chat(pool, "messages", &null_ext_room).await, 1);
    let null_ext_projection = repository
        .get_message(&event_id(&null_ext_source, "pre-null-chat-msg"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(null_ext_projection.chat_id, null_ext_room);
    assert_eq!(
        null_ext_projection.sender_id.as_deref(),
        Some("@bob:example.org")
    );
    let null_ext_chat = repository.get_chat(&null_ext_room).await.unwrap().unwrap();
    assert_eq!(null_ext_chat.external_id, None);

    let participant_source = format!("source-{}", new_ulid());
    repository
        .upsert_source(&source(&participant_source))
        .await
        .unwrap();
    let participant_room = format!("!pre-part-{}:example.org", new_ulid().to_lowercase());
    let ulid_participant_pk = new_ulid();
    let ulid_sender = format!("@ulid-{}:example.org", new_ulid().to_lowercase());
    repository
        .upsert_participant(&Participant {
            participant_id: ulid_participant_pk.clone(),
            source_id: participant_source.clone(),
            external_id: Some(ulid_sender.clone()),
            display_name: Some("Precreated".into()),
            username: None,
            avatar_sha256: None,
            is_bot: false,
            metadata: None,
            created_at: created.into(),
            updated_at: created.into(),
        })
        .await
        .unwrap();
    let ulid_participant_message = event(
        &participant_source,
        "live",
        "$pre-ulid-participant",
        &participant_room,
        &ulid_sender,
        "m.room.message",
        1_765_843_252_000,
        json!({"msgtype":"m.text", "body":"participant with ULID PK"}),
    );
    let ulid_participant_report = ingestor
        .ingest(
            &participant_source,
            "live",
            std::slice::from_ref(&ulid_participant_message),
        )
        .await
        .unwrap();
    assert_eq!(ulid_participant_report.inserted_events, 1);
    assert_eq!(ulid_participant_report.projected_messages, 1);
    let ulid_participant_message_id = event_id(&participant_source, "pre-ulid-participant");
    assert_eq!(
        event_sender_id(pool, &ulid_participant_message_id)
            .await
            .as_deref(),
        Some(ulid_participant_pk.as_str())
    );
    let ulid_participant_projection = repository
        .get_message(&ulid_participant_message_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ulid_participant_projection.sender_id.as_deref(),
        Some(ulid_participant_pk.as_str())
    );
    assert_eq!(
        count_chat_participant(pool, &participant_room, &ulid_participant_pk).await,
        1
    );
    assert_eq!(
        count_chat_participant(pool, &participant_room, &ulid_sender).await,
        0
    );

    let null_ext_sender = format!("@null-{}:example.org", new_ulid().to_lowercase());
    repository
        .upsert_participant(&Participant {
            participant_id: null_ext_sender.clone(),
            source_id: participant_source.clone(),
            external_id: None,
            display_name: Some("Precreated null external".into()),
            username: None,
            avatar_sha256: None,
            is_bot: false,
            metadata: None,
            created_at: created.into(),
            updated_at: created.into(),
        })
        .await
        .unwrap();
    let null_ext_participant_message = event(
        &participant_source,
        "live",
        "$pre-null-participant",
        &participant_room,
        &null_ext_sender,
        "m.room.message",
        1_765_843_253_000,
        json!({"msgtype":"m.text", "body":"participant with NULL external_id"}),
    );
    let null_ext_participant_report = ingestor
        .ingest(
            &participant_source,
            "live",
            std::slice::from_ref(&null_ext_participant_message),
        )
        .await
        .unwrap();
    assert_eq!(null_ext_participant_report.inserted_events, 1);
    assert_eq!(null_ext_participant_report.projected_messages, 1);
    let null_ext_participant_message_id = event_id(&participant_source, "pre-null-participant");
    assert_eq!(
        event_sender_id(pool, &null_ext_participant_message_id)
            .await
            .as_deref(),
        Some(null_ext_sender.as_str())
    );
    let null_ext_participant_projection = repository
        .get_message(&null_ext_participant_message_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        null_ext_participant_projection.sender_id.as_deref(),
        Some(null_ext_sender.as_str())
    );
    assert_eq!(
        count_chat_participant(pool, &participant_room, &null_ext_sender).await,
        1
    );

    // Audit 04: replaying an older edit in a new batch does not roll back the
    // newer state; the old edit event itself is still a no-op duplicate.
    let stale_source = format!("source-{}", new_ulid());
    repository
        .upsert_source(&source(&stale_source))
        .await
        .unwrap();
    let stale_room = format!("!stale-edit-{}:example.org", new_ulid().to_lowercase());
    let stale_original = event(
        &stale_source,
        "live",
        "$stale-original",
        &stale_room,
        "@alice:example.org",
        "m.room.message",
        1_765_843_260_000,
        json!({"msgtype":"m.text", "body":"A"}),
    );
    let stale_edit_1 = event(
        &stale_source,
        "live",
        "$stale-edit-1",
        &stale_room,
        "@alice:example.org",
        "m.room.message",
        1_765_843_261_000,
        json!({
            "msgtype":"m.text",
            "body":"* B",
            "m.new_content":{"msgtype":"m.text", "body":"B"},
            "m.relates_to":{"rel_type":"m.replace", "event_id":"$stale-original"}
        }),
    );
    let stale_edit_2 = event(
        &stale_source,
        "live",
        "$stale-edit-2",
        &stale_room,
        "@alice:example.org",
        "m.room.message",
        1_765_843_262_000,
        json!({
            "msgtype":"m.text",
            "body":"* C",
            "m.new_content":{"msgtype":"m.text", "body":"C"},
            "m.relates_to":{"rel_type":"m.replace", "event_id":"$stale-original"}
        }),
    );
    ingestor
        .ingest(&stale_source, "live", &[stale_original])
        .await
        .unwrap();
    ingestor
        .ingest(&stale_source, "live", std::slice::from_ref(&stale_edit_1))
        .await
        .unwrap();
    ingestor
        .ingest(&stale_source, "live", &[stale_edit_2])
        .await
        .unwrap();
    let stale_original_id = event_id(&stale_source, "stale-original");
    let stale_after_edits = repository
        .get_message(&stale_original_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stale_after_edits.text_body.as_deref(), Some("C"));
    assert_eq!(stale_after_edits.edit_ts, Some(1_765_843_262_000));
    let stale_replay = ingestor
        .ingest(&stale_source, "live", &[stale_edit_1])
        .await
        .unwrap();
    assert_eq!(stale_replay.inserted_events, 0);
    assert_eq!(stale_replay.projected_messages, 0);
    let stale_after_replay = repository
        .get_message(&stale_original_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stale_after_replay.text_body.as_deref(), Some("C"));
    assert_eq!(stale_after_replay.edit_ts, Some(1_765_843_262_000));
    assert!(stale_after_replay.is_edited);

    // Audit 04: encrypted and unknown event types are stored raw in events
    // without creating a messages projection.
    let opaque_source = format!("source-{}", new_ulid());
    repository
        .upsert_source(&source(&opaque_source))
        .await
        .unwrap();
    let opaque_room = format!("!opaque-{}:example.org", new_ulid().to_lowercase());
    let encrypted = event(
        &opaque_source,
        "live",
        "$encrypted",
        &opaque_room,
        "@alice:example.org",
        "m.room.encrypted",
        1_765_843_263_000,
        json!({"algorithm":"m.megolm.v1.aes-sha2", "ciphertext":"opaque"}),
    );
    let unknown = event(
        &opaque_source,
        "live",
        "$unknown",
        &opaque_room,
        "@alice:example.org",
        "com.example.unknown",
        1_765_843_263_100,
        json!({"custom":"payload"}),
    );
    let opaque_report = ingestor
        .ingest(&opaque_source, "live", &[encrypted, unknown])
        .await
        .unwrap();
    assert_eq!(opaque_report.inserted_events, 2);
    assert_eq!(opaque_report.projected_messages, 0);
    assert_eq!(count_for_chat(pool, "events", &opaque_room).await, 2);
    assert_eq!(count_for_chat(pool, "messages", &opaque_room).await, 0);
    assert!(
        repository
            .get_message(&event_id(&opaque_source, "encrypted"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repository
            .get_message(&event_id(&opaque_source, "unknown"))
            .await
            .unwrap()
            .is_none()
    );
}

struct TxWritingHooks {
    fail: bool,
}

#[async_trait]
impl HookDispatcher for TxWritingHooks {
    async fn pre_commit(
        &self,
        tx: &mut HookTx<'_>,
        _events: &[NormalizedEvent],
    ) -> Result<HookOutcome, HookError> {
        tx.execute("UPDATE chats SET title = 'from-hook-tx'")
            .await
            .map_err(|e| HookError::new(e.to_string()))?;
        if self.fail {
            Err(HookError::new("tx hook failed after write"))
        } else {
            Ok(HookOutcome::Continue)
        }
    }

    async fn post_commit(&self, _events: &[NormalizedEvent]) {}
}

#[tokio::test]
async fn hook_tx_writes_inside_transaction_and_rolls_back_with_it() {
    let dir = temp_dir("hook-tx");
    let config = sqlite_config(&dir.join("hooktx.sqlite"));
    let pool = db::connect_with_env(&config, &|_| None).await.unwrap();
    db::migrate(&pool, &migrations_dir()).await.unwrap();
    let source_id = format!("source-{}", new_ulid());
    let room_id = format!("!hooktx-{}:example.org", new_ulid().to_lowercase());
    Repository::new(&pool)
        .upsert_source(&source(&source_id))
        .await
        .unwrap();

    // Successful hook write commits atomically with the ingested event.
    let ok_event = event(
        &source_id,
        "live",
        "$hooktx-ok",
        &room_id,
        "@alice:example.org",
        "m.room.message",
        1_765_843_220_000,
        json!({"msgtype":"m.text", "body":"hook tx ok"}),
    );
    Ingestor::with_hooks(&pool, TxWritingHooks { fail: false })
        .ingest(&source_id, "live", std::slice::from_ref(&ok_event))
        .await
        .unwrap();
    let chat = Repository::new(&pool)
        .get_chat(&room_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(chat.title.as_deref(), Some("from-hook-tx"));

    // Hook write + ingested event roll back together on hook failure.
    let fail_room = format!("!hooktx-{}:example.org", new_ulid().to_lowercase());
    let fail_event = event(
        &source_id,
        "live",
        "$hooktx-fail",
        &fail_room,
        "@alice:example.org",
        "m.room.message",
        1_765_843_230_000,
        json!({"msgtype":"m.text", "body":"hook tx fail"}),
    );
    let result = Ingestor::with_hooks(&pool, TxWritingHooks { fail: true })
        .ingest(&source_id, "live", std::slice::from_ref(&fail_event))
        .await;
    assert!(matches!(result, Err(IngestError::Hook(_))));
    assert!(
        Repository::new(&pool)
            .get_chat(&fail_room)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Repository::new(&pool)
            .get_message(&event_id(&source_id, "$hooktx-fail"))
            .await
            .unwrap()
            .is_none()
    );
    pool.close().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn sqlite_ingest_pipeline_and_atomic_hooks() {
    let dir = temp_dir("sqlite");
    let config = sqlite_config(&dir.join("ingest.sqlite"));
    let pool = db::connect_with_env(&config, &|_| None).await.unwrap();
    db::migrate(&pool, &migrations_dir()).await.unwrap();
    ingest_scenarios(&pool).await;
    pool.close().await;
    std::fs::remove_dir_all(dir).unwrap();
}

async fn external_backend_smoke(driver: DbDriver, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip ingest integration for {driver:?}: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip ingest integration for {driver:?}: {env_name} is empty");
        return;
    }
    let mut config = AppConfig::default();
    config.db.driver = driver.as_str().into();
    let connection = DbUrlConfig {
        url_env: env_name.into(),
        pool: 2,
    };
    match driver {
        DbDriver::Postgres => config.db.postgres = Some(connection),
        DbDriver::Mysql => config.db.mysql = Some(connection),
        DbDriver::Sqlite => unreachable!(),
    }
    let pool = db::connect_with_env(&config, &|name| (name == env_name).then(|| url.clone()))
        .await
        .unwrap_or_else(|error| panic!("{driver:?} connection failed: {error}"));
    db::migrate(&pool, &migrations_dir())
        .await
        .unwrap_or_else(|error| panic!("{driver:?} migration failed: {error}"));
    ingest_scenarios(&pool).await;
    pool.close().await;
}

#[tokio::test]
async fn postgres_ingest_env_gated() {
    external_backend_smoke(DbDriver::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_ingest_env_gated() {
    external_backend_smoke(DbDriver::Mysql, "SEMEMORY_TEST_MYSQL_URL").await;
}
