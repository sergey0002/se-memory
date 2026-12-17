use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use se_memory_core::config::{AppConfig, DbUrlConfig, HooksConfig};
use se_memory_core::db::{self, DbPool, Dialect};
use se_memory_core::hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler};
use se_memory_core::ingest::HookTx;
use se_memory_core::new_ulid;
use se_memory_core::plugin_api::{
    ApiError, EnqueueOpts, GraphStore, InsertOutcome, KvStore, PluginApi, QueryScope, TaskContext,
    TemplateQuery,
};
use se_memory_core::plugins::{PluginError, PluginLoader, load_manifest};
use serde_json::{Value, json};
use tracing_subscriber::fmt::MakeWriter;

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "se-memory-plugin-api-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

async fn database(root: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.sqlite.path = root.join("db.sqlite").display().to_string();
    db::init(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
    )
    .await
    .unwrap()
}

const MAIN_TABLE: &str = "CREATE TABLE notes_items (
    chat_id TEXT NOT NULL,
    window_start BIGINT NOT NULL,
    summary TEXT NOT NULL,
    message_count INTEGER NOT NULL,
    topics TEXT NOT NULL,
    project_id TEXT,
    model TEXT,
    created_at TEXT,
    UNIQUE(chat_id, window_start)
);";

const TRANSFORMS_TABLE: &str = "CREATE TABLE notes_transforms (
    id TEXT NOT NULL,
    title_lc TEXT,
    title_up TEXT,
    title_trim TEXT,
    digest TEXT,
    label TEXT,
    truncated TEXT,
    occurred_at BIGINT,
    score DOUBLE,
    active BOOLEAN,
    payload TEXT,
    coerced INTEGER
);";

fn main_schema(on_conflict: &str) -> String {
    format!(
        r#"table: notes_items
on_conflict: {on_conflict}
conflict_key: [chat_id, window_start]
validation:
  type: object
  required: [summary, message_count, topics]
  additionalProperties: false
  properties:
    summary: {{type: string, minLength: 3}}
    message_count: {{type: integer, minimum: 1}}
    topics: {{type: array, items: {{type: string}}}}
    chat_id: {{type: string}}
    project_id: {{type: string}}
    event_id: {{type: string}}
mapping:
  summary: {{path: "$.summary", type: text, required: true}}
  message_count: {{path: "$.message_count", type: integer, required: true}}
  topics: {{path: "$.topics", type: json, required: true, transform: json_encode}}
  chat_id: {{from: context, key: chat_id, type: text, required: true}}
  project_id: {{from: context, key: project_id, type: text}}
  window_start: {{from: context, key: window_start, type: bigint, required: true}}
  model: {{from: context, key: model, type: text}}
  created_at: {{from: system, key: now_iso, type: text}}
"#
    )
}

const TRANSFORMS_SCHEMA: &str = r#"table: notes_transforms
on_conflict: error
validation:
  type: object
  required: [title, digest, occurred_at, score, active, payload]
  additionalProperties: false
  properties:
    title: {type: string}
    digest: {type: string}
    occurred_at: {type: string}
    score: {type: number}
    active: {type: boolean}
    payload: {type: object}
    label: {type: string}
    count_any: {}
    missing_required: {}
mapping:
  id: {from: system, key: plugin, type: text}
  title_lc: {path: "$.title", type: text, transform: to_lowercase, required: true}
  title_up: {path: "$.title", type: text, transform: to_uppercase}
  title_trim: {path: "$.title", type: text, transform: trim}
  digest: {path: "$.digest", type: text, transform: sha256, required: true}
  label: {path: "$.label", type: text, transform: "default:fallback"}
  truncated: {path: "$.title", type: text, transform: "trunc:4"}
  occurred_at: {path: "$.occurred_at", type: bigint, transform: parse_iso8601, required: true}
  score: {path: "$.score", type: real, required: true}
  active: {path: "$.active", type: boolean, required: true}
  payload: {path: "$.payload", type: json}
  coerced: {path: "$.count_any", type: integer, required: true}
"#;

const CONFIG_YAML: &str = r#"defaults:
  mode: batch
  batch: {max_messages: 50, max_window_seconds: 3600}
sources:
  source_a:
    enabled: true
    chats:
      "*": {mode: default_chat}
      "!room:example.org": {mode: per_message}
projects:
  project_alpha: {enabled: true, priority: 10}
"#;

fn create_plugin(
    root: &Path,
    name: &str,
    schemas: &[(&str, &str)],
    install_sql: &str,
    config_yaml: Option<&str>,
) -> PathBuf {
    let dir = root.join(name);
    std::fs::create_dir_all(dir.join("migrations")).unwrap();
    let tables = if install_sql.contains(name) {
        format!("[{name}_items, {name}_transforms]")
    } else {
        format!("[{name}_items]")
    };
    let manifest = format!(
        "name: {name}\nversion: 1.0.0\ncore_version: \">=0.1.0, <2.0.0\"\ntables: {tables}\n"
    );
    std::fs::write(dir.join("manifest.yaml"), manifest).unwrap();
    if !install_sql.is_empty() {
        std::fs::write(dir.join("migrations/install.sql"), install_sql).unwrap();
    }
    if !schemas.is_empty() {
        std::fs::create_dir_all(dir.join("schemas")).unwrap();
        for (file, contents) in schemas {
            std::fs::write(dir.join("schemas").join(file), contents).unwrap();
        }
    }
    if let Some(config) = config_yaml {
        std::fs::write(dir.join("config.yaml"), config).unwrap();
    }
    dir
}

fn notes_schemas() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "summaries.yaml",
            Box::leak(main_schema("upsert").into_boxed_str()),
        ),
        (
            "summaries_ignore.yaml",
            Box::leak(main_schema("ignore").into_boxed_str()),
        ),
        (
            "summaries_error.yaml",
            Box::leak(main_schema("error").into_boxed_str()),
        ),
    ]
}

fn notes_plugin(root: &Path) -> PathBuf {
    let mut schemas = notes_schemas();
    schemas.push(("transforms.yaml", TRANSFORMS_SCHEMA));
    create_plugin(
        root,
        "notes",
        &schemas,
        &format!("{MAIN_TABLE}\n{TRANSFORMS_TABLE}"),
        Some(CONFIG_YAML),
    )
}

fn ctx() -> TaskContext {
    TaskContext::new()
        .insert("chat_id", "!room:example.org")
        .insert("project_id", "project_alpha")
        .insert("window_start", 100i64)
        .insert("model", "test-model")
        .insert("source_id", "source_a")
}

async fn install_descriptor(pool: &DbPool, descriptor: &se_memory_core::plugins::PluginDescriptor) {
    PluginLoader::new(pool.clone(), None)
        .install(descriptor, &AppConfig::default())
        .await
        .unwrap();
}

async fn scalar(pool: &DbPool, sql: &str) -> i64 {
    let DbPool::Sqlite(pool) = pool else {
        unreachable!("tests use SQLite")
    };
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn valid_summary() -> Value {
    json!({
        "summary": "This is a summary",
        "message_count": 3,
        "topics": ["rust", "sql"],
    })
}

#[tokio::test]
async fn mapper_writes_valid_json_and_context_ids_ignore_model_substitution() {
    let root = temp_dir("valid");
    let plugin_dir = notes_plugin(&root);
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    let api = PluginApi::from_descriptor(&descriptor, pool.clone(), None).unwrap();
    assert_eq!(
        api.schema_names(),
        [
            "summaries",
            "summaries_error",
            "summaries_ignore",
            "transforms"
        ]
    );
    assert!(api.schema("summaries").is_some());
    assert_eq!(api.schema("summaries").unwrap().table(), "notes_items");
    assert_eq!(
        api.schema("summaries").unwrap().on_conflict(),
        se_memory_core::plugin_api::OnConflict::Upsert
    );
    assert_eq!(
        api.schema("summaries").unwrap().conflict_key(),
        ["chat_id", "window_start"]
    );
    assert_eq!(api.schema("summaries").unwrap().columns().len(), 8);

    let task_api = api.with_context(ctx());
    // Model tries to substitute identifiers and project; schema validation allows
    // these properties, but mapping takes them only from the task context.
    let mut model = valid_summary();
    model["chat_id"] = json!("!evil:other.org");
    model["project_id"] = json!("project_evil");
    model["event_id"] = json!("$evil");
    let outcome = task_api
        .insert_mapped("summaries", "notes_items", &model)
        .await
        .unwrap();
    assert_eq!(outcome, InsertOutcome::Upserted);

    let DbPool::Sqlite(sqlite) = &pool else {
        unreachable!()
    };
    let row: (String, String, String, String, String, String) = sqlx::query_as(
        "SELECT chat_id, project_id, summary, topics, model, created_at FROM notes_items",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(row.0, "!room:example.org");
    assert_eq!(row.1, "project_alpha");
    assert_eq!(row.2, "This is a summary");
    assert_eq!(row.3, "[\"rust\",\"sql\"]");
    assert_eq!(row.4, "test-model");
    assert!(chrono::DateTime::parse_from_rfc3339(&row.5).is_ok());

    // Fenced model output string is accepted too.
    let mut second = valid_summary();
    second["summary"] = json!("Second fenced summary");
    let fenced = format!("```json\n{second}\n```");
    assert!(fenced.contains("```"));
    let task_api_second = api.with_context(ctx().insert("window_start", 200i64));
    let outcome = task_api_second
        .insert_mapped("summaries", "notes_items", &Value::String(fenced))
        .await
        .unwrap();
    assert_eq!(outcome, InsertOutcome::Upserted);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 2);

    // Identifier in the raw JSON is rejected only if schema forbids extras;
    // here an unknown extra field triggers JSON Schema validation.
    let mut bad = valid_summary();
    bad["unexpected"] = json!(true);
    let err = task_api
        .insert_mapped("summaries", "notes_items", &bad)
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::SchemaValidation(_)), "{err:?}");
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 2);

    // Invalid JSON and table/schema lookup errors leave the table untouched.
    let err = task_api
        .insert_mapped("summaries", "notes_items", &json!("```json\n{broken\n```"))
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::InvalidJson(_)), "{err:?}");
    let err = task_api
        .insert_mapped("summaries", "other_table", &valid_summary())
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::UnknownTable { .. }), "{err:?}");
    let err = task_api
        .insert_mapped("missing", "notes_items", &valid_summary())
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::UnknownSchema(_)), "{err:?}");
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 2);
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn mapper_validation_required_type_and_transform_errors_are_typed() {
    let root = temp_dir("errors");
    let plugin_dir = notes_plugin(&root);
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    let api = PluginApi::from_descriptor(&descriptor, pool.clone(), None).unwrap();
    let api = api.with_context(ctx());

    // Missing required context identifier.
    let no_chat = api.with_context(TaskContext::new().insert("window_start", 1i64));
    let err = no_chat
        .insert_mapped("summaries", "notes_items", &valid_summary())
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::ContextMissing { .. }), "{err:?}");

    // Missing required path/mapping value.
    let mut missing = valid_summary();
    missing.as_object_mut().unwrap().remove("summary");
    let err = api
        .insert_mapped("summaries", "notes_items", &missing)
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::SchemaValidation(_)), "{err:?}");

    let valid_transform = json!({
        "title": "  MiXeD Title  ",
        "digest": "abc",
        "occurred_at": "2026-12-16T10:00:00Z",
        "score": 1.5,
        "active": true,
        "payload": {"a": 1},
        "count_any": 7,
    });
    api.insert_mapped("transforms", "notes_transforms", &valid_transform)
        .await
        .unwrap();
    let DbPool::Sqlite(sqlite) = &pool else {
        unreachable!()
    };
    let row: (String, String, String, String, String, i64, f64, bool, String, i64) = sqlx::query_as(
        "SELECT title_lc, title_up, title_trim, digest, label, occurred_at, score, active, payload, coerced FROM notes_transforms",
    )
    .fetch_one(sqlite)
    .await
    .unwrap();
    assert_eq!(row.0, "  mixed title  ");
    assert_eq!(row.1, "  MIXED TITLE  ");
    assert_eq!(row.2, "MiXeD Title");
    assert_eq!(row.3, hex_sha256(b"abc"));
    assert_eq!(row.4, "fallback");
    assert_eq!(row.5, 1_797_415_200);
    assert_eq!(row.6, 1.5);
    assert!(row.7);
    assert_eq!(row.8, "{\"a\":1}");
    assert_eq!(row.9, 7);
    let truncated: String = sqlx::query_scalar("SELECT truncated FROM notes_transforms")
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(truncated, "  Mi");
    let id: String = sqlx::query_scalar("SELECT id FROM notes_transforms")
        .fetch_one(sqlite)
        .await
        .unwrap();
    assert_eq!(id, "notes");

    // Type mismatch after validation: count_any accepts anything, mapping is integer.
    let mut wrong_type = valid_transform.clone();
    wrong_type["count_any"] = json!("not-an-integer");
    let err = api
        .insert_mapped("transforms", "notes_transforms", &wrong_type)
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::TypeMismatch { .. }), "{err:?}");

    // Validation-level type mismatch.
    let mut schema_wrong = valid_summary();
    schema_wrong["message_count"] = json!("many");
    let err = api
        .insert_mapped("summaries", "notes_items", &schema_wrong)
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::SchemaValidation(_)), "{err:?}");

    // Transform errors.
    let mut bad_iso = valid_transform.clone();
    bad_iso["occurred_at"] = json!("not-a-date");
    let err = api
        .insert_mapped("transforms", "notes_transforms", &bad_iso)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, ApiError::Transform { transform, .. } if transform == "parse_iso8601"),
        "{err:?}"
    );
    let mut bad_transform = valid_transform.clone();
    bad_transform["title"] = json!(123);
    let err = api
        .insert_mapped("transforms", "notes_transforms", &bad_transform)
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::SchemaValidation(_)), "{err:?}");

    // Required missing mapping for optional validation field (missing_required not mapped;
    // use a dedicated schema-less check via transforms table missing coerced value).
    let mut missing_coerced = valid_transform.clone();
    missing_coerced.as_object_mut().unwrap().remove("count_any");
    let err = api
        .insert_mapped("transforms", "notes_transforms", &missing_coerced)
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::MissingRequired { .. }), "{err:?}");
    assert_eq!(
        scalar(&pool, "SELECT COUNT(*) FROM notes_transforms").await,
        1
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 0);
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

fn hex_sha256(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

#[tokio::test]
async fn on_conflict_modes_upsert_ignore_error_and_conflict_key() {
    let root = temp_dir("conflict");
    let plugin_dir = notes_plugin(&root);
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    let api = PluginApi::from_descriptor(&descriptor, pool.clone(), None).unwrap();
    let api = api.with_context(ctx());

    let first = valid_summary();
    assert_eq!(
        api.insert_mapped("summaries", "notes_items", &first)
            .await
            .unwrap(),
        InsertOutcome::Upserted
    );
    let mut updated = valid_summary();
    updated["summary"] = json!("Updated summary value");
    assert_eq!(
        api.insert_mapped("summaries", "notes_items", &updated)
            .await
            .unwrap(),
        InsertOutcome::Upserted
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 1);
    let summary: String = match &pool {
        DbPool::Sqlite(pool) => sqlx::query_scalar("SELECT summary FROM notes_items")
            .fetch_one(pool)
            .await
            .unwrap(),
        _ => unreachable!(),
    };
    assert_eq!(summary, "Updated summary value");

    // upsert with a different conflict_key inserts a second row.
    let api_second_window = api.with_context(ctx().insert("window_start", 101i64));
    assert_eq!(
        api_second_window
            .insert_mapped("summaries", "notes_items", &valid_summary())
            .await
            .unwrap(),
        InsertOutcome::Upserted
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 2);

    // ignore: duplicate key is silently skipped, existing row preserved.
    let mut ignored = valid_summary();
    ignored["summary"] = json!("Ignored replacement text");
    assert_eq!(
        api.insert_mapped("summaries_ignore", "notes_items", &ignored)
            .await
            .unwrap(),
        InsertOutcome::Ignored
    );
    let rows: Vec<String> = match &pool {
        DbPool::Sqlite(pool) => {
            sqlx::query_scalar("SELECT summary FROM notes_items ORDER BY window_start")
                .fetch_all(pool)
                .await
                .unwrap()
        }
        _ => unreachable!(),
    };
    assert_eq!(rows, ["Updated summary value", "This is a summary"]);

    // ignore a fresh key inserts normally.
    let api_third_window = api.with_context(ctx().insert("window_start", 102i64));
    assert_eq!(
        api_third_window
            .insert_mapped("summaries_ignore", "notes_items", &valid_summary())
            .await
            .unwrap(),
        InsertOutcome::Inserted
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 3);

    // error: duplicate returns Conflict and inserts nothing.
    let mut error_dup = valid_summary();
    error_dup["summary"] = json!("Conflict replacement text");
    let err = api
        .insert_mapped("summaries_error", "notes_items", &error_dup)
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::Conflict { .. }), "{err:?}");
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 3);
    assert!(
        api_third_window
            .insert_mapped("summaries_error", "notes_items", &valid_summary())
            .await
            .unwrap_err()
            .to_string()
            .contains("conflicted")
    );
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 3);
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn insert_mapped_in_tx_rolls_back_with_task_transaction() {
    let root = temp_dir("tx");
    let plugin_dir = notes_plugin(&root);
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    let api = PluginApi::from_descriptor(&descriptor, pool.clone(), None)
        .unwrap()
        .with_context(ctx());
    let DbPool::Sqlite(sqlite) = &pool else {
        unreachable!()
    };

    // Valid insert inside caller TX commits with the caller.
    let mut tx = sqlite.begin().await.unwrap();
    {
        let mut hook_tx = HookTx::Sqlite(&mut tx);
        assert_eq!(
            api.insert_mapped_in_tx(&mut hook_tx, "summaries", "notes_items", &valid_summary())
                .await
                .unwrap(),
            InsertOutcome::Upserted
        );
    }
    tx.commit().await.unwrap();
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 1);

    // Invalid second insert aborts hook transaction via caller rollback.
    let mut tx = sqlite.begin().await.unwrap();
    {
        let mut hook_tx = HookTx::Sqlite(&mut tx);
        let mut second = valid_summary();
        second["summary"] = json!("Rolled back summary");
        let api2 = api.with_context(ctx().insert("window_start", 999i64));
        api2.insert_mapped_in_tx(&mut hook_tx, "summaries", "notes_items", &second)
            .await
            .unwrap();
        let err = api2
            .insert_mapped_in_tx(
                &mut hook_tx,
                "summaries",
                "notes_items",
                &json!({"bad": true}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ApiError::SchemaValidation(_)), "{err:?}");
    }
    tx.rollback().await.unwrap();
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 1);
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn template_query_select_with_named_params_and_injection_safety() {
    let root = temp_dir("template");
    let plugin_dir = notes_plugin(&root);
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    let api = PluginApi::from_descriptor(&descriptor, pool.clone(), None)
        .unwrap()
        .with_context(ctx());
    api.insert_mapped("summaries", "notes_items", &valid_summary())
        .await
        .unwrap();

    let rows = api
        .query(
            "SELECT summary, message_count, topics FROM notes_items WHERE chat_id = :chat_id AND window_start = :window_start",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["summary"], "This is a summary");
    assert_eq!(rows[0]["message_count"], 3);
    assert_eq!(rows[0]["topics"], "[\"rust\",\"sql\"]");

    // Reordered placeholders and repeated parameter.
    let rows = TemplateQuery::prepare(
        "SELECT summary FROM notes_items WHERE window_start = :window_start AND chat_id = :chat_id AND summary = :summary",
        &json!({"window_start": 100, "chat_id": "!room:example.org", "summary": "This is a summary"}),
        Dialect::Sqlite,
        &QueryScope::for_plugin("notes").with_table("notes_items"),
    )
    .unwrap();
    assert_eq!(rows.sql().matches('?').count(), 3);
    assert_eq!(rows.bindings().len(), 3);
    assert_eq!(rows.bindings()[0], json!(100));
    let fetched = rows.execute(&pool).await.unwrap();
    assert_eq!(fetched.len(), 1);

    // WITH/CTE and derived subquery are allowed; own table + core table.
    let cte = api
        .query(
            "WITH recent AS (SELECT summary FROM notes_items WHERE chat_id = :chat_id) SELECT summary FROM recent",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(cte.len(), 1);
    let derived = api
        .query(
            "SELECT s.summary FROM (SELECT summary FROM notes_items) AS s",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(derived.len(), 1);
    let core = api
        .query(
            "SELECT COUNT(*) AS count FROM messages WHERE chat_id = :chat_id AND project_id = :project_id",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(core[0]["count"], 0);
    // CTE names do not bypass the table scope (self/forward references).
    assert!(matches!(
        api.query(
            "WITH core_appservices AS (SELECT * FROM core_appservices) SELECT * FROM core_appservices",
            &json!({})
        )
        .await,
        Err(ApiError::TableNotAllowed { .. })
    ));
    assert!(matches!(
        api.query(
            "WITH a AS (SELECT * FROM b), b AS (SELECT * FROM core_appservices) SELECT * FROM a",
            &json!({})
        )
        .await,
        Err(ApiError::TableNotAllowed { .. })
    ));

    // Semicolon inside a string literal is allowed; it is data, not SQL.
    let literal = api
        .query(
            "SELECT summary FROM notes_items WHERE summary <> 'a;b' AND chat_id = :chat_id",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(literal.len(), 1);

    // Value injection is parameterized, never interpolated.
    let injection = api
        .query(
            "SELECT summary FROM notes_items WHERE chat_id = :chat_id",
            &json!({"chat_id": "x' OR '1'='1"}),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(injection, ApiError::ScopeViolation(_)),
        "{injection:?}"
    );
    let plain = PluginApi::from_descriptor(&descriptor, pool.clone(), None).unwrap();
    let injection = plain
        .query(
            "SELECT summary FROM notes_items WHERE summary = :text",
            &json!({"text": "x' OR '1'='1; DROP TABLE notes_items; --"}),
        )
        .await
        .unwrap();
    assert!(injection.is_empty());
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 1);

    // Named placeholders compile to dialect placeholders for all backends.
    let template = "SELECT summary FROM notes_items WHERE chat_id = :chat_id AND window_start = :ws LIMIT :limit";
    for (dialect, expected) in [
        (Dialect::Sqlite, vec!["?"]),
        (Dialect::MySql, vec!["?"]),
        (Dialect::Postgres, vec!["$1", "$2", "$3"]),
    ] {
        let prepared = TemplateQuery::prepare(
            template,
            &json!({"chat_id": "c", "ws": 1, "limit": 5}),
            dialect,
            &QueryScope::for_plugin("notes").with_table("notes_items"),
        )
        .unwrap();
        for placeholder in expected {
            assert!(prepared.sql().contains(placeholder), "{}", prepared.sql());
        }
        assert!(!prepared.sql().contains("!room"));
        assert!(!prepared.sql().contains("\"c\""));
        assert!(!prepared.sql().contains("'c'"));
        assert_eq!(prepared.dialect(), dialect);
    }
    let pg = TemplateQuery::prepare(
        "SELECT * FROM notes_items WHERE chat_id = :c",
        &json!({"c": "x"}),
        Dialect::Postgres,
        &QueryScope::for_plugin("notes").with_table("notes_items"),
    )
    .unwrap();
    assert_eq!(pg.sql(), "SELECT * FROM notes_items WHERE chat_id = $1");
    assert!(matches!(
        pg.execute(&pool).await,
        Err(ApiError::DialectMismatch { .. })
    ));
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn template_query_rejects_unsafe_statements_scope_and_bad_placeholders() {
    let scope = QueryScope::for_plugin("notes")
        .with_table("notes_items")
        .with_project_id("project_alpha");
    let params = json!({
        "x": 1,
        "s": "value",
        "n": null,
        "b": true,
        "project_id": "project_alpha"
    });
    let ok = |sql: &str| TemplateQuery::prepare(sql, &params, Dialect::Sqlite, &scope);
    assert!(ok("SELECT 1").is_ok());
    assert!(ok("WITH x AS (SELECT 1 AS a) SELECT a FROM x").is_ok());
    assert!(ok("SELECT ';' AS semi, ':x' AS colon").is_ok());
    assert!(ok("SELECT \"select\" FROM notes_items").is_ok());
    assert!(
        ok("SELECT summary FROM messages WHERE chat_id = :x AND project_id = :project_id").is_ok()
    );
    assert!(ok("SELECT summary FROM messages WHERE chat_id = :x").is_err());
    assert!(ok("SELECT * FROM notes_evil_items").is_err());
    assert!(ok("SELECT * FROM messages").is_err());
    assert!(ok("SELECT summary FROM notes_items /* comment ; ignored? no */").is_err());

    for sql in [
        "SELECT 1;",
        "SELECT 1; SELECT 2",
        "SELECT 1 -- ;",
        "SELECT 1; DROP TABLE notes_items",
        "INSERT INTO notes_items(chat_id) VALUES ('x')",
        "UPDATE notes_items SET summary = 'x'",
        "DELETE FROM notes_items",
        "DROP TABLE notes_items",
        "CREATE TABLE notes_x(id TEXT)",
        "ALTER TABLE notes_items ADD COLUMN x TEXT",
        "TRUNCATE TABLE notes_items",
        "PRAGMA table_info(notes_items)",
        "ATTACH DATABASE 'x' AS y",
        "WITH x AS (SELECT 1) DELETE FROM notes_items",
        "WITH x AS (SELECT 1) UPDATE notes_items SET summary = 'x'",
        "SELECT * INTO notes_x FROM notes_items",
        "SELECT * FROM notes_items FOR UPDATE",
        "SELECT * FROM other_items",
        "SELECT * FROM core_appservices",
        "SELECT * FROM main.notes_items",
        "SELECT * FROM notes_items; ",
    ] {
        assert!(ok(sql).is_err(), "expected rejection: {sql}");
    }
    assert!(matches!(
        ok("SELECT * FROM other_items"),
        Err(ApiError::TableNotAllowed { .. })
    ));
    assert!(matches!(
        ok("SELECT * FROM (SELECT * FROM other_items) AS x"),
        Err(ApiError::TableNotAllowed { .. })
    ));
    assert!(matches!(
        ok("SELECT * FROM (SELECT 1) AS x").unwrap().relations().to_vec(),
        _ if true
    ));
    assert!(matches!(
        ok("SELECT * FROM generate_series(1, 2)"),
        Err(ApiError::ForbiddenStatement(_))
    ));
    assert!(ok("SELECT (SELECT 1)").is_err()); // expression subquery rejected by count check
    assert!(ok("SELECT 1 WHERE 1 IN (SELECT 1)").is_err());
    assert!(ok("").is_err());
    assert!(ok("   -- only comment").is_err());

    // Placeholder errors.
    assert!(ok("SELECT * FROM notes_items WHERE x = :x").is_ok());
    assert!(matches!(
        TemplateQuery::prepare(
            "SELECT :missing FROM notes_items",
            &params,
            Dialect::Sqlite,
            &scope
        ),
        Err(ApiError::MissingParam(name)) if name == "missing"
    ));
    assert!(matches!(
        TemplateQuery::prepare(
            "SELECT * FROM notes_items WHERE x = ?",
            &params,
            Dialect::Sqlite,
            &scope
        ),
        Err(ApiError::InvalidTemplate(_))
    ));
    assert!(matches!(
        TemplateQuery::prepare(
            "SELECT * FROM notes_items WHERE x = $1",
            &params,
            Dialect::Postgres,
            &scope
        ),
        Err(ApiError::InvalidTemplate(_))
    ));
    assert!(matches!(
        TemplateQuery::prepare(
            "SELECT :x FROM notes_items",
            &json!({"x": [1, 2]}),
            Dialect::Sqlite,
            &scope
        ),
        Err(ApiError::InvalidParams(_))
    ));
    assert!(matches!(
        TemplateQuery::prepare(
            "SELECT * FROM notes_items WHERE x = :",
            &params,
            Dialect::Sqlite,
            &scope
        ),
        Err(ApiError::InvalidTemplate(_))
    ));
    assert!(matches!(
        TemplateQuery::prepare(
            "SELECT 'unterminated FROM notes_items",
            &params,
            Dialect::Sqlite,
            &scope
        ),
        Err(ApiError::InvalidTemplate(_))
    ));
    assert!(matches!(
        TemplateQuery::prepare("SELECT 1 /* unterminated", &params, Dialect::Sqlite, &scope),
        Err(ApiError::InvalidTemplate(_))
    ));
    assert!(matches!(
        TemplateQuery::prepare(
            "SELECT * FROM notes_items",
            &json!([1, 2]),
            Dialect::Sqlite,
            &scope
        ),
        Err(ApiError::InvalidParams(_))
    ));
    // Null/bool/scalar params accepted; PostgreSQL casts (::) are preserved.
    assert!(
        TemplateQuery::prepare(
            "SELECT * FROM notes_items WHERE a = :n AND b = :b AND c::text = :s",
            &params,
            Dialect::Postgres,
            &scope
        )
        .is_ok()
    );
    // Scope with extra table and prefix own table.
    let extended = QueryScope::for_plugin("notes").with_table("extra_table");
    assert_eq!(extended.plugin(), "notes");
    assert!(
        TemplateQuery::prepare(
            "SELECT * FROM extra_table",
            &params,
            Dialect::Sqlite,
            &extended
        )
        .is_ok()
    );
}

#[tokio::test]
async fn plugin_api_scope_config_log_emit_enqueue_and_optional_stores() {
    let root = temp_dir("api");
    let plugin_dir = notes_plugin(&root);
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());

    struct Recorder(Arc<Mutex<Vec<HookEvent>>>, Arc<AtomicUsize>);
    #[async_trait]
    impl InternalHandler for Recorder {
        async fn post_commit(
            &self,
            event: &HookEvent,
        ) -> Result<(), se_memory_core::ingest::HookError> {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.lock().unwrap().push(event.clone());
            Ok(())
        }
    }
    let events = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    for event in ["plugin.notes.*", "plugin.other.*"] {
        hooks.register_internal(
            HookRegistration::new("observer", event, HookPhase::PostCommit),
            Recorder(events.clone(), calls.clone()),
        );
    }

    let api = PluginApi::from_descriptor(&descriptor, pool.clone(), Some(hooks.clone()))
        .unwrap()
        .with_context(ctx());
    assert_eq!(api.plugin_name(), "notes");
    assert_eq!(api.context().chat_id(), Some("!room:example.org"));
    assert!(api.kv().await.is_none());
    assert!(api.graph().await.is_none());

    // Scope for query: own table + core allowed, foreign plugin/core internal denied.
    assert!(matches!(
        api.query("SELECT * FROM core_appservices", &json!({}))
            .await,
        Err(ApiError::TableNotAllowed { .. })
    ));
    assert!(matches!(
        api.query("SELECT * FROM other_items", &json!({})).await,
        Err(ApiError::TableNotAllowed { .. })
    ));
    assert!(
        api.query(
            "SELECT COUNT(*) AS n FROM sources s JOIN project_sources ps ON ps.source_id = s.source_id WHERE ps.project_id = :project_id",
            &json!({})
        )
        .await
        .is_ok()
    );
    // Explicit manifest whitelist: same-prefix stray tables are denied.
    pool.execute("CREATE TABLE notes_evil_items (id TEXT)")
        .await
        .unwrap();
    assert!(matches!(
        api.query("SELECT * FROM notes_evil_items", &json!({}))
            .await,
        Err(ApiError::TableNotAllowed { .. })
    ));
    // Core relations require project filter from TaskContext, never all projects.
    assert!(matches!(
        api.query("SELECT COUNT(*) AS n FROM messages", &json!({}))
            .await,
        Err(ApiError::ScopeViolation(_))
    ));
    let no_project = PluginApi::from_descriptor(&descriptor, pool.clone(), None)
        .unwrap()
        .with_context(TaskContext::new().insert("chat_id", "!room:example.org"));
    assert!(matches!(
        no_project
            .query(
                "SELECT COUNT(*) AS n FROM messages WHERE project_id = :project_id",
                &json!({"project_id": "project_alpha"})
            )
            .await,
        Err(ApiError::ScopeViolation(_))
    ));
    let filtered = api
        .query(
            "SELECT COUNT(*) AS n FROM messages WHERE project_id = :project_id",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(filtered[0]["n"], 0);
    // Context identifiers are injected and cannot be overwritten.
    let rows = api
        .query("SELECT :chat_id AS chat", &json!({}))
        .await
        .unwrap();
    assert_eq!(rows[0]["chat"], "!room:example.org");
    assert!(matches!(
        api.query(
            "SELECT * FROM messages WHERE chat_id = :chat_id",
            &json!({"chat_id": "!evil"})
        )
        .await,
        Err(ApiError::ScopeViolation(_))
    ));
    // Non-protected context keys are merged, caller params may not override protected ones.
    let rows = api
        .query("SELECT :window_start AS ws, :model AS model", &json!({}))
        .await
        .unwrap();
    assert_eq!(rows[0]["ws"], 100);
    assert_eq!(rows[0]["model"], "test-model");
    assert!(matches!(
        api.query("SELECT :x AS x", &json!([1])).await,
        Err(ApiError::InvalidParams(_))
    ));

    // Config overrides via context.
    let config = api.config_get().await.unwrap();
    assert_eq!(config["mode"], "per_message");
    assert_eq!(config["batch"]["max_messages"], 50);
    assert_eq!(config["enabled"], true);
    assert_eq!(config["priority"], 10);
    let wildcard_ctx = TaskContext::new()
        .insert("source_id", "source_a")
        .insert("chat_id", "!other:example.org");
    let wildcard = api.with_context(wildcard_ctx).config_get().await.unwrap();
    assert_eq!(wildcard["mode"], "default_chat");
    let defaults = api.config_get_for(None, None, None).unwrap();
    assert_eq!(defaults["mode"], "batch");
    let empty_api = PluginApi::new("empty", pool.clone(), None);
    assert_eq!(empty_api.config_get().await.unwrap(), json!({}));

    // Emit through HookEngine with own namespace, suffix and full name; foreign rejected.
    api.emit("result", &json!({"ok": true})).await;
    api.emit("plugin.notes.updated", &json!({"n": 1})).await;
    api.emit("plugin.other.evil", &json!({})).await;
    api.emit("plugin.notes.*", &json!({})).await;
    api.emit("bad hook", &json!({})).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let recorded = events.lock().unwrap().clone();
    assert_eq!(recorded[0].name, "plugin.notes.result");
    assert_eq!(recorded[0].payload, json!({"ok": true}));
    assert_eq!(recorded[1].name, "plugin.notes.updated");
    let no_hooks = PluginApi::new("notes", pool.clone(), None);
    no_hooks.emit("result", &json!({})).await;

    // Null params and null context entries are handled; protected same-value
    // params are accepted; scalar bind types cover null/bool/real.
    let plain_api = PluginApi::from_descriptor(&descriptor, pool.clone(), None).unwrap();
    let null_ctx = TaskContext::new()
        .insert("chat_id", "!room:example.org")
        .insert("nullable", Value::Null);
    let ctx_api = plain_api.with_context(null_ctx);
    let rows = ctx_api
        .query(
            "SELECT :chat_id AS chat, :nullable AS n",
            &json!({"chat_id": "!room:example.org", "nullable": "x"}),
        )
        .await
        .unwrap();
    assert_eq!(rows[0]["chat"], "!room:example.org");
    assert_eq!(rows[0]["n"], "x");
    let rows = ctx_api
        .query("SELECT :chat_id AS chat", &Value::Null)
        .await
        .unwrap();
    assert_eq!(rows[0]["chat"], "!room:example.org");
    let rows = plain_api
        .query(
            "SELECT :a AS a, :b AS b, :c AS c",
            &json!({"a": null, "b": true, "c": 1.5}),
        )
        .await
        .unwrap();
    assert_eq!(rows[0]["a"], Value::Null);
    assert_eq!(rows[0]["b"], 1);
    assert_eq!(rows[0]["c"], 1.5);
    let rows = plain_api
        .query(
            "SELECT 1.5 AS realv, X'0102' AS blobv, NULL AS nullv, 'txt' AS txt",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(rows[0]["realv"], 1.5);
    assert_eq!(rows[0]["blobv"], "0102");
    assert_eq!(rows[0]["nullv"], Value::Null);
    assert_eq!(rows[0]["txt"], "txt");

    // Config errors are typed through ApiError::Config.
    std::fs::write(plugin_dir.join("config.yaml"), "defaults: [unclosed").unwrap();
    assert!(matches!(api.config_get().await, Err(ApiError::Config(_))));

    // Log line carries plugin=<name>.
    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    struct Guard(Arc<Mutex<Vec<u8>>>);
    impl Write for Guard {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    impl<'a> MakeWriter<'a> for Buffer {
        type Writer = Guard;
        fn make_writer(&'a self) -> Self::Writer {
            Guard(Arc::clone(&self.0))
        }
    }
    let buffer = Buffer::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(buffer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        api.log(tracing::Level::ERROR, "api error message");
        api.log(tracing::Level::WARN, "api warn message");
        api.log(tracing::Level::INFO, "api info message");
        api.log(tracing::Level::DEBUG, "api debug message");
        api.log(tracing::Level::TRACE, "api trace message");
    });
    let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    for level in ["ERROR", "WARN", "INFO", "DEBUG", "TRACE"] {
        assert!(output.contains(level), "{output}");
    }
    assert_eq!(output.matches("plugin=notes").count(), 5, "{output}");
    assert!(output.contains("api info message"), "{output}");

    // ai_enqueue without an attached AI queue is a typed configuration error
    // and writes no fake task row.
    let err = api
        .ai_enqueue(
            "summarize",
            &json!({"messages": []}),
            EnqueueOpts {
                priority: Some(1),
                ..EnqueueOpts::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::Config(_)), "{err:?}");
    assert!(matches!(
        api.ai_enqueue(" ", &json!({}), EnqueueOpts::default())
            .await,
        Err(ApiError::InvalidParams(_))
    ));
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_ai_tasks").await, 0);
    let opts: EnqueueOpts = serde_json::from_str(r#"{"priority":3,"model":"m"}"#).unwrap();
    assert_eq!(opts.priority, Some(3));
    assert_eq!(opts.model.as_deref(), Some("m"));
    assert_eq!(opts.project_id, None);

    // Optional stores behind Opt-in traits.
    struct DummyKv;
    #[async_trait]
    impl KvStore for DummyKv {
        async fn get(&self, _key: &str) -> Result<Option<Value>, ApiError> {
            Ok(Some(json!("v")))
        }
        async fn set(&self, _key: &str, _value: Value) -> Result<(), ApiError> {
            Ok(())
        }
    }
    struct DummyGraph;
    #[async_trait]
    impl GraphStore for DummyGraph {
        async fn neighbors(&self, _node: &str, _limit: usize) -> Result<Vec<Value>, ApiError> {
            Ok(vec![json!("n")])
        }
    }
    let with_stores = api
        .clone()
        .with_kv(Arc::new(DummyKv))
        .with_graph(Arc::new(DummyGraph));
    let kv = with_stores.kv().await.unwrap();
    assert_eq!(kv.get("k").await.unwrap(), Some(json!("v")));
    kv.set("k", json!("v")).await.unwrap();
    let graph = with_stores.graph().await.unwrap();
    assert_eq!(graph.neighbors("a", 1).await.unwrap(), vec![json!("n")]);

    // Loader integration returns an API handle and error helper works.
    let loader = PluginLoader::new(pool.clone(), None);
    let loaded = loader.plugin_api(&descriptor).unwrap();
    assert_eq!(loaded.plugin_name(), "notes");
    let error = ApiError::InvalidSchema {
        plugin: "p".into(),
        schema: "s".into(),
        message: "m".into(),
    };
    assert_eq!(error.schema_name(), Some("s"));
    let error = ApiError::UnknownSchema("x".into());
    assert_eq!(error.schema_name(), None);
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn plugin_loader_rejects_invalid_schemas_before_migrations() {
    let root = temp_dir("invalid-schema");
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    let config = AppConfig::default();
    let install_sql = format!("{MAIN_TABLE}\n{TRANSFORMS_TABLE}");

    let invalid_schemas: Vec<(&str, &str)> = vec![
        (
            "prefix.yaml",
            "table: foreign_items\non_conflict: error\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.summary\", type: text}\n",
        ),
        (
            "unknown_type.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.summary\", type: not_a_type}\n",
        ),
        (
            "unknown_transform.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.summary\", type: text, transform: nope}\n",
        ),
        (
            "bad_json_schema.yaml",
            "table: notes_items\nvalidation: {type: 123}\nmapping:\n  summary: {path: \"$.summary\", type: text}\n",
        ),
        (
            "missing_conflict.yaml",
            "table: notes_items\non_conflict: error\nconflict_key: [absent]\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.summary\", type: text}\n",
        ),
        (
            "upsert_no_key.yaml",
            "table: notes_items\non_conflict: upsert\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.summary\", type: text}\n",
        ),
        (
            "bad_column.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  'bad-name': {path: \"$.summary\", type: text}\n",
        ),
        (
            "bad_path.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"summary\", type: text}\n",
        ),
        (
            "bad_source.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {from: context, type: text}\n",
        ),
        (
            "bad_system.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {from: system, key: tomorrow, type: text}\n",
        ),
        (
            "bad_source_pair.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", from: context, type: text}\n",
        ),
        (
            "bad_key_pair.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", key: chat_id, type: text}\n",
        ),
        (
            "empty_mapping.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping: {}\n",
        ),
        (
            "empty_table.yaml",
            "table: not_declared\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text}\n",
        ),
        (
            "duplicate_conflict.yaml",
            "table: notes_items\non_conflict: error\nconflict_key: [summary, summary]\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text}\n",
        ),
        (
            "args_without_transform.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, args: 1}\n",
        ),
        (
            "no_args_transform.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: trunc}\n",
        ),
        (
            "bad_transform_type.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: 42}\n",
        ),
        (
            "bad_no_arg.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: \"to_lowercase:2\"}\n",
        ),
        (
            "zero_trunc.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: \"trunc:0\"}\n",
        ),
        (
            "no_default.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: default}\n",
        ),
        (
            "bad_mapping_map.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: {a: 1, b: 2}}\n",
        ),
        (
            "bad_mapping_name.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: {1: 1}}\n",
        ),
        (
            "bad_transform_options.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: {name: trunc, bogus: 1, other: 2}}\n",
        ),
        (
            "bad_transform_extra_key.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: {name: trunc, length: 5, bogus: 1}}\n",
        ),
        (
            "bad_noarg_transform_key.yaml",
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  summary: {path: \"$.s\", type: text, transform: {name: to_lowercase, foo: bar}}\n",
        ),
    ];

    for (file, schema) in &invalid_schemas {
        let dir = create_plugin(&root, "notes", &[(file, schema)], &install_sql, None);
        assert!(
            matches!(load_manifest(&dir), Err(PluginError::InvalidSchema { .. })),
            "expected InvalidSchema for {file}"
        );
        // Build a descriptor from a corrupted plugin to verify install refuses
        // the schema before running plugin DDL.
        std::fs::write(dir.join("schemas").join(file), schema).unwrap();
        let valid = create_plugin(&root, "probe", &[], "", None);
        let mut descriptor = load_manifest(&valid).unwrap();
        // Descriptor points to the invalid plugin directory with valid manifest.
        descriptor.root = dir.clone();
        descriptor.manifest.name = "notes".into();
        descriptor.manifest.tables = vec!["notes_items".into(), "notes_transforms".into()];
        let result = loader.install(&descriptor, &config).await;
        assert!(
            matches!(result, Err(PluginError::InvalidSchema { .. })),
            "expected install refusal for {file}: {result:?}"
        );
        assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM core_plugins").await, 0);
        assert_eq!(
            scalar(
                &pool,
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='notes_items'"
            )
            .await,
            0
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&valid).ok();
    }
    // Also reject malformed YAML before semantic validation (existing loader contract).
    let dir = create_plugin(
        &root,
        "yamlbad",
        &[("x.yaml", "table: [unclosed")],
        "",
        None,
    );
    assert!(matches!(
        load_manifest(&dir),
        Err(PluginError::Manifest { .. })
    ));
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn duplicate_policy_error_and_valid_install_work_end_to_end() {
    let root = temp_dir("install");
    let plugin_dir = notes_plugin(&root);
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    let info = loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();
    assert_eq!(info.name, "notes");
    let api = loader.plugin_api(&descriptor).unwrap().with_context(ctx());
    api.insert_mapped("summaries", "notes_items", &valid_summary())
        .await
        .unwrap();
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM notes_items").await, 1);
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn schema_edge_cases_and_loader_schema_file_errors() {
    // Valid edge configurations: ignore without conflict_key, upsert with
    // empty update set, transform map forms, aliases, system keys.
    let root = temp_dir("schema-edges");
    let schema = r#"table: edges_items
on_conflict: ignore
validation: {type: object}
mapping:
  a: {path: "$.a", type: string}
  b: {path: "$['b']", type: text, transform: {name: trunc, length: 2}}
  c: {path: "$.c[0]", type: text, transform: {default: fallback}}
  d: {path: "$.d", type: bigint, transform: parse_iso8601}
  e: {from: system, key: now_unix, type: integer}
  f: {from: system, key: now_unix_ms, type: bigint}
  g: {from: system, key: ulid, type: text}
  h: {from: context, key: missing_optional, type: text}
  i: {path: "$.i", type: bool}
  j: {path: "$.j", type: float}
  k: {path: "$.k", type: json}
"#;
    let dir = create_plugin(
        &root,
        "edges",
        &[
            ("a.yaml", schema),
            (
                "b.yaml",
                "table: edges_items\non_conflict: upsert\nconflict_key: [a]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
            ),
        ],
        "CREATE TABLE edges_items (a TEXT UNIQUE, b TEXT, c TEXT, d BIGINT, e INTEGER, f BIGINT, g TEXT, h TEXT, i BOOLEAN, j DOUBLE, k TEXT);",
        None,
    );
    let descriptor = load_manifest(&dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();
    let api = loader
        .plugin_api(&descriptor)
        .unwrap()
        .with_context(TaskContext::new());
    let model = json!({"a": "x", "b": "hello", "c": [null], "d": "2026-01-01T00:00:00Z", "i": true, "j": 2.5, "k": [1]});
    assert_eq!(
        api.insert_mapped("a", "edges_items", &model).await.unwrap(),
        InsertOutcome::Inserted
    );
    let DbPool::Sqlite(sqlite) = &pool else {
        unreachable!()
    };
    let row: (String, String, String, String, bool, f64, String) =
        sqlx::query_as("SELECT b, c, g, k, i, j, a FROM edges_items")
            .fetch_one(sqlite)
            .await
            .unwrap();
    assert_eq!(row.0, "he");
    assert_eq!(row.1, "fallback");
    assert!(row.2.len() == 26);
    assert_eq!(row.3, "[1]");
    assert!(row.4);
    assert_eq!(row.5, 2.5);
    assert_eq!(row.6, "x");

    // Ignore without conflict_key maps duplicate to Ignored on SQLite.
    let model2 = json!({"a": "x", "b": "world", "c": [null], "d": "2026-01-01T00:00:00Z", "i": true, "j": 2.5, "k": [1]});
    assert_eq!(
        api.insert_mapped("a", "edges_items", &model2)
            .await
            .unwrap(),
        InsertOutcome::Ignored
    );
    // Upsert with only conflict column takes DO NOTHING path and reports Upserted.
    assert_eq!(
        api.insert_mapped("b", "edges_items", &json!({"a": "x"}))
            .await
            .unwrap(),
        InsertOutcome::Upserted
    );

    // Schema edge: file name with no stem impossible; nested directories skipped.
    let nested = create_plugin(&root, "nested", &[], "", None);
    std::fs::create_dir_all(nested.join("schemas/sub")).unwrap();
    std::fs::write(
        nested.join("schemas/sub/ignored.yaml"),
        "not a schema: [unclosed",
    )
    .unwrap();
    // validate_plugin_files validates recursive YAML; malformed nested yaml is rejected.
    assert!(matches!(
        load_manifest(&nested),
        Err(PluginError::Manifest { .. })
    ));

    // Plugin with an empty schemas directory is fine.
    let empty = create_plugin(&root, "empty_schemas", &[], "", None);
    std::fs::create_dir_all(empty.join("schemas")).unwrap();
    assert!(load_manifest(&empty).is_ok());

    let _ = main_schema("error");
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn plugin_loader_api_enforces_manifest_whitelist_for_prefix_siblings() {
    let root = temp_dir("whitelist");
    let plugin_dir = notes_plugin(&root);
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    pool.execute("CREATE TABLE notes_evil_items (id TEXT)")
        .await
        .unwrap();
    pool.execute("CREATE TABLE ai_items (id TEXT)")
        .await
        .unwrap();
    pool.execute("CREATE TABLE ai_summarizer_items (id TEXT)")
        .await
        .unwrap();
    let loader = PluginLoader::new(pool.clone(), None);
    let api = loader.plugin_api(&descriptor).unwrap().with_context(ctx());
    assert!(
        api.query("SELECT COUNT(*) AS n FROM notes_items", &json!({}))
            .await
            .is_ok()
    );
    assert!(matches!(
        api.query("SELECT * FROM notes_evil_items", &json!({}))
            .await,
        Err(ApiError::TableNotAllowed { .. })
    ));
    // A plugin named `ai` with manifest table ai_items must not read
    // ai_summarizer_items just because both share `ai_` prefix.
    let ai_dir = create_plugin(&root, "ai", &[], "", None);
    let ai_descriptor = load_manifest(&ai_dir).unwrap();
    let ai_api = loader
        .plugin_api(&ai_descriptor)
        .unwrap()
        .with_context(ctx());
    assert!(
        ai_api
            .query("SELECT COUNT(*) AS n FROM ai_items", &json!({}))
            .await
            .is_ok()
    );
    assert!(matches!(
        ai_api
            .query("SELECT * FROM ai_summarizer_items", &json!({}))
            .await,
        Err(ApiError::TableNotAllowed { .. })
    ));
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn ignore_only_swallows_declared_conflict_key_on_sqlite() {
    let root = temp_dir("unique-ignore");
    let schema = r#"table: uniq_items
on_conflict: ignore
conflict_key: [email]
validation: {type: object}
mapping:
  id: {path: "$.id", type: text, required: true}
  email: {path: "$.email", type: text, required: true}
  slug: {path: "$.slug", type: text, required: true}
"#;
    let dir = create_plugin(
        &root,
        "uniq",
        &[("items.yaml", schema)],
        "CREATE TABLE uniq_items (id TEXT PRIMARY KEY, email TEXT UNIQUE, slug TEXT UNIQUE);",
        None,
    );
    let descriptor = load_manifest(&dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    let api = PluginApi::from_descriptor(&descriptor, pool.clone(), None).unwrap();
    assert_eq!(
        api.insert_mapped(
            "items",
            "uniq_items",
            &json!({"id": "1", "email": "a@example.org", "slug": "one"})
        )
        .await
        .unwrap(),
        InsertOutcome::Inserted
    );
    // Conflict on the declared conflict_key is ignored.
    assert_eq!(
        api.insert_mapped(
            "items",
            "uniq_items",
            &json!({"id": "2", "email": "a@example.org", "slug": "two"})
        )
        .await
        .unwrap(),
        InsertOutcome::Ignored
    );
    // Conflict on another UNIQUE constraint must surface as a DB error.
    let err = api
        .insert_mapped(
            "items",
            "uniq_items",
            &json!({"id": "3", "email": "b@example.org", "slug": "one"}),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::Db(_)), "{err:?}");
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM uniq_items").await, 1);
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn mapped_db_constraint_error_is_typed_and_rolls_back_own_transaction() {
    let root = temp_dir("db-error");
    let schema = "table: dberr_items\non_conflict: error\nvalidation: {type: object}\nmapping:\n  required_col: {path: \"$.x\", type: text}\n";
    let dir = create_plugin(
        &root,
        "dberr",
        &[("items.yaml", schema)],
        "CREATE TABLE dberr_items (required_col TEXT NOT NULL);",
        None,
    );
    let descriptor = load_manifest(&dir).unwrap();
    let pool = database(&root).await;
    install_descriptor(&pool, &descriptor).await;
    let api = PluginApi::from_descriptor(&descriptor, pool.clone(), None).unwrap();
    let err = api
        .insert_mapped("items", "dberr_items", &json!({}))
        .await
        .unwrap_err();
    assert!(matches!(err, ApiError::Db(_)), "{err:?}");
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM dberr_items").await, 0);
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

async fn external_backend_mapper_smoke(dialect: Dialect, env_name: &str) {
    let Ok(url) = std::env::var(env_name) else {
        eprintln!("skip plugin_mapper integration for {dialect:?}: {env_name} is not set");
        return;
    };
    if url.trim().is_empty() {
        eprintln!("skip plugin_mapper integration for {dialect:?}: {env_name} is empty");
        return;
    }
    let mut config = AppConfig::default();
    config.db.driver = match dialect {
        Dialect::Postgres => "postgres".into(),
        Dialect::MySql => "mysql".into(),
        Dialect::Sqlite => unreachable!(),
    };
    let section = DbUrlConfig {
        url_env: env_name.to_string(),
        pool: 2,
    };
    match dialect {
        Dialect::Postgres => config.db.postgres = Some(section),
        Dialect::MySql => config.db.mysql = Some(section),
        Dialect::Sqlite => unreachable!(),
    }
    let url_for_lookup = url.clone();
    let pool = db::init_with_env(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
        &|name| (name == env_name).then(|| url_for_lookup.clone()),
    )
    .await
    .unwrap_or_else(|error| panic!("{dialect:?} connect/migrate failed: {error}"));
    assert_eq!(pool.dialect(), dialect);
    let root = temp_dir("external");
    let id = new_ulid().to_lowercase();
    let name = format!("p{}", &id[..16]);
    let items = format!("{name}_items");
    let uniques = format!("{name}_uniques");
    let dir = root.join(&name);
    std::fs::create_dir_all(dir.join("migrations")).unwrap();
    std::fs::create_dir_all(dir.join("schemas")).unwrap();
    std::fs::write(
        dir.join("manifest.yaml"),
        format!("name: {name}\nversion: 1.0.0\ncore_version: \">=0.1.0, <2.0.0\"\ntables: [{items}, {uniques}]\n"),
    )
    .unwrap();
    std::fs::write(
        dir.join("migrations/install.sql"),
        format!(
            "CREATE TABLE {items} (\
                chat_id VARCHAR(128) NOT NULL,\n\
                window_start BIGINT NOT NULL,\n\
                summary TEXT NOT NULL,\n\
                topics TEXT,\n\
                model VARCHAR(128),\n\
                created_at VARCHAR(64),\n\
                UNIQUE(chat_id, window_start)\n\
            );\n\
            CREATE TABLE {uniques} (\n\
                id VARCHAR(64) PRIMARY KEY,\n\
                email VARCHAR(128) NOT NULL UNIQUE,\n\
                slug VARCHAR(128) NOT NULL UNIQUE\n\
            );"
        ),
    )
    .unwrap();
    let items_schema = |mode: &str, key_only: bool| {
        let mapping = if key_only {
            "  chat_id: {from: context, key: chat_id, type: text, required: true}\n  window_start: {from: context, key: window_start, type: bigint, required: true}\n"
        } else {
            "  summary: {path: \"$.summary\", type: text, required: true}\n  topics: {path: \"$.topics\", type: json, transform: json_encode}\n  chat_id: {from: context, key: chat_id, type: text, required: true}\n  window_start: {from: context, key: window_start, type: bigint, required: true}\n  model: {from: context, key: model, type: text}\n  created_at: {from: system, key: now_iso, type: text}\n"
        };
        format!(
            "table: {items}\non_conflict: {mode}\nconflict_key: [chat_id, window_start]\nvalidation: {{type: object}}\nmapping:\n{mapping}"
        )
    };
    std::fs::write(
        dir.join("schemas/upsert.yaml"),
        items_schema("upsert", false),
    )
    .unwrap();
    std::fs::write(
        dir.join("schemas/ignore.yaml"),
        items_schema("ignore", false),
    )
    .unwrap();
    std::fs::write(dir.join("schemas/error.yaml"), items_schema("error", false)).unwrap();
    std::fs::write(
        dir.join("schemas/key_only.yaml"),
        items_schema("upsert", true),
    )
    .unwrap();
    std::fs::write(
        dir.join("schemas/uniques.yaml"),
        format!(
            "table: {uniques}\non_conflict: ignore\nconflict_key: [email]\nvalidation: {{type: object}}\nmapping:\n  id: {{path: \"$.id\", type: text, required: true}}\n  email: {{path: \"$.email\", type: text, required: true}}\n  slug: {{path: \"$.slug\", type: text, required: true}}\n"
        ),
    )
    .unwrap();
    let descriptor = load_manifest(&dir).unwrap();
    let loader = PluginLoader::new(pool.clone(), None);
    loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();
    let ctx = |window: i64| {
        TaskContext::new()
            .insert("chat_id", "!room:example.org")
            .insert("project_id", "project_alpha")
            .insert("window_start", window)
            .insert("model", "test-model")
    };
    let api = loader.plugin_api(&descriptor).unwrap().with_context(ctx(1));
    assert_eq!(
        api.insert_mapped(
            "upsert",
            &items,
            &json!({"summary": "first", "topics": ["a"]})
        )
        .await
        .unwrap(),
        InsertOutcome::Upserted
    );
    assert_eq!(
        api.insert_mapped(
            "upsert",
            &items,
            &json!({"summary": "updated", "topics": ["b"]})
        )
        .await
        .unwrap(),
        InsertOutcome::Upserted
    );
    let rows = api
        .query(
            &format!(
                "SELECT summary, topics FROM {items} WHERE chat_id = :chat_id AND window_start = :window_start"
            ),
            &json!({"window_start": 1}),
        )
        .await
        .unwrap();
    assert_eq!(rows[0]["summary"], "updated");
    assert_eq!(rows[0]["topics"], "[\"b\"]");
    assert_eq!(
        api.insert_mapped("ignore", &items, &json!({"summary": "ignored"}))
            .await
            .unwrap(),
        InsertOutcome::Ignored
    );
    assert!(matches!(
        api.insert_mapped("error", &items, &json!({"summary": "conflict"}))
            .await,
        Err(ApiError::Conflict { .. })
    ));
    let api_second = api.with_context(ctx(2));
    assert_eq!(
        api_second
            .insert_mapped("ignore", &items, &json!({"summary": "second"}))
            .await
            .unwrap(),
        InsertOutcome::Inserted
    );
    // MySQL upsert with only conflict columns must be a no-op upsert, not a
    // duplicate-key error, matching SQLite/PostgreSQL DO NOTHING + Upserted.
    assert_eq!(
        api.insert_mapped("key_only", &items, &json!({}))
            .await
            .unwrap(),
        InsertOutcome::Upserted
    );
    let rows = api
        .query(
            &format!("SELECT COUNT(*) AS n FROM {items} WHERE chat_id = :chat_id"),
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(rows[0]["n"], 2);

    // insert_mapped_in_tx rolls back with caller transaction on PG/MySQL.
    match &pool {
        DbPool::Postgres(pg) => {
            let mut tx = pg.begin().await.unwrap();
            {
                let mut hook_tx = HookTx::Postgres(&mut tx);
                api_second
                    .insert_mapped_in_tx(
                        &mut hook_tx,
                        "upsert",
                        &items,
                        &json!({"summary": "rolled back"}),
                    )
                    .await
                    .unwrap();
            }
            tx.rollback().await.unwrap();
        }
        DbPool::MySql(my) => {
            let mut tx = my.begin().await.unwrap();
            {
                let mut hook_tx = HookTx::MySql(&mut tx);
                api_second
                    .insert_mapped_in_tx(
                        &mut hook_tx,
                        "upsert",
                        &items,
                        &json!({"summary": "rolled back"}),
                    )
                    .await
                    .unwrap();
            }
            tx.rollback().await.unwrap();
        }
        DbPool::Sqlite(_) => unreachable!(),
    }
    let third = api.with_context(ctx(50));
    let rows = third
        .query(
            &format!(
                "SELECT COUNT(*) AS n FROM {items} WHERE chat_id = :chat_id AND window_start = :window_start"
            ),
            &json!({"window_start": 50}),
        )
        .await
        .unwrap();
    assert_eq!(rows[0]["n"], 0);

    // Targeted ignore semantics: conflict on declared key ignored; other
    // unique constraint is Db error on PostgreSQL, broad Ignored on MySQL.
    let uniques_api = api.clone();
    assert_eq!(
        uniques_api
            .insert_mapped(
                "uniques",
                &uniques,
                &json!({"id": "1", "email": "a@example.org", "slug": "one"})
            )
            .await
            .unwrap(),
        InsertOutcome::Inserted
    );
    assert_eq!(
        uniques_api
            .insert_mapped(
                "uniques",
                &uniques,
                &json!({"id": "2", "email": "a@example.org", "slug": "two"})
            )
            .await
            .unwrap(),
        InsertOutcome::Ignored
    );
    let other = uniques_api
        .insert_mapped(
            "uniques",
            &uniques,
            &json!({"id": "3", "email": "b@example.org", "slug": "one"}),
        )
        .await;
    match dialect {
        Dialect::Postgres => assert!(matches!(other, Err(ApiError::Db(_))), "{other:?}"),
        Dialect::MySql => assert_eq!(other.unwrap(), InsertOutcome::Ignored),
        Dialect::Sqlite => unreachable!(),
    }

    // Row decoding for blob/JSON/numeric/text on PG/MySQL.
    let (decode_sql, expected_blob, expected_json) = match dialect {
        Dialect::Postgres => (
            r#"SELECT '\x0102'::bytea AS blobv, '{"a":1}'::jsonb AS jsonv, 7::bigint AS n, 1.5::double precision AS f, 'txt' AS s"#,
            "0102",
            json!({"a": 1}),
        ),
        Dialect::MySql => (
            r#"SELECT X'0102' AS blobv, JSON_OBJECT('a', 1) AS jsonv, 7 AS n, 1.5 AS f, 'txt' AS s"#,
            "0102",
            json!({"a": 1}),
        ),
        Dialect::Sqlite => unreachable!(),
    };
    let prepared = TemplateQuery::prepare(
        decode_sql,
        &json!({}),
        dialect,
        &QueryScope::for_plugin("unused"),
    )
    .unwrap();
    let decoded = prepared.execute(&pool).await.unwrap();
    assert_eq!(decoded[0]["blobv"], expected_blob);
    assert_eq!(decoded[0]["jsonv"], expected_json);
    assert_eq!(decoded[0]["n"], 7);
    assert_eq!(decoded[0]["f"], 1.5);
    assert_eq!(decoded[0]["s"], "txt");

    loader.uninstall(&descriptor, true).await.unwrap();
    pool.close().await;
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn postgres_mapper_smoke_env_gated() {
    external_backend_mapper_smoke(Dialect::Postgres, "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_mapper_smoke_env_gated() {
    external_backend_mapper_smoke(Dialect::MySql, "SEMEMORY_TEST_MYSQL_URL").await;
}
