use async_trait::async_trait;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use se_memory_core::config::AppConfig;
use se_memory_core::db::{self, DbPool};
use se_memory_core::new_ulid;
use se_memory_core::repo::{Appservice, Repository, Source};
use se_memory_core::sink::matrix_cs::{RegistryError, load_and_register, router};
use serde_json::{Value, json};
use tower::ServiceExt;

const TOKEN: &str = "cs-ingest-test-as-token";

fn test_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "se-memory-cs-ingest-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&path).expect("create isolated test directory");
    path
}

async fn setup_pool(dir: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
    db::init(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
    )
    .await
    .expect("initialize test database")
}

async fn add_appservice(pool: &DbPool) {
    let now = "2026-12-16T00:00:00Z".to_owned();
    let repository = Repository::new(pool);
    repository
        .upsert_source(&Source {
            source_id: "matrix:test".into(),
            source_type: "matrix".into(),
            external_id: Some("test".into()),
            display_name: Some("test connector".into()),
            avatar_sha256: None,
            config: None,
            created_at: now.clone(),
            updated_at: now.clone(),
        })
        .await
        .unwrap();
    repository
        .upsert_appservice(&Appservice {
            token_hash: token_hash(TOKEN),
            source_id: "matrix:test".into(),
            appservice_id: "test".into(),
            connector: "test".into(),
            sender_localpart: "bridge".into(),
            namespaces: json!({
                "users": [
                    {"exclusive": true, "regex": "@alice:localhost"}
                ],
                "aliases": [],
                "rooms": []
            })
            .to_string(),
            registered_at: now,
        })
        .await
        .unwrap();
}

fn token_hash(token: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(token.as_bytes()))
}

fn write_registration_file(path: &Path, contents: &str) {
    std::fs::write(path, contents).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

async fn response_json(response: axum::response::Response) -> Value {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response");
    serde_json::from_slice(&bytes).expect("valid response JSON")
}

async fn count(pool: &DbPool, table: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM {table}");
    match pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar(&sql).fetch_one(sqlite).await.unwrap(),
        _ => unreachable!("CS sink tests use SQLite"),
    }
}

#[tokio::test]
async fn cs_api_auth_send_idempotency_state_and_r0_alias() {
    let dir = test_dir("routes");
    let pool = Arc::new(setup_pool(&dir).await);
    add_appservice(&pool).await;
    let app = router(pool.clone(), "localhost");

    let missing = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/none")
                .body(Body::from(r#"{"msgtype":"m.text","body":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(response_json(missing).await["errcode"], "M_UNKNOWN_TOKEN");

    let malformed_unauthenticated = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/none")
                .body(Body::from("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(malformed_unauthenticated.status(), StatusCode::UNAUTHORIZED);

    let unknown = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/none")
                .header("authorization", "Bearer invalid")
                .body(Body::from(r#"{"msgtype":"m.text","body":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::UNAUTHORIZED);

    let forbidden = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/none?user_id=@mallory:localhost")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(r#"{"msgtype":"m.text","body":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
    assert_eq!(response_json(forbidden).await["errcode"], "M_FORBIDDEN");

    let duplicate_user_id = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/dup-query?user_id=@alice:localhost&user_id=@alice:localhost")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(r#"{"msgtype":"m.text","body":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(duplicate_user_id.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response_json(duplicate_user_id).await["errcode"],
        "M_INVALID_PARAM"
    );

    let transactions_endpoint = app
        .clone()
        .oneshot(
            Request::put("/_matrix/app/v1/transactions/tx")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(transactions_endpoint.status(), StatusCode::NOT_FOUND);

    let started = chrono::Utc::now().timestamp_millis();
    let first = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/tx-1?user_id=@alice:localhost")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(
                    r#"{"msgtype":"m.text","body":"the full message body, not truncated"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first_json = response_json(first).await;
    let event_id = first_json["event_id"].as_str().unwrap().to_owned();
    assert!(event_id.starts_with('$'));

    let message: (String, String, i64, String) = match &*pool {
        DbPool::Sqlite(sqlite) => sqlx::query_as(
            "SELECT sender_id, text_body, origin_server_ts, provenance FROM messages WHERE event_id = ?",
        )
        .bind(&event_id)
        .fetch_one(sqlite)
        .await
        .unwrap(),
        _ => unreachable!(),
    };
    assert_eq!(message.0, "@alice:localhost");
    assert_eq!(message.1, "the full message body, not truncated");
    assert!(message.2 >= started);
    assert_eq!(message.3, "live");

    let default_sender = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/tx-default")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(
                    r#"{"msgtype":"m.text","body":"default sender"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(default_sender.status(), StatusCode::OK);
    let default_id = response_json(default_sender).await["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let sender: String = match &*pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_scalar("SELECT sender_id FROM events WHERE event_id = ?")
                .bind(default_id)
                .fetch_one(sqlite)
                .await
                .unwrap()
        }
        _ => unreachable!(),
    };
    assert_eq!(sender, "@bridge:localhost");

    let retry = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/tx-1?user_id=@alice:localhost")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(r#"{"msgtype":"m.text","body":"different retry body"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry.status(), StatusCode::OK);
    assert_eq!(response_json(retry).await["event_id"], event_id);
    assert_eq!(count(&pool, "events").await, 2);
    assert_eq!(count(&pool, "messages").await, 2);

    let new_txn_same_body = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/tx-2?user_id=@alice:localhost")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(
                    r#"{"msgtype":"m.text","body":"the full message body, not truncated"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let second_event_id = response_json(new_txn_same_body).await["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(second_event_id, event_id);
    assert_eq!(count(&pool, "events").await, 3);
    assert_eq!(count(&pool, "messages").await, 3);

    let state = app
        .clone()
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/state/m.room.name")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(r#"{"name":"General"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(state.status(), StatusCode::OK);
    let state_json = response_json(state).await;
    let state_event_id = state_json["event_id"].as_str().unwrap();
    let state_fields: (String, String, String) = match &*pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_as("SELECT event_type, provenance, json FROM events WHERE event_id = ?")
                .bind(state_event_id)
                .fetch_one(sqlite)
                .await
                .unwrap()
        }
        _ => unreachable!(),
    };
    assert_eq!(state_fields.0, "m.room.name");
    assert_eq!(state_fields.1, "live");
    assert_eq!(
        serde_json::from_str::<Value>(&state_fields.2).unwrap()["state_key"],
        ""
    );

    let member_state = app
        .clone()
        .oneshot(
            Request::put(
                "/_matrix/client/v3/rooms/!room:localhost/state/m.room.member/@alice:localhost",
            )
            .header("authorization", format!("Bearer {TOKEN}"))
            .body(Body::from(r#"{"membership":"join"}"#))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(member_state.status(), StatusCode::OK);
    let member_event_id = response_json(member_state).await["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let member_json: String = match &*pool {
        DbPool::Sqlite(sqlite) => sqlx::query_scalar("SELECT json FROM events WHERE event_id = ?")
            .bind(member_event_id)
            .fetch_one(sqlite)
            .await
            .unwrap(),
        _ => unreachable!(),
    };
    assert_eq!(
        serde_json::from_str::<Value>(&member_json).unwrap()["state_key"],
        "@alice:localhost"
    );

    let legacy = app
        .oneshot(
            Request::put("/_matrix/client/r0/rooms/!room:localhost/send/m.room.message/legacy")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(r#"{"msgtype":"m.text","body":"legacy"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(legacy.status(), StatusCode::OK);

    drop(pool);
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn send_transaction_and_ingest_roll_back_together_on_pre_commit_failure() {
    use se_memory_core::ingest::{
        HookDispatcher, HookError, HookOutcome, HookTx, Ingestor, NormalizedEvent,
    };
    use se_memory_core::repo::SendTxn;

    struct RejectHook;

    #[async_trait]
    impl HookDispatcher for RejectHook {
        async fn pre_commit(
            &self,
            _tx: &mut HookTx<'_>,
            _events: &[NormalizedEvent],
        ) -> Result<HookOutcome, HookError> {
            Err(HookError::new("test rollback"))
        }

        async fn post_commit(&self, _events: &[NormalizedEvent]) {}
    }

    let dir = test_dir("rollback");
    let pool = setup_pool(&dir).await;
    add_appservice(&pool).await;
    let event = NormalizedEvent::from_matrix(
        "matrix:test",
        "live",
        json!({
            "event_id": "$rollback",
            "room_id": "!rollback:localhost",
            "sender": "@alice:localhost",
            "type": "m.room.message",
            "origin_server_ts": 100,
            "content": {"msgtype":"m.text","body":"must roll back"}
        }),
        None,
    )
    .unwrap();
    let send = SendTxn {
        token_hash: token_hash(TOKEN),
        user_id: "@alice:localhost".into(),
        room_id: "!rollback:localhost".into(),
        event_type: "m.room.message".into(),
        txn_id: "rollback".into(),
        event_id: Some("$rollback".into()),
    };
    assert!(
        Ingestor::with_hooks(&pool, RejectHook)
            .ingest_send("matrix:test", &event, &send)
            .await
            .is_err()
    );
    assert_eq!(count(&pool, "events").await, 0);
    assert_eq!(count(&pool, "messages").await, 0);
    assert_eq!(count(&pool, "core_send_txns").await, 0);
    drop(pool);
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn http_router_with_hooks_returns_500_and_rolls_back_batch() {
    use se_memory_core::ingest::{HookDispatcher, HookError, HookOutcome, HookTx, NormalizedEvent};
    use se_memory_core::sink::matrix_cs::router_with_hooks;

    #[derive(Clone, Copy)]
    struct RejectHttpHook;

    #[async_trait]
    impl HookDispatcher for RejectHttpHook {
        async fn pre_commit(
            &self,
            _tx: &mut HookTx<'_>,
            _events: &[NormalizedEvent],
        ) -> Result<HookOutcome, HookError> {
            Err(HookError::new("http hook rollback"))
        }

        async fn post_commit(&self, _events: &[NormalizedEvent]) {}
    }

    let dir = test_dir("http-hook");
    let pool = Arc::new(setup_pool(&dir).await);
    add_appservice(&pool).await;
    let app = router_with_hooks(pool.clone(), "localhost", RejectHttpHook);
    let response = app
        .oneshot(
            Request::put("/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/tx-hook?user_id=@alice:localhost")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(r#"{"msgtype":"m.text","body":"hook must roll back"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(response_json(response).await["errcode"], "M_UNKNOWN");
    assert_eq!(count(&pool, "events").await, 0);
    assert_eq!(count(&pool, "messages").await, 0);
    assert_eq!(count(&pool, "core_send_txns").await, 0);
    drop(pool);
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn registration_scan_uses_manifest_source_id_and_never_stores_plain_token() {
    let dir = test_dir("registration");
    let pool = setup_pool(&dir).await;
    assert_eq!(
        load_and_register(&pool, &dir.join("not-created"))
            .await
            .unwrap(),
        0
    );
    let connector_dir = dir.join("connectors").join("telegram");
    std::fs::create_dir_all(&connector_dir).unwrap();
    write_registration_file(
        &connector_dir.join("registration.yaml"),
        r#"
id: telegram-as
as_token: secret-registration-token
hs_token: secret-hs-token
sender_localpart: telegrambot
namespaces:
  users:
    - exclusive: true
      regex: "@telegram_.*:localhost"
  aliases: []
  rooms: []
"#,
    );
    std::fs::write(
        connector_dir.join("manifest.yaml"),
        "id: ignored-manifest-id\nsource_id: manifest-source-id\n",
    )
    .unwrap();
    let fallback_dir = dir.join("connectors").join("fallback");
    std::fs::create_dir_all(&fallback_dir).unwrap();
    write_registration_file(
        &fallback_dir.join("registration.yaml"),
        r#"
id: fallback-as
as_token: fallback-registration-token
sender_localpart: fallbackbot
namespaces:
  users:
    - exclusive: true
      regex: "@fallback_.*:localhost"
"#,
    );

    assert_eq!(
        load_and_register(&pool, &dir.join("connectors"))
            .await
            .unwrap(),
        2
    );
    let registration: (String, String, String, String, String, String, String) = match &pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_as("SELECT token_hash, source_id, appservice_id, connector, sender_localpart, namespaces, registered_at FROM core_appservices WHERE appservice_id = 'telegram-as'")
                .fetch_one(sqlite)
                .await
                .unwrap()
        }
        _ => unreachable!(),
    };
    assert_eq!(registration.0, token_hash("secret-registration-token"));
    assert_eq!(registration.1, "manifest-source-id");
    assert!(!registration.0.contains("secret-registration-token"));
    let persisted = [
        registration.0.as_str(),
        registration.1.as_str(),
        registration.2.as_str(),
        registration.3.as_str(),
        registration.4.as_str(),
        registration.5.as_str(),
        registration.6.as_str(),
    ]
    .join(" ");
    assert!(!persisted.contains("secret-registration-token"));
    assert!(!persisted.contains("secret-hs-token"));
    assert_eq!(
        Repository::new(&pool)
            .get_appservice_by_token_hash(&registration.0)
            .await
            .unwrap()
            .unwrap()
            .sender_localpart,
        "telegrambot"
    );
    assert_eq!(
        Repository::new(&pool)
            .get_appservice_by_token_hash(&token_hash("fallback-registration-token"))
            .await
            .unwrap()
            .unwrap()
            .source_id,
        "matrix:fallback-as"
    );

    // Re-scanning upserts instead of duplicating either registry row.
    assert_eq!(
        load_and_register(&pool, &dir.join("connectors"))
            .await
            .unwrap(),
        2
    );
    assert_eq!(count(&pool, "core_appservices").await, 2);
    assert_eq!(count(&pool, "sources").await, 2);
    drop(pool);
    std::fs::remove_dir_all(dir).ok();
}

fn write_registration(
    connectors_dir: &Path,
    connector: &str,
    id: &str,
    token: &str,
    sender_localpart: &str,
) -> PathBuf {
    let dir = connectors_dir.join(connector);
    std::fs::create_dir_all(&dir).unwrap();
    write_registration_file(
        &dir.join("registration.yaml"),
        &format!(
            "id: {id}\nas_token: {token}\nsender_localpart: {sender_localpart}\nnamespaces:\n  users:\n    - exclusive: true\n      regex: \"@{sender_localpart}_.*:localhost\"\n"
        ),
    );
    dir
}

#[tokio::test]
async fn rescan_rotates_as_token_hash() {
    let dir = test_dir("rotate-token");
    let connections = dir.join("connectors");
    let pool = setup_pool(&dir).await;
    write_registration(&connections, "bridge", "bridge-as", "old-token", "bridge");
    assert_eq!(load_and_register(&pool, &connections).await.unwrap(), 1);
    let repository = Repository::new(&pool);
    assert!(
        repository
            .get_appservice_by_token_hash(&token_hash("old-token"))
            .await
            .unwrap()
            .is_some()
    );

    write_registration(&connections, "bridge", "bridge-as", "new-token", "bridge");
    assert_eq!(load_and_register(&pool, &connections).await.unwrap(), 1);
    assert!(
        repository
            .get_appservice_by_token_hash(&token_hash("old-token"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repository
            .get_appservice_by_token_hash(&token_hash("new-token"))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(count(&pool, "core_appservices").await, 1);
    drop(pool);
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn rescan_removes_only_deleted_connector() {
    let dir = test_dir("remove-connector");
    let connections = dir.join("connectors");
    let pool = setup_pool(&dir).await;
    let first = write_registration(&connections, "first", "first-as", "first-token", "first");
    write_registration(
        &connections,
        "second",
        "second-as",
        "second-token",
        "second",
    );
    assert_eq!(load_and_register(&pool, &connections).await.unwrap(), 2);

    std::fs::remove_dir_all(&first).unwrap();
    assert_eq!(load_and_register(&pool, &connections).await.unwrap(), 1);
    let repository = Repository::new(&pool);
    assert!(
        repository
            .get_appservice_by_token_hash(&token_hash("first-token"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repository
            .get_appservice_by_token_hash(&token_hash("second-token"))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(count(&pool, "core_appservices").await, 1);
    drop(pool);
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn missing_connectors_dir_clears_registry_and_rejects_old_token() {
    let dir = test_dir("missing-connectors");
    let connections = dir.join("connectors");
    let pool = Arc::new(setup_pool(&dir).await);
    write_registration(&connections, "bridge", "bridge-as", TOKEN, "bridge");
    assert_eq!(load_and_register(&pool, &connections).await.unwrap(), 1);
    {
        let repository = Repository::new(&pool);
        assert!(
            repository
                .get_appservice_by_token_hash(&token_hash(TOKEN))
                .await
                .unwrap()
                .is_some()
        );
    }

    std::fs::remove_dir_all(&connections).unwrap();
    assert_eq!(load_and_register(&pool, &connections).await.unwrap(), 0);
    {
        let repository = Repository::new(&pool);
        assert!(
            repository
                .get_appservice_by_token_hash(&token_hash(TOKEN))
                .await
                .unwrap()
                .is_none()
        );
    }

    let app = router(pool.clone(), "localhost");
    let response = app
        .oneshot(
            Request::put(
                "/_matrix/client/v3/rooms/!room:localhost/send/m.room.message/after-remove",
            )
            .header("authorization", format!("Bearer {TOKEN}"))
            .body(Body::from(
                r#"{"msgtype":"m.text","body":"must be rejected"}"#,
            ))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(response_json(response).await["errcode"], "M_UNKNOWN_TOKEN");
    drop(pool);
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn invalid_second_registration_keeps_previous_registry_untouched() {
    let dir = test_dir("atomic-registry");
    let connections = dir.join("connectors");
    let pool = setup_pool(&dir).await;
    write_registration(&connections, "good", "good-as", "original-token", "good");
    assert_eq!(load_and_register(&pool, &connections).await.unwrap(), 1);

    // Stage a rotated valid registration first, then fail on a second
    // registration. Validation happens before the transaction, so neither the
    // original token removal nor the rotation should be visible.
    write_registration(&connections, "good", "good-as", "staged-token", "good");
    let broken = connections.join("zz-broken");
    std::fs::create_dir_all(&broken).unwrap();
    write_registration_file(
        &broken.join("registration.yaml"),
        "id: broken-as\nas_token: broken-token\nsender_localpart: broken\nnamespaces:\n  users:\n    - exclusive: true\n      regex: \"[\"\n",
    );

    let err = load_and_register(&pool, &connections).await.unwrap_err();
    assert!(matches!(err, RegistryError::InvalidRegistration(_)));
    let repository = Repository::new(&pool);
    assert!(
        repository
            .get_appservice_by_token_hash(&token_hash("original-token"))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        repository
            .get_appservice_by_token_hash(&token_hash("staged-token"))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(count(&pool, "core_appservices").await, 1);
    assert_eq!(count(&pool, "sources").await, 1);
    drop(pool);
    std::fs::remove_dir_all(dir).ok();
}
