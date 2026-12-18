use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use se_memory_core::config::AppConfig;
use se_memory_core::db::{self, DbPool};
use se_memory_core::new_ulid;
use se_memory_core::repo::{Appservice, Participant, Repository, Source};
use se_memory_core::sink::matrix_cs::router_with_files_dir;
use serde_json::{Value, json};
use tower::ServiceExt;

const TOKEN: &str = "hs-shim-test-appservice-token";

fn test_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "se-memory-hs-shim-{label}-{}",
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
            source_id: "matrix:hs-shim-test".into(),
            source_type: "matrix".into(),
            external_id: Some("hs-shim-test".into()),
            display_name: Some("shim test".into()),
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
            source_id: "matrix:hs-shim-test".into(),
            appservice_id: "bridge_test".into(),
            connector: "hs-shim-test".into(),
            sender_localpart: "bridge".into(),
            namespaces: json!({
                "users": [{"exclusive": true, "regex": "@alice:localhost"}],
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
        _ => unreachable!("HS-shim tests use SQLite"),
    }
}

fn authenticated_request(method: &str, uri: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {TOKEN}"))
        .body(body)
        .unwrap()
}

#[tokio::test]
async fn hs_shim_client_endpoints_and_matrix_fallback() {
    let dir = test_dir("routes");
    let pool = Arc::new(setup_pool(&dir).await);
    add_appservice(&pool).await;
    let app = router_with_files_dir(pool.clone(), "localhost", dir.join("data/files"));

    let versions = app
        .clone()
        .oneshot(
            Request::get("/_matrix/client/versions")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(versions.status(), StatusCode::OK);
    assert!(
        response_json(versions).await["versions"]
            .as_array()
            .unwrap()
            .contains(&json!("v1.11"))
    );

    let register = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/client/v3/register?kind=appservice",
            Body::from("{}"),
        ))
        .await
        .unwrap();
    assert_eq!(register.status(), StatusCode::OK);
    let register_body = response_json(register).await;
    assert_eq!(register_body["user_id"], "@bridge:localhost");
    assert_eq!(register_body["access_token"], TOKEN);

    let no_register_auth = app
        .clone()
        .oneshot(
            Request::post("/_matrix/client/v3/register?kind=appservice")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(no_register_auth.status(), StatusCode::UNAUTHORIZED);

    let bad_register_kind = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/client/v3/register?kind=guest",
            Body::from("{}"),
        ))
        .await
        .unwrap();
    assert_eq!(bad_register_kind.status(), StatusCode::BAD_REQUEST);
    let malformed_register = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/client/v3/register",
            Body::from("{"),
        ))
        .await
        .unwrap();
    assert_eq!(malformed_register.status(), StatusCode::BAD_REQUEST);

    let malformed_create = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/client/v3/createRoom",
            Body::from("{"),
        ))
        .await
        .unwrap();
    assert_eq!(malformed_create.status(), StatusCode::BAD_REQUEST);

    let created = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/client/v3/createRoom",
            Body::from(
                r#"{"name":"Shim test room","topic":"topic","room_alias_name":"shim-room"}"#,
            ),
        ))
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let room_id = response_json(created).await["room_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(room_id.starts_with('!'));
    assert!(room_id.ends_with(":localhost"));
    let stored_chat = Repository::new(&pool)
        .get_chat(&room_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_chat.title.as_deref(), Some("Shim test room"));
    assert!(
        stored_chat
            .metadata
            .as_deref()
            .unwrap()
            .contains("shim-room")
    );

    let joined = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/joined_rooms",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(
        response_json(joined).await["joined_rooms"],
        json!([room_id])
    );
    let empty_room = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/client/v3/createRoom",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(empty_room.status(), StatusCode::OK);
    let joined_unauthorized = app
        .clone()
        .oneshot(
            Request::get("/_matrix/client/v3/joined_rooms")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(joined_unauthorized.status(), StatusCode::UNAUTHORIZED);

    let sync = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/sync?timeout=0",
            Body::empty(),
        ))
        .await
        .unwrap();
    let sync_body = response_json(sync).await;
    assert!(sync_body["next_batch"].as_str().unwrap().starts_with("s_"));
    assert_eq!(sync_body["rooms"]["join"], json!({}));
    let sync_unauthorized = app
        .clone()
        .oneshot(
            Request::get("/_matrix/client/v3/sync")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sync_unauthorized.status(), StatusCode::UNAUTHORIZED);

    Repository::new(&pool)
        .upsert_participant(&Participant {
            participant_id: "@alice:localhost".into(),
            source_id: "matrix:hs-shim-test".into(),
            external_id: Some("@alice:localhost".into()),
            display_name: None,
            username: None,
            avatar_sha256: None,
            is_bot: false,
            metadata: None,
            created_at: "2026-12-16T00:00:00Z".into(),
            updated_at: "2026-12-16T00:00:00Z".into(),
        })
        .await
        .unwrap();
    let missing_profile = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/profile/%40alice%3Alocalhost",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(response_json(missing_profile).await, json!({}));
    let unknown_participant = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/profile/%40bridge%3Alocalhost",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(response_json(unknown_participant).await, json!({}));

    let put_profile = app
        .clone()
        .oneshot(authenticated_request(
            "PUT",
            "/_matrix/client/v3/profile/%40alice%3Alocalhost",
            Body::from(r#"{"displayname":"Alice Profile"}"#),
        ))
        .await
        .unwrap();
    assert_eq!(put_profile.status(), StatusCode::OK);
    let profile_put = app
        .clone()
        .oneshot(authenticated_request(
            "PUT",
            "/_matrix/client/v3/profile/%40alice%3Alocalhost/displayname",
            Body::from(r#"{"displayname":"Alice"}"#),
        ))
        .await
        .unwrap();
    assert_eq!(profile_put.status(), StatusCode::OK);
    let profile_get = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/profile/%40alice%3Alocalhost",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(response_json(profile_get).await["displayname"], "Alice");
    let displayname_get = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/profile/%40alice%3Alocalhost/displayname",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(response_json(displayname_get).await["displayname"], "Alice");
    let forbidden_profile = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/profile/%40mallory%3Alocalhost",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(forbidden_profile.status(), StatusCode::FORBIDDEN);
    let malformed_profile_put = app
        .clone()
        .oneshot(authenticated_request(
            "PUT",
            "/_matrix/client/v3/profile/%40alice%3Alocalhost/displayname",
            Body::from("{"),
        ))
        .await
        .unwrap();
    assert_eq!(malformed_profile_put.status(), StatusCode::BAD_REQUEST);

    let ping = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/client/v1/appservice/bridge_test/ping",
            Body::from("{}"),
        ))
        .await
        .unwrap();
    assert_eq!(response_json(ping).await["duration_ms"], 0);
    let ping_wrong_id = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/client/v1/appservice/not-the-bridge/ping",
            Body::from("{}"),
        ))
        .await
        .unwrap();
    assert_eq!(ping_wrong_id.status(), StatusCode::FORBIDDEN);

    let unknown = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/not-implemented?access_token=secret",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    assert_eq!(response_json(unknown).await["errcode"], "M_UNRECOGNIZED");

    let wrong_method = app
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/register",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(wrong_method.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        response_json(wrong_method).await["errcode"],
        "M_UNRECOGNIZED"
    );
}

#[tokio::test]
async fn media_upload_cas_dedup_download_and_auth_limits() {
    let dir = test_dir("media");
    let files_dir = dir.join("data/files");
    let pool = Arc::new(setup_pool(&dir).await);
    add_appservice(&pool).await;
    let app = router_with_files_dir(pool.clone(), "localhost", files_dir.clone());
    let bytes = b"small media payload";

    let unauthenticated = app
        .clone()
        .oneshot(
            Request::post("/_matrix/media/v3/upload")
                .header("content-type", "image/jpeg")
                .body(Body::from(bytes.as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
    let outside_namespace = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/_matrix/media/v3/upload?user_id=%40mallory%3Alocalhost")
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(bytes.as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(outside_namespace.status(), StatusCode::FORBIDDEN);

    let uploaded = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/_matrix/media/v3/upload?filename=photo.jpg")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("content-type", "image/jpeg")
                .body(Body::from(bytes.as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(uploaded.status(), StatusCode::OK);
    let mxc = response_json(uploaded).await["content_uri"]
        .as_str()
        .unwrap()
        .to_owned();
    let sha256 = mxc.rsplit('/').next().unwrap();
    assert_eq!(sha256, {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(bytes))
    });

    let repeated = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/_matrix/media/r0/upload?filename=second.jpg")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("content-type", "image/jpeg")
                .body(Body::from(bytes.as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(repeated.status(), StatusCode::OK);
    assert_eq!(response_json(repeated).await["content_uri"], mxc);
    assert_eq!(count(&pool, "files").await, 1);
    assert_eq!(count(&pool, "core_media_map").await, 1);

    let disk_path = files_dir
        .join(&sha256[0..2])
        .join(&sha256[2..4])
        .join(format!("{sha256}.bin"));
    assert_eq!(std::fs::read(&disk_path).unwrap(), bytes);

    // One uploaded file referenced by two messages: one CAS file row and one
    // physical file, but two attachment links after ingest.
    for txn in ["media-tx-1", "media-tx-2"] {
        let sent = app
            .clone()
            .oneshot(
                Request::put(format!(
                    "/_matrix/client/v3/rooms/!media:localhost/send/m.room.message/{txn}?user_id=@alice:localhost"
                ))
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::from(format!(
                    r#"{{"msgtype":"m.image","body":"photo.jpg","url":"{mxc}"}}"#
                )))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sent.status(), StatusCode::OK);
    }
    assert_eq!(count(&pool, "files").await, 1);
    assert_eq!(count(&pool, "attachments").await, 2);
    assert_eq!(count(&pool, "core_media_map").await, 1);
    assert!(disk_path.is_file());

    let downloaded = app
        .clone()
        .oneshot(
            Request::get(format!("/_matrix/media/v3/download/localhost/{sha256}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(downloaded.status(), StatusCode::OK);
    assert_eq!(
        downloaded.headers().get("content-type").unwrap(),
        "image/jpeg"
    );
    assert_eq!(
        to_bytes(downloaded.into_body(), usize::MAX)
            .await
            .unwrap()
            .as_ref(),
        bytes
    );

    let unknown = app
        .clone()
        .oneshot(
            Request::get(format!(
                "/_matrix/media/r0/download/localhost/{}",
                "e".repeat(64)
            ))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    assert_eq!(response_json(unknown).await["errcode"], "M_NOT_FOUND");
    let wrong_server = app
        .clone()
        .oneshot(
            Request::get(format!("/_matrix/media/v3/download/other.example/{sha256}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_server.status(), StatusCode::NOT_FOUND);
    let bad_media_id = app
        .clone()
        .oneshot(
            Request::get("/_matrix/media/v3/download/localhost/%2e%2e")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_media_id.status(), StatusCode::NOT_FOUND);

    let too_large = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/media/v3/upload",
            Body::from(vec![0u8; 20 * 1024 * 1024 + 1]),
        ))
        .await
        .unwrap();
    assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(response_json(too_large).await["errcode"], "M_TOO_LARGE");
    let stray_uploads = std::fs::read_dir(&files_dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(".upload-"))
        .count();
    assert_eq!(stray_uploads, 0);

    std::fs::remove_file(&disk_path).unwrap();
    let missing_object = app
        .oneshot(
            Request::get(format!("/_matrix/media/v3/download/localhost/{sha256}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_object.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn media_db_errors_cleanup_only_new_cas_objects() {
    let dir = test_dir("media-db-error");
    let files_dir = dir.join("data/files");
    let pool = Arc::new(setup_pool(&dir).await);
    add_appservice(&pool).await;
    let app = router_with_files_dir(pool.clone(), "localhost", files_dir.clone());

    let trigger_sql = "CREATE TRIGGER fail_files_insert BEFORE INSERT ON files BEGIN SELECT RAISE(ABORT, 'forced failure'); END";
    if let DbPool::Sqlite(sqlite) = pool.as_ref() {
        sqlx::query(trigger_sql).execute(sqlite).await.unwrap();
    }

    let new_payload = b"new content that must be cleaned up";
    let failed_upload = app
        .clone()
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/media/v3/upload",
            Body::from(new_payload.as_slice()),
        ))
        .await
        .unwrap();
    assert_eq!(failed_upload.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let new_sha = {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(new_payload))
    };
    let new_path = files_dir
        .join(&new_sha[0..2])
        .join(&new_sha[2..4])
        .join(format!("{new_sha}.bin"));
    assert!(!new_path.exists());

    let existing_payload = b"pre-existing deduplicated CAS object";
    let existing_sha = {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(existing_payload))
    };
    let existing_path = files_dir
        .join(&existing_sha[0..2])
        .join(&existing_sha[2..4])
        .join(format!("{existing_sha}.bin"));
    std::fs::create_dir_all(existing_path.parent().unwrap()).unwrap();
    std::fs::write(&existing_path, existing_payload).unwrap();

    let failed_dedup_upload = app
        .oneshot(authenticated_request(
            "POST",
            "/_matrix/media/v3/upload",
            Body::from(existing_payload.as_slice()),
        ))
        .await
        .unwrap();
    assert_eq!(
        failed_dedup_upload.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(std::fs::read(&existing_path).unwrap(), existing_payload);
}

#[tokio::test]
async fn download_with_invalid_media_rows_returns_matrix_404() {
    let dir = test_dir("media-corrupt-rows");
    let files_dir = dir.join("data/files");
    let pool = Arc::new(setup_pool(&dir).await);
    let app = router_with_files_dir(pool.clone(), "localhost", files_dir.clone());

    let request_sha = "a".repeat(64);
    let mismatched_sha = "f".repeat(64);
    let mismatch_mxc = format!("mxc://localhost/{request_sha}");
    let bad_disk_sha = "b".repeat(64);
    let bad_disk_mxc = format!("mxc://localhost/{bad_disk_sha}");
    let bad_sha_file = "not-a-sha";
    let bad_sha_mxc = format!("mxc://localhost/{}", "c".repeat(64));

    if let DbPool::Sqlite(sqlite) = pool.as_ref() {
        sqlx::query(
            "INSERT INTO files (sha256, disk_path, mime_type, size_bytes, created_at) VALUES (?, ?, 'image/png', 1, '2026-12-16T00:00:00Z')",
        )
        .bind(&mismatched_sha)
        .bind(format!("{}/{}", &mismatched_sha[0..2], "ff"))
        .execute(sqlite)
        .await
        .unwrap();
        sqlx::query("INSERT INTO core_media_map (mxc, sha256) VALUES (?, ?)")
            .bind(&mismatch_mxc)
            .bind(&mismatched_sha)
            .execute(sqlite)
            .await
            .unwrap();

        sqlx::query(
            "INSERT INTO files (sha256, disk_path, mime_type, size_bytes, created_at) VALUES (?, ?, 'image/png', 1, '2026-12-16T00:00:00Z')",
        )
        .bind(&bad_disk_sha)
        .bind("../escape.bin")
        .execute(sqlite)
        .await
        .unwrap();
        sqlx::query("INSERT INTO core_media_map (mxc, sha256) VALUES (?, ?)")
            .bind(&bad_disk_mxc)
            .bind(&bad_disk_sha)
            .execute(sqlite)
            .await
            .unwrap();

        sqlx::query(
            "INSERT INTO files (sha256, disk_path, mime_type, size_bytes, created_at) VALUES (?, ?, 'image/png', 1, '2026-12-16T00:00:00Z')",
        )
        .bind(bad_sha_file)
        .bind("cc/dd/not-a-sha.bin")
        .execute(sqlite)
        .await
        .unwrap();
        sqlx::query("INSERT INTO core_media_map (mxc, sha256) VALUES (?, ?)")
            .bind(&bad_sha_mxc)
            .bind(bad_sha_file)
            .execute(sqlite)
            .await
            .unwrap();
    }

    for media_id in [request_sha, bad_disk_sha, "c".repeat(64)] {
        let response = app
            .clone()
            .oneshot(
                Request::get(format!("/_matrix/media/v3/download/localhost/{media_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(response_json(response).await["errcode"], "M_NOT_FOUND");
    }
}

#[tokio::test]
async fn bridge_startup_contract_whoami_media_config_and_avatar() {
    let dir = test_dir("bridge-startup");
    let pool = Arc::new(setup_pool(&dir).await);
    add_appservice(&pool).await;
    let app = router_with_files_dir(pool.clone(), "localhost", dir.join("data/files"));

    // GET /account/whoami: bridgev2 calls this right after /register.
    let whoami_unauth = app
        .clone()
        .oneshot(
            Request::get("/_matrix/client/v3/account/whoami")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(whoami_unauth.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response_json(whoami_unauth).await["errcode"],
        "M_UNKNOWN_TOKEN"
    );

    let whoami_default = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/account/whoami",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(whoami_default.status(), StatusCode::OK);
    assert_eq!(
        response_json(whoami_default).await["user_id"],
        "@bridge:localhost"
    );

    let whoami_namespaced = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/account/whoami?user_id=%40alice%3Alocalhost",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(
        response_json(whoami_namespaced).await["user_id"],
        "@alice:localhost"
    );

    let whoami_forbidden = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/account/whoami?user_id=%40mallory%3Alocalhost",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(whoami_forbidden.status(), StatusCode::FORBIDDEN);

    // GET /_matrix/client/v1/media/config: m.upload.size advertises the shim limit.
    let media_config = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v1/media/config?user_id=%40bridge%3Alocalhost",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(media_config.status(), StatusCode::OK);
    assert_eq!(
        response_json(media_config).await["m.upload.size"],
        20 * 1024 * 1024
    );
    let media_config_unauth = app
        .clone()
        .oneshot(
            Request::get("/_matrix/client/v1/media/config")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(media_config_unauth.status(), StatusCode::UNAUTHORIZED);

    // avatar_url: GET reports no avatar (mxc:// media is not mirrored), PUT
    // accepts a string/null value for the bot profile without persisting it.
    let avatar_get = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/profile/%40bridge%3Alocalhost/avatar_url",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(avatar_get.status(), StatusCode::OK);
    assert_eq!(response_json(avatar_get).await, json!({}));
    let avatar_forbidden = app
        .clone()
        .oneshot(authenticated_request(
            "GET",
            "/_matrix/client/v3/profile/%40mallory%3Alocalhost/avatar_url",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(avatar_forbidden.status(), StatusCode::FORBIDDEN);
    let avatar_put = app
        .clone()
        .oneshot(authenticated_request(
            "PUT",
            "/_matrix/client/v3/profile/%40bridge%3Alocalhost/avatar_url",
            Body::from(r#"{"avatar_url":"mxc://localhost/abc"}"#),
        ))
        .await
        .unwrap();
    assert_eq!(avatar_put.status(), StatusCode::OK);
    let avatar_put_clear = app
        .clone()
        .oneshot(authenticated_request(
            "PUT",
            "/_matrix/client/v3/profile/%40bridge%3Alocalhost/avatar_url",
            Body::from(r#"{"avatar_url":null}"#),
        ))
        .await
        .unwrap();
    assert_eq!(avatar_put_clear.status(), StatusCode::OK);
    let avatar_put_bad_type = app
        .clone()
        .oneshot(authenticated_request(
            "PUT",
            "/_matrix/client/v3/profile/%40bridge%3Alocalhost/avatar_url",
            Body::from(r#"{"avatar_url":123}"#),
        ))
        .await
        .unwrap();
    assert_eq!(avatar_put_bad_type.status(), StatusCode::BAD_REQUEST);
    let avatar_put_bad_json = app
        .clone()
        .oneshot(authenticated_request(
            "PUT",
            "/_matrix/client/v3/profile/%40bridge%3Alocalhost/avatar_url",
            Body::from("{"),
        ))
        .await
        .unwrap();
    assert_eq!(avatar_put_bad_json.status(), StatusCode::BAD_REQUEST);
}
