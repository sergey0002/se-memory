//! Task 21 acceptance tests: backfill API/orchestrator, connector drivers,
//! checkpoints/watermarks, cron gap-filling, auth, pacing and idempotency.
//! SQLite only; no live Telegram/mautrix bridge is involved (FR-2.5 honest
//! limitation).

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tower::ServiceExt;

use se_memory_core::backfill::{
    BackfillBatchSink, BackfillConfig, BackfillOrchestrator, BackfillRequest, BatchInsertion,
    ConnectorDriver, CronSchedule, DriverConfig, DriverConfigError, DriverError, DriverMode,
    FixtureBackfillDriver, MautrixDriver, api_router, load_configured_drivers, run_cron_loop,
    store,
};
use se_memory_core::bootstrap::bootstrap;
use se_memory_core::config::AppConfig;
use se_memory_core::db::{self, DbPool};
use se_memory_core::ingest::NormalizedEvent;
use se_memory_core::new_ulid;
use se_memory_core::repo::{Chat, Repository, Source};

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-backfill-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create backfill test dir");
    dir
}

async fn fresh_pool(dir: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = dir.join("backfill.db").to_string_lossy().into_owned();
    db::init(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
    )
    .await
    .expect("init sqlite test db")
}

fn source(source_id: &str) -> Source {
    Source {
        source_id: source_id.into(),
        source_type: "matrix".into(),
        external_id: Some(format!("ext-{source_id}")),
        display_name: Some(format!("Source {source_id}")),
        avatar_sha256: None,
        config: None,
        created_at: "2026-12-17T00:00:00Z".into(),
        updated_at: "2026-12-17T00:00:00Z".into(),
    }
}

fn chat(
    chat_id: &str,
    source_id: &str,
    last_activity_ts: Option<i64>,
    cursor: Option<&str>,
) -> Chat {
    Chat {
        chat_id: chat_id.into(),
        source_id: source_id.into(),
        external_id: Some(chat_id.into()),
        chat_type: "group".into(),
        title: Some(format!("Chat {chat_id}")),
        topic: None,
        avatar_sha256: None,
        is_archived: false,
        last_activity_ts,
        backfill_cursor: cursor.map(str::to_owned),
        metadata: None,
        created_at: "2026-12-17T00:00:00Z".into(),
        updated_at: "2026-12-17T00:00:00Z".into(),
    }
}

async fn seed(
    pool: &DbPool,
    source_id: &str,
    chat_id: &str,
    last_ts: Option<i64>,
    cursor: Option<&str>,
) {
    let repo = Repository::new(pool);
    repo.upsert_source(&source(source_id)).await.unwrap();
    repo.upsert_chat(&chat(chat_id, source_id, last_ts, cursor))
        .await
        .unwrap();
}

fn event(event_id: &str, chat_id: &str, ts: i64, body: &str) -> Value {
    json!({
        "event_id": event_id,
        "room_id": chat_id,
        "sender": "@alice:localhost",
        "type": "m.room.message",
        "origin_server_ts": ts,
        "content": {"msgtype": "m.text", "body": body}
    })
}

fn config(pause_ms: u64) -> BackfillConfig {
    BackfillConfig {
        cron: None,
        batch_pause_ms: pause_ms,
    }
}

fn two_batch_driver(source_id: &str, chat_id: &str) -> FixtureBackfillDriver {
    FixtureBackfillDriver::new(source_id)
        .with_batch(
            "batch:1",
            vec![
                event("$e1", chat_id, 1000, "one"),
                event("$e2", chat_id, 2000, "two"),
            ],
        )
        .with_batch(
            "batch:2",
            vec![
                event("$e3", chat_id, 3000, "three"),
                event("$e4", chat_id, 4000, "four"),
            ],
        )
}

fn four_batch_driver(source_id: &str, chat_id: &str) -> FixtureBackfillDriver {
    FixtureBackfillDriver::new(source_id)
        .with_batch("batch:1", vec![event("$s1", chat_id, 100, "one")])
        .with_batch("batch:2", vec![event("$s2", chat_id, 200, "two")])
        .with_batch("batch:3", vec![event("$s3", chat_id, 300, "three")])
        .with_batch("batch:4", vec![event("$s4", chat_id, 400, "four")])
}

async fn json_body(response: axum::response::Response) -> Value {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    serde_json::from_slice(&bytes).expect("valid JSON body")
}

async fn chat_cursor(pool: &DbPool, chat_id: &str) -> Option<String> {
    Repository::new(pool)
        .get_chat(chat_id)
        .await
        .unwrap()
        .unwrap()
        .backfill_cursor
}

fn request_with_bearer(
    method: &str,
    uri: &str,
    token: Option<&str>,
) -> axum::http::request::Builder {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    builder
}

// (a) API/orchestrator run with fixture driver: messages in DB with
// provenance=backfill, job status/stats/cursor and permanent watermark.
#[tokio::test]
async fn api_backfill_runs_fixture_driver_and_reports_status_and_cursor() {
    let dir = temp_dir("api-run");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:api:localhost";
    seed(&pool, "src-api", chat_id, None, None).await;

    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator.register_driver(Arc::new(two_batch_driver("src-api", chat_id)));
    let app = api_router(orchestrator.clone(), "api-secret-token");

    let body = json!({"source_id": "src-api", "chat_id": chat_id, "from_ts": 0, "to_ts": 4000})
        .to_string();
    let created = app
        .clone()
        .oneshot(
            request_with_bearer("POST", "/api/v1/backfill", Some("api-secret-token"))
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    let created_json = json_body(created).await;
    let job_id = created_json["job_id"].as_str().unwrap().to_string();
    assert_eq!(created_json["status"], "queued");

    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);

    let done = app
        .clone()
        .oneshot(
            request_with_bearer(
                "GET",
                &format!("/api/v1/backfill/{job_id}"),
                Some("api-secret-token"),
            )
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(done.status(), StatusCode::OK);
    let done_json = json_body(done).await;
    assert_eq!(done_json["status"], "done");
    assert_eq!(done_json["cursor"], "batch:2");
    assert_eq!(done_json["stats"]["downloaded"], 4);
    assert_eq!(done_json["stats"]["skipped"], 0);
    assert_eq!(done_json["stats"]["errors"], 0);

    let total: i64 = pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap();
    let backfill: i64 = pool
        .fetch("SELECT COUNT(*) FROM messages WHERE provenance = 'backfill'")
        .await
        .unwrap();
    assert_eq!(total, 4);
    assert_eq!(backfill, 4);
    let stored_cursor = chat_cursor(&pool, chat_id).await;
    assert_eq!(stored_cursor.as_deref(), Some("4000"));

    // (e) MCP get_coverage reads the same store and exposes status/cursor/jobs.
    #[cfg(feature = "mcp")]
    {
        let coverage = se_memory_core::mcp::tools::get_coverage(
            &pool,
            se_memory_core::mcp::tools::GetCoverageParams {
                source_id: Some("src-api".into()),
                chat_id: None,
                project_id: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(coverage["status"]["done"], 1);
        assert_eq!(coverage["status"]["queued"], 0);
        assert_eq!(coverage["chats"][0]["cursor"], "4000");
        assert_eq!(coverage["jobs"][0]["id"], job_id);
        assert_eq!(coverage["jobs"][0]["status"], "done");
        assert_eq!(coverage["jobs"][0]["cursor"], "batch:2");
        assert_eq!(coverage["jobs"][0]["stats"]["downloaded"], 4);
    }

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// (b) Process "kill" mid-job + a fresh orchestrator/DB handle: restart
// recovery resumes from the persisted job cursor with no duplicate messages
// and only then advances the permanent chat watermark.
#[tokio::test]
async fn interrupted_job_resumes_from_cursor_after_restart_without_duplicates() {
    let dir = temp_dir("resume");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:resume:localhost";
    seed(&pool, "src-resume", chat_id, None, None).await;

    let orchestrator1 = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator1.register_driver(Arc::new(
        two_batch_driver("src-resume", chat_id).with_interrupt_after_batches(1),
    ));
    let job = orchestrator1
        .submit_job(BackfillRequest {
            source_id: "src-resume".into(),
            chat_id: Some(chat_id.into()),
            from_ts: 0,
            to_ts: 4000,
        })
        .await
        .unwrap();
    let error = orchestrator1.process_job(&job.job_id).await.unwrap_err();
    assert!(
        matches!(
            error,
            se_memory_core::backfill::BackfillError::Driver(DriverError::Interrupted(_))
        ),
        "unexpected error: {error:?}"
    );

    let interrupted = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
    assert_eq!(interrupted.status, "running");
    assert_eq!(interrupted.cursor.as_deref(), Some("batch:1"));
    assert_eq!(interrupted.parsed_stats().downloaded, 2);
    assert_eq!(
        pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap(),
        2
    );
    // Partial job must not move the permanent watermark.
    assert_eq!(chat_cursor(&pool, chat_id).await, None);

    orchestrator1.stop_drivers().await;
    drop(orchestrator1);
    pool.close().await;

    // New process-like instance on the same SQLite database.
    let reopened = fresh_pool(&dir).await;
    let orchestrator2 = Arc::new(BackfillOrchestrator::new(reopened.clone(), config(0)));
    orchestrator2.register_driver(Arc::new(two_batch_driver("src-resume", chat_id)));
    assert_eq!(orchestrator2.recover_on_start().await.unwrap(), 1);
    let requeued = store::get_job(&reopened, &job.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(requeued.status, "queued");
    assert_eq!(requeued.cursor.as_deref(), Some("batch:1"));
    assert_eq!(orchestrator2.process_all_queued().await.unwrap(), 1);

    let done = store::get_job(&reopened, &job.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(done.cursor.as_deref(), Some("batch:2"));
    assert_eq!(done.parsed_stats().downloaded, 4);
    assert_eq!(done.parsed_stats().skipped, 0);
    assert_eq!(done.parsed_stats().errors, 0);
    assert_eq!(
        reopened
            .fetch("SELECT COUNT(*) FROM messages")
            .await
            .unwrap(),
        4
    );
    assert_eq!(
        reopened
            .fetch("SELECT COUNT(DISTINCT event_id) FROM events")
            .await
            .unwrap(),
        4
    );
    assert_eq!(
        chat_cursor(&reopened, chat_id).await.as_deref(),
        Some("4000")
    );

    reopened.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// Failed job keeps cursor and does not corrupt the watermark; watermarks move
// only over contiguous completed ranges and never backwards.
#[tokio::test]
async fn failed_job_and_gap_ranges_do_not_corrupt_watermark() {
    let dir = temp_dir("failed");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:failed:localhost";
    seed(&pool, "src-failed", chat_id, Some(5000), Some("1000")).await;

    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator.register_driver(Arc::new(
        two_batch_driver("src-failed", chat_id).with_fail_after_batches(1),
    ));
    let job = orchestrator
        .submit_job(BackfillRequest {
            source_id: "src-failed".into(),
            chat_id: Some(chat_id.into()),
            from_ts: 1001,
            to_ts: 5000,
        })
        .await
        .unwrap();
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);

    let failed = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.cursor.as_deref(), Some("batch:1"));
    // Batch 1 has ts=1000 and ts=2000; only ts=2000 falls into 1001..=5000.
    assert_eq!(failed.parsed_stats().downloaded, 1);
    assert_eq!(failed.parsed_stats().errors, 1);
    assert!(failed.parsed_stats().last_error.is_some());
    assert_eq!(
        chat_cursor(&pool, chat_id).await.as_deref(),
        Some("1000"),
        "failed job must not move chats.backfill_cursor"
    );

    // Non-contiguous range (gap 2000..2999 skipped) must not advance.
    assert!(
        !store::advance_chat_watermark(&pool, chat_id, 3000, 4000)
            .await
            .unwrap()
    );
    assert_eq!(chat_cursor(&pool, chat_id).await.as_deref(), Some("1000"));
    // Contiguous range advances.
    assert!(
        store::advance_chat_watermark(&pool, chat_id, 1001, 2000)
            .await
            .unwrap()
    );
    assert_eq!(chat_cursor(&pool, chat_id).await.as_deref(), Some("2000"));
    // Never move backwards.
    assert!(
        !store::advance_chat_watermark(&pool, chat_id, 0, 1500)
            .await
            .unwrap()
    );
    assert_eq!(chat_cursor(&pool, chat_id).await.as_deref(), Some("2000"));

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// Watermark policy X-S7: without a numeric watermark only a range starting at 0
// establishes one; opaque cursors are preserved; cron then still sees gaps.
#[tokio::test]
async fn watermark_requires_zero_start_without_numeric_cursor_and_preserves_opaque() {
    let dir = temp_dir("wm-rules");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!wm1:localhost";
    seed(&pool, "src-wm", chat_id, Some(4000), None).await;

    // A completed job [3000..4000] must NOT invent a "4000" watermark while
    // 0..2999 was never exported.
    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator.register_driver(Arc::new(two_batch_driver("src-wm", chat_id)));
    let job = orchestrator
        .submit_job(BackfillRequest {
            source_id: "src-wm".into(),
            chat_id: Some(chat_id.into()),
            from_ts: 3000,
            to_ts: 4000,
        })
        .await
        .unwrap();
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let done = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(
        chat_cursor(&pool, chat_id).await,
        None,
        "non-contiguous first range must leave watermark unset"
    );

    // Cron sees the lagging chat and queues a catch-up from 0..last_activity_ts.
    let report = orchestrator
        .run_gap_fill_once(chrono::Utc::now())
        .await
        .unwrap();
    assert_eq!(report.created_jobs.len(), 1, "report={report:?}");
    let jobs = store::list_jobs(&pool, Some("src-wm"), Some(chat_id), None)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 2, "jobs={jobs:?}");
    let catch_up = jobs
        .iter()
        .find(|candidate| candidate.from_ts == Some(0) && candidate.to_ts == Some(4000))
        .expect("catch-up job from 0..4000 must be queued");
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let catch_up_done = store::get_job(&pool, &catch_up.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(catch_up_done.status, "done");
    assert_eq!(
        chat_cursor(&pool, chat_id).await.as_deref(),
        Some("4000"),
        "range starting at 0 may establish the watermark"
    );
    assert_eq!(
        pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap(),
        4
    );

    // None + from_ts=0 directly advances too.
    let zero_chat = "!wm2:localhost";
    seed(&pool, "src-wm", zero_chat, None, None).await;
    assert!(
        store::advance_chat_watermark(&pool, zero_chat, 0, 1000)
            .await
            .unwrap()
    );
    assert_eq!(chat_cursor(&pool, zero_chat).await.as_deref(), Some("1000"));

    // Opaque/non-numeric existing cursor is never overwritten silently.
    let opaque_chat = "!wm3:localhost";
    seed(&pool, "src-wm", opaque_chat, None, Some("opaque:abc")).await;
    assert!(
        !store::advance_chat_watermark(&pool, opaque_chat, 0, 1000)
            .await
            .unwrap()
    );
    assert_eq!(
        chat_cursor(&pool, opaque_chat).await.as_deref(),
        Some("opaque:abc")
    );

    // Existing numeric cursor: gaps are rejected, contiguous advances, no
    // backward moves.
    let numeric_chat = "!wm4:localhost";
    seed(&pool, "src-wm", numeric_chat, None, Some("1000")).await;
    assert!(
        !store::advance_chat_watermark(&pool, numeric_chat, 2000, 3000)
            .await
            .unwrap()
    );
    assert_eq!(
        chat_cursor(&pool, numeric_chat).await.as_deref(),
        Some("1000")
    );
    assert!(
        store::advance_chat_watermark(&pool, numeric_chat, 1001, 2000)
            .await
            .unwrap()
    );
    assert_eq!(
        chat_cursor(&pool, numeric_chat).await.as_deref(),
        Some("2000")
    );
    assert!(
        !store::advance_chat_watermark(&pool, numeric_chat, 0, 1500)
            .await
            .unwrap()
    );
    assert_eq!(
        chat_cursor(&pool, numeric_chat).await.as_deref(),
        Some("2000")
    );

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// Two concurrent workers/transactions must not claim the same queued job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_claim_hands_out_job_to_only_one_worker() {
    let dir = temp_dir("claim");
    let pool = fresh_pool(&dir).await;
    let job = store::insert_job(&pool, "src-claim", None, Some(0), Some(10))
        .await
        .unwrap();
    let (first, second) = tokio::join!(
        store::claim_next_queued(&pool),
        store::claim_next_queued(&pool)
    );
    let claimed: Vec<_> = [first.unwrap(), second.unwrap()]
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(
        claimed.len(),
        1,
        "exactly one worker must win the claim: {claimed:?}"
    );
    assert_eq!(claimed[0].job_id, job.job_id);
    assert_eq!(claimed[0].status, "running");
    let current = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
    assert_eq!(current.status, "running");

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// Graceful shutdown during an active multi-batch job: worker exits promptly,
// the job returns to queued with its cursor/stat preserved, and a later run
// resumes without duplicate events.
#[tokio::test]
async fn shutdown_mid_job_requeues_with_cursor_and_resumes_without_duplicates() {
    let dir = temp_dir("shutdown");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:shutdown:localhost";
    seed(&pool, "src-shutdown", chat_id, None, None).await;

    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(100)));
    orchestrator.register_driver(Arc::new(four_batch_driver("src-shutdown", chat_id)));
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(orchestrator.clone().run_worker(shutdown_rx));
    let job = orchestrator
        .submit_job(BackfillRequest {
            source_id: "src-shutdown".into(),
            chat_id: Some(chat_id.into()),
            from_ts: 0,
            to_ts: 400,
        })
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let current = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
        if current.status == "running" && current.cursor.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "job did not start and persist a cursor: {current:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let _ = shutdown_tx.send(true);
    let joined = tokio::time::timeout(Duration::from_secs(1), worker)
        .await
        .expect("worker did not stop promptly on shutdown");
    joined.expect("worker task panicked");

    let requeued = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
    assert_eq!(
        requeued.status, "queued",
        "active job must return to queued (not running/failed): {requeued:?}"
    );
    assert!(
        requeued.cursor.is_some(),
        "shutdown must preserve the saved job cursor"
    );
    assert_eq!(requeued.parsed_stats().errors, 0);

    let resumed = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    resumed.register_driver(Arc::new(four_batch_driver("src-shutdown", chat_id)));
    assert_eq!(resumed.recover_on_start().await.unwrap(), 0);
    assert_eq!(resumed.process_all_queued().await.unwrap(), 1);
    let done = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(done.cursor.as_deref(), Some("batch:4"));
    assert_eq!(done.parsed_stats().downloaded, 4);
    assert_eq!(done.parsed_stats().skipped, 0);
    assert_eq!(done.parsed_stats().errors, 0);
    assert_eq!(
        pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap(),
        4
    );
    assert_eq!(
        pool.fetch("SELECT COUNT(DISTINCT event_id) FROM events")
            .await
            .unwrap(),
        4
    );
    assert_eq!(chat_cursor(&pool, chat_id).await.as_deref(), Some("400"));

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// Cron gap-fill checks lagging chats for every registered driver, while the
// yesterday source-wide importer job remains limited to local-export sources.
#[tokio::test]
async fn cron_gap_fill_checks_chats_for_drivers_without_local_exports() {
    let dir = temp_dir("cron-nolocal");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:nolocal:localhost";
    seed(&pool, "src-nolocal", chat_id, Some(200), Some("100")).await;
    let driver = FixtureBackfillDriver::new("src-nolocal")
        .with_batch("batch:1", vec![event("$n1", chat_id, 200, "catchup")]);
    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator.register_driver(Arc::new(driver));

    let report = orchestrator
        .run_gap_fill_once(chrono::Utc::now())
        .await
        .unwrap();
    assert_eq!(
        report.created_jobs.len(),
        1,
        "only per-chat catch-up expected for non-importer source: {report:?}"
    );
    let jobs = store::list_jobs(&pool, Some("src-nolocal"), None, None)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].chat_id.as_deref(), Some(chat_id));
    assert_eq!(jobs[0].from_ts, Some(101));
    assert_eq!(jobs[0].to_ts, Some(200));

    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let done = store::get_job(&pool, &jobs[0].job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(chat_cursor(&pool, chat_id).await.as_deref(), Some("200"));
    assert_eq!(
        pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap(),
        1
    );

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// (c) Cron gap-fill with a short interval: queues an importer yesterday job
// for sources with local exports and a follow-up job for a chat whose cursor
// lags last_activity_ts, up to last_activity_ts; duplicate ticks are deduped.
#[tokio::test]
async fn cron_gap_fill_enqueues_followup_up_to_last_activity_and_dedups() {
    let dir = temp_dir("cron");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:cron:localhost";
    seed(&pool, "src-cron", chat_id, Some(5000), Some("1000")).await;

    let exports_dir = dir.join("exports");
    std::fs::create_dir_all(&exports_dir).unwrap();
    let driver = FixtureBackfillDriver::new("src-cron")
        .with_local_exports(&exports_dir)
        .with_batch(
            "batch:1",
            vec![
                event("$c1", chat_id, 1500, "before-gap"),
                event("$c2", chat_id, 3000, "in-gap-1"),
                event("$c3", chat_id, 5000, "in-gap-2"),
            ],
        );
    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator.register_driver(Arc::new(driver));

    let schedule = CronSchedule::parse("* * * * * *").expect("6-field cron with seconds");
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(orchestrator.clone().run_worker(shutdown_rx.clone()));
    let cron = tokio::spawn(run_cron_loop(orchestrator.clone(), schedule, shutdown_rx));

    let deadline = Instant::now() + Duration::from_secs(10);
    let followup_job = loop {
        let jobs = store::list_jobs(&pool, Some("src-cron"), Some(chat_id), None)
            .await
            .unwrap();
        if let Some(job) = jobs
            .iter()
            .find(|job| job.from_ts == Some(1001) && job.to_ts == Some(5000))
            && job.status == "done"
        {
            break job.clone();
        }
        assert!(
            Instant::now() < deadline,
            "cron did not enqueue/complete follow-up job; jobs={jobs:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(followup_job.source_id, "src-cron");
    assert_eq!(chat_cursor(&pool, chat_id).await.as_deref(), Some("5000"));

    let messages: i64 = pool
        .fetch("SELECT COUNT(*) FROM messages WHERE provenance = 'backfill'")
        .await
        .unwrap();
    assert_eq!(messages, 3, "only events inside the gap range are imported");

    let all_jobs = store::list_jobs(&pool, Some("src-cron"), None, None)
        .await
        .unwrap();
    assert!(
        all_jobs
            .iter()
            .any(|job| job.chat_id.is_none() && job.status == "done" && job.from_ts < job.to_ts),
        "yesterday importer job must be queued and processed: {all_jobs:?}"
    );

    // Next pass with the same ranges skips duplicates (restart/repeated tick safe).
    let report = orchestrator
        .run_gap_fill_once(chrono::Utc::now())
        .await
        .unwrap();
    assert!(report.created_jobs.is_empty(), "report={report:?}");
    // Yesterday's done job is skipped; the chat cursor has caught up to
    // last_activity_ts, so no further follow-up is needed either.
    assert!(report.skipped_duplicates >= 1, "report={report:?}");

    let _ = shutdown_tx.send(true);
    let (worker_result, cron_result) =
        tokio::time::timeout(Duration::from_secs(5), async { (worker.await, cron.await) })
            .await
            .expect("worker/cron did not stop after shutdown");
    assert!(
        worker_result.is_ok(),
        "worker task panicked: {worker_result:?}"
    );
    assert!(cron_result.is_ok(), "cron task panicked: {cron_result:?}");

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// (d) API auth (401 for missing/wrong bearer, 2xx for correct one), invalid
// body, and loopback/api_port binding from config/bootstrap.
#[tokio::test]
async fn api_auth_rejects_missing_and_wrong_bearer_and_binds_loopback_api_port() {
    let dir = temp_dir("auth");
    let pool = fresh_pool(&dir).await;
    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator.register_driver(Arc::new(two_batch_driver(
        "src-auth",
        "!room:auth:localhost",
    )));
    let app = api_router(orchestrator.clone(), "right-token");

    let body = json!({"source_id": "src-auth", "from_ts": 0, "to_ts": 1000}).to_string();
    let missing = app
        .clone()
        .oneshot(
            request_with_bearer("POST", "/api/v1/backfill", None)
                .header("content-type", "application/json")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(json_body(missing).await["error"], "unauthorized");

    let wrong = app
        .clone()
        .oneshot(
            request_with_bearer("POST", "/api/v1/backfill", Some("wrong-token"))
                .header("content-type", "application/json")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    let invalid = app
        .clone()
        .oneshot(
            request_with_bearer("POST", "/api/v1/backfill", Some("right-token"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"source_id": "src-auth", "from_ts": 100, "to_ts": 10}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let invalid_json = json_body(invalid).await;
    assert!(
        invalid_json["error"]
            .as_str()
            .unwrap_or("")
            .contains("from_ts must be less than or equal to to_ts"),
        "business validation error expected: {invalid_json}"
    );

    let negative = app
        .clone()
        .oneshot(
            request_with_bearer("POST", "/api/v1/backfill", Some("right-token"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"source_id": "src-auth", "from_ts": -1, "to_ts": 10}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(negative.status(), StatusCode::BAD_REQUEST);
    let negative_json = json_body(negative).await;
    assert!(
        negative_json["error"]
            .as_str()
            .unwrap_or("")
            .contains("non-negative"),
        "negative timestamp validation expected: {negative_json}"
    );

    let overflow = app
        .clone()
        .oneshot(
            request_with_bearer("POST", "/api/v1/backfill", Some("right-token"))
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"source_id":"src-auth","from_ts":0,"to_ts":999999999999999999999999999}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(overflow.status(), StatusCode::BAD_REQUEST);
    let overflow_json = json_body(overflow).await;
    assert!(
        overflow_json["error"]
            .as_str()
            .unwrap_or("")
            .contains("invalid backfill request body"),
        "overflowing JSON integer must be rejected as bad request: {overflow_json}"
    );

    let ok = app
        .clone()
        .oneshot(
            request_with_bearer("POST", "/api/v1/backfill", Some("right-token"))
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::ACCEPTED);
    let ok_json = json_body(ok).await;
    assert_eq!(ok_json["status"], "queued");
    assert!(ok_json["chat_id"].is_null());
    let job_id = ok_json["job_id"].as_str().unwrap().to_string();

    let alias = app
        .clone()
        .oneshot(
            request_with_bearer(
                "GET",
                &format!("/api/v1/backfill/status/{job_id}"),
                Some("right-token"),
            )
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(alias.status(), StatusCode::OK);
    assert_eq!(json_body(alias).await["job_id"], job_id);

    let unknown = app
        .clone()
        .oneshot(
            request_with_bearer("GET", "/api/v1/backfill/no-such-job", Some("right-token"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

    // Scalar fields are normalized (trim) on input before storage.
    let trimmed = app
        .clone()
        .oneshot(
            request_with_bearer("POST", "/api/v1/backfill", Some("right-token"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "source_id": "  src-auth  ",
                        "chat_id": "  !room:auth:localhost  ",
                        "from_ts": 0,
                        "to_ts": 1000
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trimmed.status(), StatusCode::ACCEPTED);
    let trimmed_json = json_body(trimmed).await;
    assert_eq!(trimmed_json["source_id"], "src-auth");
    assert_eq!(trimmed_json["chat_id"], "!room:auth:localhost");

    // Router also trims a directly supplied token; header bearer comparison
    // uses the normalized secret.
    let trimmed_token_app = api_router(orchestrator.clone(), "  right-token \n");
    let trimmed_token_resp = trimmed_token_app
        .oneshot(
            request_with_bearer("GET", "/api/v1/backfill", Some("right-token"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trimmed_token_resp.status(), StatusCode::OK);

    // Loopback/api_port wiring: bootstrap's bind + api_port accepts the router
    // and rejects unauthenticated requests, while accepting the bearer.
    let mut cfg = AppConfig::default();
    cfg.server.bind = "127.0.0.1".into();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    cfg.server.api_port = port;
    let info = bootstrap(&cfg).unwrap();
    assert!(info.bind.is_loopback());
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(info.bind, info.api_port))
        .await
        .expect("bind api_port on loopback");
    let local = listener.local_addr().unwrap();
    assert!(local.ip().is_loopback());
    assert_eq!(local.port(), info.api_port);
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let serve_app = api_router(orchestrator.clone(), "right-token");
    let task = tokio::spawn(async move {
        axum::serve(listener, serve_app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.wait_for(|value| *value).await;
            })
            .await
    });

    let unauth = raw_http(
        port,
        "GET /api/v1/backfill HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(unauth.starts_with("HTTP/1.1 401"), "response: {unauth}");
    let auth = raw_http(
        port,
        "GET /api/v1/backfill HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer right-token\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(auth.starts_with("HTTP/1.1 200"), "response: {auth}");
    let _ = shutdown_tx.send(true);
    let api_result = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("api server shutdown timed out");
    api_result
        .expect("api server task panicked")
        .expect("api server failed");

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

async fn raw_http(port: u16, request: &str) -> String {
    let request = request.to_string();
    tokio::task::spawn_blocking(move || {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    })
    .await
    .unwrap()
}

// (f) driver.yaml modes parsing/validation and honest errors.
struct NoopSink;

#[async_trait]
impl BackfillBatchSink for NoopSink {
    async fn write_batch(
        &self,
        _events: Vec<NormalizedEvent>,
        _next_cursor: Option<String>,
    ) -> Result<BatchInsertion, DriverError> {
        Ok(BatchInsertion::default())
    }

    async fn progress(&self, _message: &str) {}
}

struct RecordingSink {
    messages: Mutex<Vec<String>>,
}

impl RecordingSink {
    fn new() -> Self {
        Self {
            messages: Mutex::new(Vec::new()),
        }
    }

    fn joined(&self) -> String {
        self.messages
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .join("\n")
    }
}

#[async_trait]
impl BackfillBatchSink for RecordingSink {
    async fn write_batch(
        &self,
        _events: Vec<NormalizedEvent>,
        _next_cursor: Option<String>,
    ) -> Result<BatchInsertion, DriverError> {
        Ok(BatchInsertion::default())
    }

    async fn progress(&self, message: &str) {
        self.messages
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(message.to_string());
    }
}

#[tokio::test]
async fn driver_yaml_modes_parse_and_report_honest_errors() {
    for (text, expected) in [
        ("admin_api", DriverMode::AdminApi),
        ("command", DriverMode::Command),
        ("config_only", DriverMode::ConfigOnly),
    ] {
        assert_eq!(DriverMode::parse(text), Some(expected));
        assert_eq!(text.parse::<DriverMode>().unwrap(), expected);
        assert_eq!(expected.to_string(), text);
    }
    assert!("unknown_mode".parse::<DriverMode>().is_err());

    let config_only = DriverConfig::parse(
        "source_id: src-tg\nmode: config_only\nlimitation: set before first login\n",
    )
    .unwrap();
    assert_eq!(config_only.mode, DriverMode::ConfigOnly);
    let driver = MautrixDriver::new("src-tg", config_only).unwrap();
    let status = driver.start().await.unwrap();
    assert_eq!(status.mode, DriverMode::ConfigOnly);
    assert!(status.running);
    let range = se_memory_core::backfill::BackfillRange {
        job_id: "job".into(),
        source_id: "src-tg".into(),
        chat_id: None,
        from_ts: 0,
        to_ts: 1000,
        cursor: None,
    };
    let error = driver.backfill(range.clone(), &NoopSink).await.unwrap_err();
    match error {
        DriverError::UnsupportedMode { mode, message } => {
            assert_eq!(mode, DriverMode::ConfigOnly);
            assert!(message.contains("first login"), "{message}");
        }
        other => panic!("expected UnsupportedMode, got {other:?}"),
    }
    driver.stop().await.unwrap();

    let admin =
        DriverConfig::parse("mode: admin_api\nadmin_api:\n  url: http://127.0.0.1:1/backfill\n")
            .unwrap();
    assert_eq!(admin.mode, DriverMode::AdminApi);
    let admin_driver = MautrixDriver::new("src-admin", admin).unwrap();
    admin_driver.start().await.unwrap();
    let error = admin_driver
        .backfill(range.clone(), &NoopSink)
        .await
        .unwrap_err();
    assert!(matches!(error, DriverError::AdminApi(_)), "{error:?}");

    let command = DriverConfig::parse(
        "mode: command\ncommand:\n  program: definitely-missing-se-memory-command-xyz\n  args: ['{from_ts}']\n",
    )
    .unwrap();
    assert_eq!(command.mode, DriverMode::Command);
    let command_driver = MautrixDriver::new("src-command", command).unwrap();
    command_driver.start().await.unwrap();
    let error = command_driver
        .backfill(range.clone(), &NoopSink)
        .await
        .unwrap_err();
    assert!(matches!(error, DriverError::CommandFailed(_)), "{error:?}");

    // Validation errors.
    assert!(matches!(
        DriverConfig::parse("mode: admin_api\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: admin_api\nadmin_api: {url: 'ftp://x'}\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: admin_api\nadmin_api: {url: 'https://example/x'}\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse(
            "mode: admin_api\nadmin_api: {url: 'http://user:pass@127.0.0.1:1/x'}\n"
        ),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: admin_api\nadmin_api: {url: 'http://127.0.0.1:1/a b'}\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: admin_api\nadmin_api: {url: 'http://'}\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: command\ncommand: {program: ''}\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: command\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: config_only\nadmin_api: {url: 'http://127.0.0.1:1/x'}\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: config_only\ncommand: {program: sh}\n"),
        Err(DriverConfigError::Invalid(_))
    ));
    assert!(matches!(
        DriverConfig::parse("mode: magic\n"),
        Err(DriverConfigError::Parse(_))
    ));
    assert!(matches!(
        MautrixDriver::from_config(None, DriverConfig::parse("mode: config_only\n").unwrap()),
        Err(DriverConfigError::Invalid(_))
    ));
    let trimmed_url = DriverConfig::parse(
        "mode: admin_api\nadmin_api:\n  url: '  http://127.0.0.1:1/backfill  '\n",
    )
    .unwrap();
    assert_eq!(
        trimmed_url.admin_api.as_ref().unwrap().url,
        "http://127.0.0.1:1/backfill"
    );

    // Bundled connector directory: valid driver.yaml, mode config_only,
    // honest FR-2.5 limitation, no real bridge run implied.
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let bundled = root.join("matrix_connectors");
    let drivers = load_configured_drivers(&bundled).unwrap();
    assert_eq!(drivers.len(), 1);
    assert_eq!(drivers[0].source_id(), "telegram_main");
    assert_eq!(drivers[0].mode(), DriverMode::ConfigOnly);
    let bundled_config =
        DriverConfig::load_from_path(&bundled.join("telegram/driver.yaml")).unwrap();
    assert!(
        bundled_config
            .limitation_text()
            .unwrap_or_default()
            .contains("first login")
    );
    let err = drivers[0].backfill(range, &NoopSink).await.unwrap_err();
    match err {
        DriverError::UnsupportedMode { mode, message } => {
            assert_eq!(mode, DriverMode::ConfigOnly);
            assert!(message.contains("first login") || message.contains("импорт"));
        }
        other => panic!("expected UnsupportedMode, got {other:?}"),
    }
}

#[tokio::test]
async fn command_driver_drains_large_output_and_still_times_out() {
    let range = se_memory_core::backfill::BackfillRange {
        job_id: "job".into(),
        source_id: "src-verbose".into(),
        chat_id: None,
        from_ts: 0,
        to_ts: 1000,
        cursor: None,
    };
    let verbose = DriverConfig::parse(
        "mode: command\ncommand:\n  program: sh\n  args: ['-c', 'yes out | head -c 200000; yes err | head -c 80000 >&2', '{source_id}']\n  timeout_ms: 5000\n",
    )
    .unwrap();
    let verbose_driver = MautrixDriver::new("src-verbose", verbose).unwrap();
    verbose_driver.start().await.unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        verbose_driver.backfill(range.clone(), &NoopSink),
    )
    .await
    .expect("chatty command must not hang the test");
    assert!(
        result.is_ok(),
        "command printing >64KB to stdout/stderr must succeed, got {result:?}"
    );

    let slow = DriverConfig::parse(
        "mode: command\ncommand:\n  program: sh\n  args: ['-c', 'exec sleep 2', '{source_id}']\n  timeout_ms: 100\n",
    )
    .unwrap();
    let slow_driver = MautrixDriver::new("src-slow", slow).unwrap();
    slow_driver.start().await.unwrap();
    let started = Instant::now();
    let error = slow_driver.backfill(range, &NoopSink).await.unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "timeout must kill promptly, took {:?}",
        started.elapsed()
    );
    match error {
        DriverError::CommandFailed(message) => {
            assert!(message.contains("timed out"), "{message}");
        }
        other => panic!("expected CommandFailed timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn command_and_admin_diagnostics_redact_secrets_and_bound_output() {
    let range = se_memory_core::backfill::BackfillRange {
        job_id: "job".into(),
        source_id: "src-secret".into(),
        chat_id: None,
        from_ts: 0,
        to_ts: 1000,
        cursor: None,
    };
    let secret_command = DriverConfig::parse(
        "mode: command\ncommand:\n  program: sh\n  args: ['-c', 'echo Bearer super-secret-token-123 >&2; echo url=http://user:pass@host/x?token=secret-value >&2; yes x | head -c 20000 >&2; exit 3', '{source_id}']\n  timeout_ms: 5000\n",
    )
    .unwrap();
    let secret_driver = MautrixDriver::new("src-secret", secret_command).unwrap();
    secret_driver.start().await.unwrap();
    let error = secret_driver
        .backfill(range.clone(), &NoopSink)
        .await
        .unwrap_err();
    let message = match error {
        DriverError::CommandFailed(message) => message,
        other => panic!("expected CommandFailed, got {other:?}"),
    };
    for secret in ["super-secret-token-123", "secret-value", "user:pass"] {
        assert!(
            !message.contains(secret),
            "diagnostic leaked {secret}: {message}"
        );
    }
    assert!(message.contains("<redacted>"), "{message}");
    assert!(message.contains("http://host/x"), "{message}");
    assert!(
        message.chars().count() < 1000,
        "diagnostic is not bounded: {} chars",
        message.chars().count()
    );
    assert!(message.contains("truncated"), "{message}");

    // Admin API progress/status redact query strings (which may carry tokens).
    let admin = DriverConfig::parse(
        "mode: admin_api\nadmin_api:\n  url: http://127.0.0.1:1/backfill?token=query-secret\n",
    )
    .unwrap();
    assert_eq!(
        admin.admin_api.as_ref().unwrap().url,
        "http://127.0.0.1:1/backfill?token=query-secret"
    );
    let admin_driver = MautrixDriver::new("src-admin-log", admin).unwrap();
    admin_driver.start().await.unwrap();
    let status = admin_driver.status().await.unwrap();
    let detail = status.detail.unwrap_or_default();
    assert!(!detail.contains("query-secret"), "{detail}");
    assert!(detail.contains("http://127.0.0.1:1/backfill"), "{detail}");
    let sink = RecordingSink::new();
    let error = admin_driver.backfill(range, &sink).await.unwrap_err();
    assert!(matches!(error, DriverError::AdminApi(_)), "{error:?}");
    let logged = sink.joined();
    assert!(!logged.contains("query-secret"), "{logged}");
    assert!(logged.contains("http://127.0.0.1:1/backfill"), "{logged}");
}

#[tokio::test]
async fn failed_command_job_stats_redact_secrets_and_bound_length() {
    let dir = temp_dir("cmd-secret-stats");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:secret:localhost";
    seed(&pool, "src-cmd-fail", chat_id, None, None).await;
    let config_file = DriverConfig::parse(
        "mode: command\ncommand:\n  program: sh\n  args: ['-c', 'echo Bearer job-secret-token >&2; echo token=job-secret-value >&2; exit 5', '{source_id}']\n  timeout_ms: 5000\n",
    )
    .unwrap();
    let driver = MautrixDriver::new("src-cmd-fail", config_file).unwrap();
    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator.register_driver(Arc::new(driver));
    let job = orchestrator
        .submit_job(BackfillRequest {
            source_id: "src-cmd-fail".into(),
            chat_id: Some(chat_id.into()),
            from_ts: 0,
            to_ts: 100,
        })
        .await
        .unwrap();
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let failed = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
    assert_eq!(failed.status, "failed");
    let stats = failed.parsed_stats();
    assert_eq!(stats.errors, 1);
    let last_error = stats
        .last_error
        .as_deref()
        .expect("failed job must record last_error");
    for secret in ["job-secret-token", "job-secret-value"] {
        assert!(
            !last_error.contains(secret),
            "stats.last_error leaked {secret}: {last_error}"
        );
    }
    assert!(last_error.contains("<redacted>"), "{last_error}");
    assert!(
        stats.to_json().chars().count() < 1200,
        "stats JSON is not bounded: {}",
        stats.to_json()
    );

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// (g) batch_pause_ms per-batch pacing (short configurable pauses in tests).
#[tokio::test]
async fn batch_pause_ms_delays_only_between_batches() {
    let dir = temp_dir("pacing");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:pacing:localhost";
    seed(&pool, "src-pacing", chat_id, None, None).await;
    let driver = FixtureBackfillDriver::new("src-pacing")
        .with_batch("batch:1", vec![event("$p1", chat_id, 100, "one")])
        .with_batch("batch:2", vec![event("$p2", chat_id, 200, "two")])
        .with_batch("batch:3", vec![event("$p3", chat_id, 300, "three")]);
    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(25)));
    orchestrator.register_driver(Arc::new(driver));
    let job = orchestrator
        .submit_job(BackfillRequest {
            source_id: "src-pacing".into(),
            chat_id: Some(chat_id.into()),
            from_ts: 0,
            to_ts: 300,
        })
        .await
        .unwrap();
    let started = Instant::now();
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let elapsed = started.elapsed();
    // 3 batches => 2 pauses of 25 ms between batches (no pause before first).
    assert!(
        elapsed >= Duration::from_millis(40),
        "expected pacing delay, got {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "pacing too slow: {elapsed:?}"
    );
    let done = store::get_job(&pool, &job.job_id).await.unwrap().unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(done.cursor.as_deref(), Some("batch:3"));
    assert_eq!(done.parsed_stats().downloaded, 3);

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// (h) Re-running the same period is idempotent: no duplicate messages/events,
// duplicate input is counted as skipped, job completes and watermark stays.
#[tokio::test]
async fn rerun_same_period_is_idempotent() {
    let dir = temp_dir("idempotent");
    let pool = fresh_pool(&dir).await;
    let chat_id = "!room:idempotent:localhost";
    seed(&pool, "src-idem", chat_id, None, None).await;
    let orchestrator = Arc::new(BackfillOrchestrator::new(pool.clone(), config(0)));
    orchestrator.register_driver(Arc::new(two_batch_driver("src-idem", chat_id)));

    let request = BackfillRequest {
        source_id: "src-idem".into(),
        chat_id: Some(chat_id.into()),
        from_ts: 0,
        to_ts: 4000,
    };
    let first = orchestrator.submit_job(request.clone()).await.unwrap();
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let first_done = store::get_job(&pool, &first.job_id).await.unwrap().unwrap();
    assert_eq!(first_done.status, "done");
    assert_eq!(first_done.parsed_stats().downloaded, 4);
    assert_eq!(first_done.parsed_stats().skipped, 0);
    assert_eq!(
        pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap(),
        4
    );
    assert_eq!(pool.fetch("SELECT COUNT(*) FROM events").await.unwrap(), 4);
    assert_eq!(chat_cursor(&pool, chat_id).await.as_deref(), Some("4000"));

    let second = orchestrator.submit_job(request).await.unwrap();
    assert_eq!(orchestrator.process_all_queued().await.unwrap(), 1);
    let second_done = store::get_job(&pool, &second.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second_done.status, "done");
    assert_eq!(second_done.parsed_stats().downloaded, 4);
    assert_eq!(second_done.parsed_stats().skipped, 4);
    assert_eq!(second_done.parsed_stats().errors, 0);
    assert_eq!(
        pool.fetch("SELECT COUNT(*) FROM messages").await.unwrap(),
        4
    );
    assert_eq!(pool.fetch("SELECT COUNT(*) FROM events").await.unwrap(), 4);
    assert_eq!(chat_cursor(&pool, chat_id).await.as_deref(), Some("4000"));

    pool.close().await;
    std::fs::remove_dir_all(dir).ok();
}

// Fixture directory reader used by importer-style drivers (JSONL/JSON files).
#[test]
fn fixture_driver_reads_jsonl_directory_and_keeps_cursor_order() {
    let dir = temp_dir("fixture-dir");
    let chat_id = "!room:fixture:localhost";
    std::fs::write(
        dir.join("export.jsonl"),
        format!(
            "{}\n{}\n",
            event("$f1", chat_id, 10, "a"),
            event("$f2", chat_id, 20, "b")
        ),
    )
    .unwrap();
    let driver = FixtureBackfillDriver::from_fixture_dir("src-fixture", &dir, 1).unwrap();
    assert_eq!(driver.fixture_batches().len(), 2);
    assert_eq!(driver.fixture_batches()[0].cursor, "batch:1");
    assert_eq!(driver.fixture_batches()[1].cursor, "batch:2");
    assert!(driver.local_exports_dir().is_some());
    std::fs::remove_dir_all(dir).ok();
}
