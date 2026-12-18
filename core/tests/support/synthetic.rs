//! Reusable synthetic corpus generator for release hardening / performance
//! measurements (tasks 16, 20, 28). Included by integration tests with
//! `#[path = "support/synthetic.rs"] mod synthetic;`.

#![allow(dead_code)]

use std::path::Path;
use std::time::{Duration, Instant};

use se_memory_core::config::AppConfig;
use se_memory_core::db::{self, DbPool};
use se_memory_core::ingest::{Ingestor, NormalizedEvent};
use se_memory_core::repo::{Repository, Source};
use serde_json::json;

#[derive(Debug, Clone)]
pub struct SyntheticSpec {
    pub total: usize,
    pub chats: usize,
    pub senders: usize,
    pub batch_size: usize,
    pub prefix: String,
}

impl Default for SyntheticSpec {
    fn default() -> Self {
        Self {
            total: 10_000,
            chats: 20,
            senders: 100,
            batch_size: 200,
            prefix: "synthetic".to_string(),
        }
    }
}

pub fn synthetic_event(seq: usize, chats: usize, senders: usize, prefix: &str) -> NormalizedEvent {
    let chat = format!("!room-{}:localhost", seq % chats.max(1));
    let sender = format!("@user-{}:localhost", seq % senders.max(1));
    let body = format!("{prefix} message {seq} project alpha budget decision unique token-{seq}");
    let event = json!({
        "event_id": format!("$synth-{prefix}-{seq}"),
        "room_id": chat,
        "sender": sender,
        "type": "m.room.message",
        "origin_server_ts": 1_700_000_000_000i64 + seq as i64,
        "content": {"msgtype": "m.text", "body": body}
    });
    NormalizedEvent::from_matrix("matrix:synthetic", "live", event, None)
        .expect("synthetic event is valid")
}

pub fn synthetic_batch(spec: &SyntheticSpec, start: usize, len: usize) -> Vec<NormalizedEvent> {
    (start..start + len)
        .map(|seq| synthetic_event(seq, spec.chats, spec.senders, &spec.prefix))
        .collect()
}

pub async fn fresh_sqlite_pool(db_path: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.driver = "sqlite".into();
    config.db.sqlite.path = db_path.to_string_lossy().into_owned();
    db::init(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
    )
    .await
    .expect("init synthetic sqlite pool")
}

pub async fn upsert_synthetic_source(pool: &DbPool, source_id: &str) {
    let now = "2026-12-18T00:00:00Z".to_string();
    Repository::new(pool)
        .upsert_source(&Source {
            source_id: source_id.to_string(),
            source_type: "matrix".into(),
            external_id: Some(source_id.to_string()),
            display_name: Some("synthetic corpus".into()),
            avatar_sha256: None,
            config: None,
            created_at: now.clone(),
            updated_at: now,
        })
        .await
        .expect("upsert synthetic source");
}

pub struct SyntheticIngestResult {
    pub inserted: usize,
    pub elapsed: Duration,
}

pub async fn ingest_synthetic(
    pool: &DbPool,
    source_id: &str,
    provenance: &str,
    spec: &SyntheticSpec,
) -> SyntheticIngestResult {
    upsert_synthetic_source(pool, source_id).await;
    let batch_size = spec.batch_size.max(1);
    let mut inserted = 0usize;
    let started = Instant::now();
    let mut start = 0usize;
    while start < spec.total {
        let len = (spec.total - start).min(batch_size);
        let events = synthetic_batch(spec, start, len);
        let report = Ingestor::new(pool)
            .ingest(source_id, provenance, &events)
            .await
            .expect("synthetic ingest");
        inserted += report.inserted_events;
        start += len;
    }
    SyntheticIngestResult {
        inserted,
        elapsed: started.elapsed(),
    }
}
