#![cfg(feature = "mcp")]

//! Acceptance tests for task 16: project bindings/recalculation, project
//! filters in core MCP tools, `get_project_stats` (§13.2) and response budget.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use se_memory_core::config::{AppConfig, HooksConfig};
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler};
use se_memory_core::ingest::{HookError, HookTx};
use se_memory_core::mcp::tools::{
    self, GetChatInfoParams, GetContextParams, GetCoverageParams, GetMessagesParams,
    GetProjectStatsParams, GetThreadParams, ListChatsParams, ListParticipantsParams,
    ListSourcesParams, SearchMessagesParams,
};
use se_memory_core::new_ulid;
use se_memory_core::projects::ProjectRepository;
use se_memory_core::repo::{Chat, Event, Message, Participant, Repository, SearchProvider, Source};
use serde_json::{Value, json};

const SRC_TG: &str = "src-tg";
const SRC_IMPORT: &str = "src-import";
const PROJ1: &str = "proj-alpha";
const PROJ2: &str = "proj-beta";
const CHAT_TG: &str = "chat-tg";
const CHAT_IMPORT: &str = "chat-import";
const CHAT_OTHER: &str = "chat-other";
const CHAT_RECALC: &str = "chat-recalc";
const CHAT_HOOK: &str = "chat-hook";
const ALICE: &str = "alice";
const BOB: &str = "bob";
const IMPORTER: &str = "importer";
const NOW: &str = "2026-12-17T00:00:00Z";
/// Agreed M4 fixture budget for bounded context/message responses (bytes).
const RESPONSE_BUDGET_BYTES: usize = 16 * 1024;

struct Fixture {
    pool: DbPool,
    dir: PathBuf,
    hooks: HookEngine,
}

impl Fixture {
    async fn finish(self) {
        self.pool.close().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-mcp-projects-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create mcp projects test dir");
    dir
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

fn source(source_id: &str, source_type: &str, name: &str) -> Source {
    Source {
        source_id: source_id.into(),
        source_type: source_type.into(),
        external_id: Some(format!("ext-{source_id}")),
        display_name: Some(name.into()),
        avatar_sha256: None,
        config: None,
        created_at: NOW.into(),
        updated_at: NOW.into(),
    }
}

fn chat(chat_id: &str, source_id: &str, chat_type: &str, title: &str, last_ts: i64) -> Chat {
    Chat {
        chat_id: chat_id.into(),
        source_id: source_id.into(),
        external_id: Some(format!("ext-{chat_id}")),
        chat_type: chat_type.into(),
        title: Some(title.into()),
        topic: None,
        avatar_sha256: None,
        is_archived: false,
        last_activity_ts: Some(last_ts),
        backfill_cursor: None,
        metadata: None,
        created_at: NOW.into(),
        updated_at: NOW.into(),
    }
}

fn participant(participant_id: &str, source_id: &str, name: &str) -> Participant {
    Participant {
        participant_id: participant_id.into(),
        source_id: source_id.into(),
        external_id: Some(format!("@{participant_id}")),
        display_name: Some(name.into()),
        username: Some(participant_id.into()),
        avatar_sha256: None,
        is_bot: false,
        metadata: None,
        created_at: NOW.into(),
        updated_at: NOW.into(),
    }
}

fn message(
    event_id: &str,
    chat_id: &str,
    sender: &str,
    ts: i64,
    text: &str,
    is_deleted: bool,
) -> (Event, Message) {
    let event = Event {
        event_id: event_id.into(),
        chat_id: chat_id.into(),
        sender_id: Some(sender.into()),
        event_type: "m.room.message".into(),
        origin_server_ts: ts,
        received_at: NOW.into(),
        provenance: "import".into(),
        json: format!(r#"{{"type":"m.room.message","event_id":"{event_id}"}}"#),
    };
    let message = Message {
        event_id: event_id.into(),
        chat_id: chat_id.into(),
        sender_id: Some(sender.into()),
        origin_server_ts: ts,
        msg_type: "text".into(),
        text_body: Some(text.into()),
        reply_to_event_id: None,
        thread_root_id: None,
        is_edited: false,
        is_deleted,
        edit_ts: None,
        provenance: "import".into(),
        project_id: None,
        metadata: None,
    };
    (event, message)
}

async fn insert_message(
    repo: &Repository<'_>,
    event_id: &str,
    chat_id: &str,
    sender: &str,
    ts: i64,
    text: &str,
) {
    let (event, message) = message(event_id, chat_id, sender, ts, text, false);
    assert!(
        repo.insert_event_and_message(&event, &message)
            .await
            .unwrap()
    );
}

async fn insert_deleted_message(
    repo: &Repository<'_>,
    event_id: &str,
    chat_id: &str,
    sender: &str,
    ts: i64,
    text: &str,
) {
    let (event, message) = message(event_id, chat_id, sender, ts, text, true);
    assert!(
        repo.insert_event_and_message(&event, &message)
            .await
            .unwrap()
    );
}

#[allow(clippy::too_many_arguments)]
async fn insert_linked_message(
    repo: &Repository<'_>,
    event_id: &str,
    chat_id: &str,
    sender: &str,
    ts: i64,
    text: &str,
    reply_to: Option<&str>,
    thread_root: Option<&str>,
) {
    let (event, mut message) = message(event_id, chat_id, sender, ts, text, false);
    message.reply_to_event_id = reply_to.map(ToString::to_string);
    message.thread_root_id = thread_root.map(ToString::to_string);
    assert!(
        repo.insert_event_and_message(&event, &message)
            .await
            .unwrap()
    );
}

async fn make_fixture(label: &str) -> Fixture {
    let dir = temp_dir(label);
    let pool = fresh_pool(&dir).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let repo = Repository::new(&pool);

    repo.upsert_source(&source(SRC_TG, "matrix", "Telegram"))
        .await
        .unwrap();
    repo.upsert_source(&source(SRC_IMPORT, "import", "Imported history"))
        .await
        .unwrap();

    pool.execute(&format!(
        "INSERT INTO projects (project_id, name, status, metadata, created_at, updated_at) VALUES \
         ('{PROJ1}', 'Проект Альфа', 'active', NULL, '{NOW}', '{NOW}'), \
         ('{PROJ2}', 'Проект Бета', 'active', NULL, '{NOW}', '{NOW}')"
    ))
    .await
    .unwrap();

    repo.upsert_chat(&chat(CHAT_TG, SRC_TG, "group", "Общий чат", 3500))
        .await
        .unwrap();
    repo.upsert_chat(&chat(CHAT_IMPORT, SRC_IMPORT, "group", "Импорт чата", 2500))
        .await
        .unwrap();
    repo.upsert_chat(&chat(CHAT_OTHER, SRC_TG, "private", "Другой проект", 4000))
        .await
        .unwrap();
    repo.upsert_chat(&chat(CHAT_RECALC, SRC_TG, "group", "Пересчёт", 9000))
        .await
        .unwrap();
    repo.upsert_chat(&chat(CHAT_HOOK, SRC_TG, "group", "Хук", 9500))
        .await
        .unwrap();

    repo.upsert_participant(&participant(ALICE, SRC_TG, "Алиса"))
        .await
        .unwrap();
    repo.upsert_participant(&participant(BOB, SRC_TG, "Боб"))
        .await
        .unwrap();
    repo.upsert_participant(&participant(IMPORTER, SRC_IMPORT, "Импортёр"))
        .await
        .unwrap();

    pool.execute(&format!(
        "INSERT INTO chat_participants (chat_id, participant_id, role) VALUES \
         ('{CHAT_TG}', '{ALICE}', 'admin'), ('{CHAT_TG}', '{BOB}', 'member'), \
         ('{CHAT_IMPORT}', '{IMPORTER}', 'member'), ('{CHAT_IMPORT}', '{ALICE}', 'member'), \
         ('{CHAT_OTHER}', '{BOB}', 'member'), ('{CHAT_RECALC}', '{ALICE}', 'member'), \
         ('{CHAT_HOOK}', '{BOB}', 'member')"
    ))
    .await
    .unwrap();

    // TG chat + imported chat in the same project form one timeline.
    insert_message(&repo, "tg1", CHAT_TG, ALICE, 1000, "Привет").await;
    insert_deleted_message(&repo, "tg-deleted", CHAT_TG, ALICE, 1800, "удалённое").await;
    insert_message(&repo, "tg2", CHAT_TG, BOB, 2000, "мир").await;
    insert_message(&repo, "tg4", CHAT_TG, ALICE, 3500, "тест").await;
    insert_message(&repo, "imp1", CHAT_IMPORT, IMPORTER, 1500, "Импорт").await;
    insert_message(&repo, "imp2", CHAT_IMPORT, ALICE, 2500, "ещё").await;
    insert_message(&repo, "other1", CHAT_OTHER, BOB, 4000, "другой проект").await;
    insert_message(&repo, "recalc1", CHAT_RECALC, ALICE, 9000, "пересчёт").await;
    insert_message(&repo, "hook1", CHAT_HOOK, BOB, 9500, "хук").await;

    let projects = ProjectRepository::new(&pool);
    projects
        .assign_source(PROJ1, SRC_TG, Some(&hooks))
        .await
        .unwrap();
    projects
        .assign_source(PROJ1, SRC_IMPORT, Some(&hooks))
        .await
        .unwrap();
    projects
        .assign_source(PROJ2, SRC_TG, Some(&hooks))
        .await
        .unwrap();
    projects
        .assign_chat(PROJ1, CHAT_TG, "primary", Some(&hooks))
        .await
        .unwrap();
    projects
        .assign_chat(PROJ1, CHAT_IMPORT, "primary", Some(&hooks))
        .await
        .unwrap();
    projects
        .assign_chat(PROJ2, CHAT_OTHER, "primary", Some(&hooks))
        .await
        .unwrap();

    pool.execute(&format!(
        "INSERT INTO core_backfill_jobs \
         (job_id, source_id, chat_id, from_ts, to_ts, job_cursor, status, stats, created_at, updated_at) VALUES \
         ('job-p1-tg', '{SRC_TG}', '{CHAT_TG}', NULL, NULL, NULL, 'done', NULL, '{NOW}', '{NOW}'), \
         ('job-p1-import-source', '{SRC_IMPORT}', NULL, NULL, NULL, NULL, 'running', NULL, '{NOW}', '{NOW}'), \
         ('job-p2-other', '{SRC_TG}', '{CHAT_OTHER}', NULL, NULL, NULL, 'queued', NULL, '{NOW}', '{NOW}'), \
         ('job-p2-tg-source', '{SRC_TG}', NULL, NULL, NULL, NULL, 'paused', NULL, '{NOW}', '{NOW}')"
    ))
    .await
    .unwrap();

    Fixture { pool, dir, hooks }
}

fn message_ids(response: &Value) -> Vec<String> {
    response["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .map(|message| message["id"].as_str().unwrap().to_string())
        .collect()
}

async fn project_id_for_messages(pool: &DbPool, chat_id: &str, project_id: &str) -> i64 {
    let sql = if project_id.is_empty() {
        "SELECT COUNT(*) FROM messages WHERE chat_id = ? AND project_id IS NOT NULL"
    } else {
        "SELECT COUNT(*) FROM messages WHERE chat_id = ? AND project_id = ?"
    };
    match pool {
        DbPool::Sqlite(sqlite) => {
            if project_id.is_empty() {
                sqlx::query_scalar::<_, i64>(sql)
                    .bind(chat_id)
                    .fetch_one(sqlite)
                    .await
                    .unwrap()
            } else {
                sqlx::query_scalar::<_, i64>(sql)
                    .bind(chat_id)
                    .bind(project_id)
                    .fetch_one(sqlite)
                    .await
                    .unwrap()
            }
        }
        _ => unreachable!("test uses SQLite"),
    }
}

async fn count_chat_messages(pool: &DbPool, chat_id: &str) -> i64 {
    match pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM messages WHERE chat_id = ?")
                .bind(chat_id)
                .fetch_one(sqlite)
                .await
                .unwrap()
        }
        _ => unreachable!("test uses SQLite"),
    }
}

struct AssignmentObserver {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl InternalHandler for AssignmentObserver {
    async fn pre_commit(&self, _tx: &mut HookTx<'_>, _event: &HookEvent) -> Result<(), HookError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn single_and_multi_project_recalculation_and_project_assigned_hook() {
    let fixture = make_fixture("recalc").await;
    let pool = &fixture.pool;
    let projects = ProjectRepository::new(pool);

    let calls = Arc::new(AtomicUsize::new(0));
    fixture.hooks.register_internal(
        HookRegistration::new("observer", "project.assigned", HookPhase::PreCommit),
        AssignmentObserver {
            calls: calls.clone(),
        },
    );

    let recalc_messages = count_chat_messages(pool, CHAT_RECALC).await;
    assert_eq!(recalc_messages, 1);
    assert_eq!(project_id_for_messages(pool, CHAT_RECALC, "").await, 0);

    // First binding: one project => every chat message gets the fast-path id.
    projects
        .assign_chat(PROJ1, CHAT_RECALC, "primary", Some(&fixture.hooks))
        .await
        .unwrap();
    assert_eq!(
        project_id_for_messages(pool, CHAT_RECALC, PROJ1).await,
        recalc_messages
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Second binding: multi-project => all messages of the chat become NULL.
    projects
        .assign_chat(PROJ2, CHAT_RECALC, "secondary", Some(&fixture.hooks))
        .await
        .unwrap();
    assert_eq!(project_id_for_messages(pool, CHAT_RECALC, "").await, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    // Both projects still see the multi-project chat through project_chats.
    let in_p1 = tools::get_messages(
        pool,
        GetMessagesParams {
            project_id: Some(PROJ1.into()),
            chat_id: Some(CHAT_RECALC.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&in_p1), vec!["recalc1"]);
    let in_p2 = tools::get_messages(
        pool,
        GetMessagesParams {
            project_id: Some(PROJ2.into()),
            chat_id: Some(CHAT_RECALC.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&in_p2), vec!["recalc1"]);

    // Removing the extra binding restores the single remaining project.
    projects
        .unassign_chat(PROJ2, CHAT_RECALC, Some(&fixture.hooks))
        .await
        .unwrap();
    assert_eq!(
        project_id_for_messages(pool, CHAT_RECALC, PROJ1).await,
        recalc_messages
    );

    // Last unassign leaves NULL (no project).
    projects
        .unassign_chat(PROJ1, CHAT_RECALC, Some(&fixture.hooks))
        .await
        .unwrap();
    assert_eq!(project_id_for_messages(pool, CHAT_RECALC, "").await, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    // The hook event itself must trigger recalculation inside the caller TX
    // even when the binding was inserted directly via SQL.
    pool.execute(&format!(
        "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ('{PROJ1}', '{CHAT_HOOK}', 'primary', '{NOW}')"
    ))
    .await
    .unwrap();
    assert_eq!(project_id_for_messages(pool, CHAT_HOOK, "").await, 0);
    match pool {
        DbPool::Sqlite(sqlite) => {
            let mut tx = sqlite.begin().await.unwrap();
            {
                let mut hook_tx = HookTx::Sqlite(&mut tx);
                fixture
                    .hooks
                    .emit_pre_commit(
                        &mut hook_tx,
                        &[HookEvent::new(
                            "project.assigned",
                            json!({"project_id": PROJ1, "chat_id": CHAT_HOOK}),
                        )],
                    )
                    .await
                    .unwrap();
            }
            tx.commit().await.unwrap();
        }
        _ => unreachable!("test uses SQLite"),
    }
    assert_eq!(
        project_id_for_messages(pool, CHAT_HOOK, PROJ1).await,
        count_chat_messages(pool, CHAT_HOOK).await
    );
    assert_eq!(calls.load(Ordering::SeqCst), 5);

    // Source and participant bindings are also many-to-many and emit events.
    projects
        .assign_participant(PROJ1, ALICE, "member", Some(&fixture.hooks))
        .await
        .unwrap();
    projects
        .assign_participant(PROJ1, ALICE, "lead", Some(&fixture.hooks))
        .await
        .unwrap();
    projects
        .unassign_participant(PROJ1, ALICE, Some(&fixture.hooks))
        .await
        .unwrap();
    projects
        .unassign_source(PROJ2, SRC_TG, Some(&fixture.hooks))
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 9);

    fixture.finish().await;
}

#[tokio::test]
async fn project_filter_builds_unified_feed_and_applies_to_all_core_tools() {
    let fixture = make_fixture("filters").await;
    let pool = &fixture.pool;

    // Unified timeline from TG + import sources in project 1.
    let p1 = tools::get_messages(
        pool,
        GetMessagesParams {
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&p1), vec!["tg1", "imp1", "tg2", "imp2", "tg4"]);
    assert_eq!(p1["messages"][0]["chat"], CHAT_TG);
    assert_eq!(p1["messages"][1]["chat"], CHAT_IMPORT);

    // Another project only sees its own chat; unknown project is empty.
    let p2 = tools::get_messages(
        pool,
        GetMessagesParams {
            project_id: Some(PROJ2.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&p2), vec!["other1"]);
    let none = tools::get_messages(
        pool,
        GetMessagesParams {
            project_id: Some("missing-project".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(none["messages"].as_array().unwrap().is_empty());
    // No filter keeps previous behavior.
    let with_chat = tools::get_messages(
        pool,
        GetMessagesParams {
            chat_id: Some(CHAT_TG.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&with_chat), vec!["tg1", "tg2", "tg4"]);

    let chats = tools::list_chats(
        pool,
        ListChatsParams {
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let chat_ids: Vec<_> = chats["chats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|chat| chat["id"].as_str().unwrap())
        .collect();
    assert_eq!(chat_ids, vec![CHAT_TG, CHAT_IMPORT]);

    let sources = tools::list_sources(
        pool,
        ListSourcesParams {
            project_id: Some(PROJ1.into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(sources.as_array().unwrap().len(), 2);
    let sources_p2 = tools::list_sources(
        pool,
        ListSourcesParams {
            project_id: Some(PROJ2.into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(sources_p2.as_array().unwrap().len(), 1);
    assert_eq!(sources_p2[0]["id"], SRC_TG);

    // search_messages project filter (FTS + fallback both respect project).
    let hits = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "Привет".into(),
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(hits["hits"].as_array().unwrap().len(), 1);
    assert_eq!(hits["hits"][0]["id"], "tg1");
    let no_hits = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "Привет".into(),
            project_id: Some(PROJ2.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(no_hits["hits"].as_array().unwrap().is_empty());
    // Old SearchProvider::search project filter is multi-project aware too.
    let legacy = pool
        .search(
            "Привет",
            &se_memory_core::repo::MessageFilters {
                chat_id: None,
                project_id: Some(PROJ1.into()),
                limit: Some(10),
            },
        )
        .await
        .unwrap();
    assert_eq!(legacy.len(), 1);
    let legacy_empty = pool
        .search(
            "Привет",
            &se_memory_core::repo::MessageFilters {
                chat_id: None,
                project_id: Some(PROJ2.into()),
                limit: Some(10),
            },
        )
        .await
        .unwrap();
    assert!(legacy_empty.is_empty());

    // get_context / get_thread: project filter requires anchor chat membership.
    let ctx = tools::get_context(
        pool,
        GetContextParams {
            event_id: "tg1".into(),
            project_id: Some(PROJ1.into()),
            before: Some(1),
            after: Some(2),
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&ctx), vec!["tg1", "tg2", "tg4"]);
    assert!(
        tools::get_context(
            pool,
            GetContextParams {
                event_id: "tg1".into(),
                project_id: Some(PROJ2.into()),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert!(
        tools::get_thread(
            pool,
            GetThreadParams {
                event_id: "tg1".into(),
                project_id: Some(PROJ2.into()),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    let thread = tools::get_thread(
        pool,
        GetThreadParams {
            event_id: "tg1".into(),
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        thread["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["id"] == "tg1")
    );

    // list_participants / get_chat_info / get_coverage project filters.
    let participants = tools::list_participants(
        pool,
        ListParticipantsParams {
            chat_id: CHAT_TG.into(),
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(participants.as_array().unwrap().len(), 2);
    let participants_other = tools::list_participants(
        pool,
        ListParticipantsParams {
            chat_id: CHAT_TG.into(),
            project_id: Some(PROJ2.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(participants_other.as_array().unwrap().is_empty());

    let info = tools::get_chat_info(
        pool,
        GetChatInfoParams {
            chat_id: CHAT_TG.into(),
            project_id: Some(PROJ1.into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(info["id"], CHAT_TG);
    assert_eq!(info["projects"], json!([PROJ1]));
    assert!(
        tools::get_chat_info(
            pool,
            GetChatInfoParams {
                chat_id: CHAT_TG.into(),
                project_id: Some(PROJ2.into()),
            }
        )
        .await
        .is_err()
    );

    let coverage = tools::get_coverage(
        pool,
        GetCoverageParams {
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let coverage_chats: Vec<_> = coverage["chats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|chat| chat["id"].as_str().unwrap())
        .collect();
    assert_eq!(coverage_chats, vec![CHAT_IMPORT, CHAT_TG]);
    let coverage_jobs: Vec<_> = coverage["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|job| job["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        coverage_jobs,
        vec!["job-p1-import-source", "job-p1-tg", "job-p2-tg-source"]
    );
    assert_eq!(coverage["status"]["running"], 1);
    assert_eq!(coverage["status"]["done"], 1);

    let coverage_p2 = tools::get_coverage(
        pool,
        GetCoverageParams {
            project_id: Some(PROJ2.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let coverage_p2_jobs: Vec<_> = coverage_p2["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|job| job["id"].as_str().unwrap())
        .collect();
    assert_eq!(coverage_p2_jobs, vec!["job-p2-other", "job-p2-tg-source"]);
    assert_eq!(coverage_p2["status"]["queued"], 1);
    assert_eq!(coverage_p2["status"]["running"], 0);
    assert!(
        !coverage_p2["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|job| job["id"] == "job-p1-import-source")
    );

    fixture.finish().await;
}

#[tokio::test]
async fn project_stats_match_manual_sql_with_chars_deleted_and_date_filters() {
    let fixture = make_fixture("stats").await;
    let pool = &fixture.pool;

    let stats = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: PROJ1.into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(stats["project_id"], PROJ1);
    // Non-ASCII characters: "Привет"(6) + "мир"(3) + "тест"(4) +
    // "Импорт"(6) + "ещё"(3) = 22 chars, not 42 UTF-8 bytes.
    assert_eq!(stats["totals"]["messages"], 5);
    assert_eq!(stats["totals"]["chars"], 22);
    assert_eq!(stats["totals"]["first_ts"], 1000);
    assert_eq!(stats["totals"]["last_ts"], 3500);

    let participants = stats["participants"].as_array().unwrap();
    assert_eq!(participants.len(), 3);
    assert_eq!(participants[0]["id"], ALICE);
    assert_eq!(participants[0]["name"], "Алиса");
    assert_eq!(participants[0]["messages"], 3);
    assert_eq!(participants[0]["chars"], 13);
    assert_eq!(participants[0]["first_ts"], 1000);
    assert_eq!(participants[0]["last_ts"], 3500);
    // Additive knowledge_extractor contribution fields are present and zero
    // without the plugin/tables (task 27).
    assert_eq!(participants[0]["facts"], 0);
    assert_eq!(participants[0]["decisions"], 0);
    assert_eq!(participants[0]["tasks"], 0);
    assert_eq!(participants[1]["id"], BOB);
    assert_eq!(participants[1]["messages"], 1);
    assert_eq!(participants[1]["chars"], 3);
    assert_eq!(participants[2]["id"], IMPORTER);
    assert_eq!(participants[2]["messages"], 1);
    assert_eq!(participants[2]["chars"], 6);
    assert!(!stats.to_string().contains("tg-deleted"));

    let top_chats = stats["top_chats"].as_array().unwrap();
    assert_eq!(top_chats.len(), 2);
    assert_eq!(top_chats[0]["id"], CHAT_TG);
    assert_eq!(top_chats[0]["source"], SRC_TG);
    assert_eq!(top_chats[0]["messages"], 3);
    assert_eq!(top_chats[0]["chars"], 13);
    assert_eq!(top_chats[0]["first_ts"], 1000);
    assert_eq!(top_chats[0]["last_ts"], 3500);
    assert_eq!(top_chats[1]["id"], CHAT_IMPORT);
    assert_eq!(top_chats[1]["source"], SRC_IMPORT);
    assert_eq!(top_chats[1]["messages"], 2);
    assert_eq!(top_chats[1]["chars"], 9);

    // Manual SQL cross-check on the same fixture (SQLite LENGTH = chars).
    match pool {
        DbPool::Sqlite(sqlite) => {
            let (messages, chars, first_ts, last_ts): (i64, i64, i64, i64) = sqlx::query_as(
                "SELECT COUNT(*), COALESCE(SUM(LENGTH(m.text_body)), 0), \
                            MIN(m.origin_server_ts), MAX(m.origin_server_ts) \
                     FROM messages m JOIN project_chats pc ON pc.chat_id = m.chat_id \
                     WHERE pc.project_id = ? AND NOT m.is_deleted",
            )
            .bind(PROJ1)
            .fetch_one(sqlite)
            .await
            .unwrap();
            assert_eq!(stats["totals"]["messages"], messages);
            assert_eq!(stats["totals"]["chars"], chars);
            assert_eq!(stats["totals"]["first_ts"], first_ts);
            assert_eq!(stats["totals"]["last_ts"], last_ts);
            let manual_participants: Vec<(String, i64, i64, i64, i64)> = sqlx::query_as(
                "SELECT p.participant_id, COUNT(*), COALESCE(SUM(LENGTH(m.text_body)), 0), \
                        MIN(m.origin_server_ts), MAX(m.origin_server_ts) \
                 FROM messages m \
                 JOIN project_chats pc ON pc.chat_id = m.chat_id \
                 JOIN participants p ON p.participant_id = m.sender_id \
                 WHERE pc.project_id = ? AND NOT m.is_deleted \
                 GROUP BY p.participant_id ORDER BY COUNT(*) DESC, p.participant_id ASC",
            )
            .bind(PROJ1)
            .fetch_all(sqlite)
            .await
            .unwrap();
            assert_eq!(participants.len(), manual_participants.len());
            for (participant, manual) in participants.iter().zip(manual_participants) {
                assert_eq!(participant["id"], manual.0);
                assert_eq!(participant["messages"], manual.1);
                assert_eq!(participant["chars"], manual.2);
                assert_eq!(participant["first_ts"], manual.3);
                assert_eq!(participant["last_ts"], manual.4);
            }
        }
        _ => unreachable!("test uses SQLite"),
    }

    // Inclusive date filter [1600, 2600]: tg2 (2000) + imp2 (2500), deleted
    // excluded, tg1/imp1/tg4 outside range.
    let ranged = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: PROJ1.into(),
            from: Some(1600),
            to: Some(2600),
        },
    )
    .await
    .unwrap();
    assert_eq!(ranged["totals"]["messages"], 2);
    assert_eq!(ranged["totals"]["chars"], 6);
    assert_eq!(ranged["totals"]["first_ts"], 2000);
    assert_eq!(ranged["totals"]["last_ts"], 2500);
    let ranged_participants = ranged["participants"].as_array().unwrap();
    assert_eq!(ranged_participants.len(), 2);
    assert_eq!(ranged_participants[0]["id"], ALICE);
    assert_eq!(ranged_participants[0]["messages"], 1);
    assert_eq!(ranged_participants[0]["chars"], 3);
    assert_eq!(ranged_participants[1]["id"], BOB);
    let ranged_chats = ranged["top_chats"].as_array().unwrap();
    assert_eq!(ranged_chats.len(), 2);
    assert_eq!(ranged_chats[0]["id"], CHAT_IMPORT);
    assert_eq!(ranged_chats[1]["id"], CHAT_TG);

    // Inclusive exact boundaries: from == to selects only that timestamp.
    let at_lower = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: PROJ1.into(),
            from: Some(1000),
            to: Some(1000),
        },
    )
    .await
    .unwrap();
    assert_eq!(at_lower["totals"]["messages"], 1);
    assert_eq!(at_lower["totals"]["chars"], 6);
    assert_eq!(at_lower["totals"]["first_ts"], 1000);
    assert_eq!(at_lower["totals"]["last_ts"], 1000);
    let at_upper = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: PROJ1.into(),
            from: Some(3500),
            to: Some(3500),
        },
    )
    .await
    .unwrap();
    assert_eq!(at_upper["totals"]["messages"], 1);
    assert_eq!(at_upper["totals"]["chars"], 4);
    assert_eq!(at_upper["totals"]["first_ts"], 3500);
    assert_eq!(at_upper["totals"]["last_ts"], 3500);
    // Empty range (from > to) yields zero totals/NULL bounds and empty arrays.
    let inverted = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: PROJ1.into(),
            from: Some(3000),
            to: Some(1000),
        },
    )
    .await
    .unwrap();
    assert_eq!(inverted["totals"]["messages"], 0);
    assert_eq!(inverted["totals"]["chars"], 0);
    assert!(inverted["totals"]["first_ts"].is_null());
    assert!(inverted["totals"]["last_ts"].is_null());
    assert!(inverted["participants"].as_array().unwrap().is_empty());
    assert!(inverted["top_chats"].as_array().unwrap().is_empty());

    // Project 2 stats only contain its own chat.
    let p2 = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: PROJ2.into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(p2["totals"]["messages"], 1);
    assert_eq!(p2["top_chats"].as_array().unwrap()[0]["id"], CHAT_OTHER);

    // Empty/missing project yields zero totals and empty arrays.
    let missing = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: "missing-project".into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(missing["totals"]["messages"], 0);
    assert_eq!(missing["totals"]["chars"], 0);
    assert!(missing["participants"].as_array().unwrap().is_empty());
    assert!(missing["top_chats"].as_array().unwrap().is_empty());

    // Multi-project chat counts in both linked projects (explicit semantics).
    let projects = ProjectRepository::new(pool);
    projects
        .assign_chat(PROJ2, CHAT_TG, "secondary", Some(&fixture.hooks))
        .await
        .unwrap();
    let p1_after = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: PROJ1.into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    let p2_after = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: PROJ2.into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(p1_after["totals"]["messages"], 5);
    assert_eq!(p2_after["totals"]["messages"], 4);
    assert_eq!(project_id_for_messages(pool, CHAT_TG, "").await, 0);

    fixture.finish().await;
}

#[tokio::test]
async fn project_stats_top_chats_caps_at_ten_by_activity() {
    let fixture = make_fixture("topchats").await;
    let pool = &fixture.pool;
    let repo = Repository::new(pool);
    let project = "proj-top";
    pool.execute(&format!(
        "INSERT INTO projects (project_id, name, status, metadata, created_at, updated_at) VALUES ('{project}', 'Top chats', 'active', NULL, '{NOW}', '{NOW}')"
    ))
    .await
    .unwrap();
    let projects = ProjectRepository::new(pool);
    for index in 0..12 {
        let chat_id = format!("topchat-{index:02}");
        repo.upsert_chat(&chat(
            &chat_id,
            SRC_TG,
            "group",
            &format!("Top chat {index}"),
            1000 + index as i64,
        ))
        .await
        .unwrap();
        projects
            .assign_chat(project, &chat_id, "primary", Some(&fixture.hooks))
            .await
            .unwrap();
        insert_message(
            &repo,
            &format!("top-event-{index:02}"),
            &chat_id,
            ALICE,
            1000 + index as i64,
            "x",
        )
        .await;
    }
    // One extra message makes topchat-00 the clear leader.
    insert_message(&repo, "top-event-extra", "topchat-00", ALICE, 2000, "y").await;

    let stats = tools::get_project_stats(
        pool,
        GetProjectStatsParams {
            project_id: project.into(),
            from: None,
            to: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(stats["totals"]["messages"], 13);
    let top_chats = stats["top_chats"].as_array().unwrap();
    assert_eq!(top_chats.len(), 10);
    assert_eq!(top_chats[0]["id"], "topchat-00");
    assert_eq!(top_chats[0]["messages"], 2);
    assert_eq!(top_chats[1]["id"], "topchat-01");
    assert_eq!(top_chats[1]["messages"], 1);
    assert_eq!(top_chats[9]["id"], "topchat-09");
    assert!(!top_chats.iter().any(|chat| chat["id"] == "topchat-10"));
    assert!(!top_chats.iter().any(|chat| chat["id"] == "topchat-11"));

    fixture.finish().await;
}

#[tokio::test]
async fn thread_project_filter_discards_cross_chat_references() {
    let fixture = make_fixture("thread-project").await;
    let pool = &fixture.pool;
    let repo = Repository::new(pool);
    // other1 lives in CHAT_OTHER (project 2); both links from project-1 chat
    // messages point outside project 1.
    insert_linked_message(
        &repo,
        "cross-parent",
        CHAT_TG,
        ALICE,
        5000,
        "cross parent",
        Some("other1"),
        None,
    )
    .await;
    insert_linked_message(
        &repo,
        "cross-root",
        CHAT_TG,
        ALICE,
        5100,
        "cross root",
        None,
        Some("other1"),
    )
    .await;

    let parent_thread = tools::get_thread(
        pool,
        GetThreadParams {
            event_id: "cross-parent".into(),
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&parent_thread), vec!["cross-parent"]);
    assert_eq!(parent_thread["root"], "cross-parent");
    assert!(!message_ids(&parent_thread).iter().any(|id| id == "other1"));

    let root_thread = tools::get_thread(
        pool,
        GetThreadParams {
            event_id: "cross-root".into(),
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&root_thread), vec!["cross-root"]);
    assert_ne!(root_thread["root"], "other1");
    assert!(!message_ids(&root_thread).iter().any(|id| id == "other1"));

    fixture.finish().await;
}

#[tokio::test]
async fn bounded_context_and_messages_fit_agreed_response_budget() {
    let dir = temp_dir("budget");
    let pool = fresh_pool(&dir).await;
    let repo = Repository::new(&pool);
    repo.upsert_source(&source(SRC_TG, "matrix", "Telegram"))
        .await
        .unwrap();
    repo.upsert_chat(&chat(CHAT_TG, SRC_TG, "group", "Бюджет", 10_000))
        .await
        .unwrap();
    repo.upsert_participant(&participant(ALICE, SRC_TG, "Алиса"))
        .await
        .unwrap();
    pool.execute(&format!(
        "INSERT INTO projects (project_id, name, status, metadata, created_at, updated_at) VALUES ('{PROJ1}', 'Budget', 'active', NULL, '{NOW}', '{NOW}')"
    ))
    .await
    .unwrap();

    let text = "я".repeat(256);
    for index in 0..60 {
        insert_message(
            &repo,
            &format!("budget-{index:03}"),
            CHAT_TG,
            ALICE,
            10_000 + index as i64,
            &text,
        )
        .await;
    }
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    ProjectRepository::new(&pool)
        .assign_chat(PROJ1, CHAT_TG, "primary", Some(&hooks))
        .await
        .unwrap();

    let messages = tools::get_messages(
        &pool,
        GetMessagesParams {
            project_id: Some(PROJ1.into()),
            limit: Some(5),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(messages["messages"].as_array().unwrap().len(), 5);
    let messages_bytes = serde_json::to_string(&messages).unwrap().len();
    assert!(
        messages_bytes <= RESPONSE_BUDGET_BYTES,
        "bounded get_messages exceeded {RESPONSE_BUDGET_BYTES} bytes: {messages_bytes}"
    );

    let context = tools::get_context(
        &pool,
        GetContextParams {
            event_id: "budget-030".into(),
            before: Some(5),
            after: Some(5),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let context_messages = context["messages"].as_array().unwrap().len();
    assert_eq!(context_messages, 11);
    let context_bytes = serde_json::to_string(&context).unwrap().len();
    assert!(
        context_bytes <= RESPONSE_BUDGET_BYTES,
        "bounded get_context exceeded {RESPONSE_BUDGET_BYTES} bytes: {context_bytes}"
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}
