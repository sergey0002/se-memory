#![cfg(feature = "mcp")]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use se_memory_core::config::AppConfig;
use se_memory_core::db::{self, DbPool};
use se_memory_core::mcp::http::router;
use se_memory_core::mcp::tools::{
    self, GetChatInfoParams, GetContextParams, GetCoverageParams, GetMessagesParams,
    GetThreadParams, ListChatsParams, ListParticipantsParams, ListProjectsParams,
    ListSourcesParams, SearchMessagesParams,
};
use se_memory_core::new_ulid;
use se_memory_core::repo::{
    Attachment, Chat, Event, FileRecord, Message, Participant, Repository, Source,
};
use serde_json::{Value, json};
use tower::ServiceExt;

const SRC_TG: &str = "src-tg";
const SRC_JIRA: &str = "src-jira";
const PROJ1: &str = "proj-1";
const PROJ2: &str = "proj-2";
const CHAT_TG: &str = "chat-tg";
const CHAT_JIRA: &str = "chat-jira";
const CHAT_OTHER: &str = "chat-other";
const ALICE: &str = "alice";
const BOB: &str = "bob";
const JIRA_BOT: &str = "jira-bot";
const NOW: &str = "2026-12-16T00:00:00Z";
const SECRET: &str = "super-secret-token";
const LONG_MESSAGE_WORD: &str = "Найденноеслово";

struct Fixture {
    pool: DbPool,
    dir: PathBuf,
}

impl Fixture {
    async fn finish(self) {
        self.pool.close().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "se-memory-mcp-core-{label}-{}",
        new_ulid().to_lowercase()
    ));
    std::fs::create_dir_all(&dir).expect("create mcp test dir");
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
        config: Some(format!(r#"{{"secret":"{SECRET}"}}"#)),
        created_at: NOW.into(),
        updated_at: NOW.into(),
    }
}

fn chat(
    chat_id: &str,
    source_id: &str,
    chat_type: &str,
    title: &str,
    last_ts: i64,
    cursor: Option<&str>,
) -> Chat {
    Chat {
        chat_id: chat_id.into(),
        source_id: source_id.into(),
        external_id: Some(format!("ext-{chat_id}")),
        chat_type: chat_type.into(),
        title: Some(title.into()),
        topic: Some("topic".into()),
        avatar_sha256: None,
        is_archived: false,
        last_activity_ts: Some(last_ts),
        backfill_cursor: cursor.map(ToString::to_string),
        metadata: Some(format!(r#"{{"secret":"{SECRET}"}}"#)),
        created_at: NOW.into(),
        updated_at: NOW.into(),
    }
}

fn participant(
    participant_id: &str,
    source_id: &str,
    display_name: &str,
    username: &str,
    is_bot: bool,
) -> Participant {
    Participant {
        participant_id: participant_id.into(),
        source_id: source_id.into(),
        external_id: Some(format!("@{participant_id}")),
        display_name: Some(display_name.into()),
        username: Some(username.into()),
        avatar_sha256: None,
        is_bot,
        metadata: Some(format!(r#"{{"secret":"{SECRET}"}}"#)),
        created_at: NOW.into(),
        updated_at: NOW.into(),
    }
}

#[allow(clippy::too_many_arguments)]
fn message(
    event_id: &str,
    chat_id: &str,
    sender: &str,
    ts: i64,
    text: &str,
    reply_to: Option<&str>,
    thread_root: Option<&str>,
    is_deleted: bool,
) -> (Event, Message) {
    let event = Event {
        event_id: event_id.into(),
        chat_id: chat_id.into(),
        sender_id: Some(sender.into()),
        event_type: "m.room.message".into(),
        origin_server_ts: ts,
        received_at: NOW.into(),
        provenance: "live".into(),
        json: format!(r#"{{"type":"m.room.message","secret":"{SECRET}"}}"#),
    };
    let message = Message {
        event_id: event_id.into(),
        chat_id: chat_id.into(),
        sender_id: Some(sender.into()),
        origin_server_ts: ts,
        msg_type: "text".into(),
        text_body: Some(text.into()),
        reply_to_event_id: reply_to.map(ToString::to_string),
        thread_root_id: thread_root.map(ToString::to_string),
        is_edited: false,
        is_deleted,
        edit_ts: None,
        provenance: "live".into(),
        project_id: None,
        metadata: Some(format!(r#"{{"secret":"{SECRET}"}}"#)),
    };
    (event, message)
}

async fn add_link(pool: &DbPool, sql: &str) {
    pool.execute(sql).await.expect("insert fixture link");
}

async fn make_fixture(label: &str) -> Fixture {
    let dir = temp_dir(label);
    let pool = fresh_pool(&dir).await;
    let repo = Repository::new(&pool);

    repo.upsert_source(&source(SRC_TG, "matrix", "Telegram"))
        .await
        .unwrap();
    repo.upsert_source(&source(SRC_JIRA, "jira", "Jira"))
        .await
        .unwrap();

    add_link(
        &pool,
        &format!(
            "INSERT INTO projects (project_id, name, description, status, metadata, created_at, updated_at) \
             VALUES ('{PROJ1}', 'Проект Альфа', NULL, 'active', NULL, '{NOW}', '{NOW}'), \
                    ('{PROJ2}', 'Проект Бета', NULL, 'archived', NULL, '{NOW}', '{NOW}')"
        ),
    )
    .await;

    repo.upsert_chat(&chat(
        CHAT_TG,
        SRC_TG,
        "group",
        "Общий чат",
        3000,
        Some("cur-chat-1"),
    ))
    .await
    .unwrap();
    repo.upsert_chat(&chat(CHAT_JIRA, SRC_JIRA, "issue", "ISSUE-1", 1500, None))
        .await
        .unwrap();
    repo.upsert_chat(&chat(
        CHAT_OTHER,
        SRC_TG,
        "private",
        "Другой чат",
        1200,
        None,
    ))
    .await
    .unwrap();

    add_link(
        &pool,
        &format!(
            "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES \
             ('{PROJ1}', '{CHAT_TG}', 'primary', '{NOW}'), \
             ('{PROJ2}', '{CHAT_JIRA}', 'primary', '{NOW}'), \
             ('{PROJ2}', '{CHAT_OTHER}', 'reference', '{NOW}')"
        ),
    )
    .await;
    add_link(
        &pool,
        &format!(
            "INSERT INTO project_sources (project_id, source_id, assigned_at) VALUES \
             ('{PROJ1}', '{SRC_TG}', '{NOW}'), \
             ('{PROJ2}', '{SRC_JIRA}', '{NOW}')"
        ),
    )
    .await;

    repo.upsert_participant(&participant(ALICE, SRC_TG, "Алиса", "alice", false))
        .await
        .unwrap();
    repo.upsert_participant(&participant(BOB, SRC_TG, "Боб", "bob", false))
        .await
        .unwrap();
    repo.upsert_participant(&participant(JIRA_BOT, SRC_JIRA, "Jira Bot", "jira", true))
        .await
        .unwrap();
    add_link(
        &pool,
        &format!(
            "INSERT INTO chat_participants (chat_id, participant_id, role) VALUES \
             ('{CHAT_TG}', '{ALICE}', 'admin'), \
             ('{CHAT_TG}', '{BOB}', 'member'), \
             ('{CHAT_JIRA}', '{JIRA_BOT}', 'member')"
        ),
    )
    .await;

    let long_text = format!(
        "{} {LONG_MESSAGE_WORD} {}",
        "до ".repeat(80),
        "после ".repeat(80)
    );
    let messages = vec![
        message(
            "e1",
            CHAT_TG,
            ALICE,
            1000,
            "Привет команда, обсудим релиз завтра",
            None,
            None,
            false,
        ),
        message(
            "e2",
            CHAT_TG,
            BOB,
            2000,
            "Созвон по проекту назначен на завтра",
            None,
            None,
            false,
        ),
        message(
            "e3",
            CHAT_TG,
            ALICE,
            2000,
            "Второе сообщение с тем же таймстампом",
            None,
            None,
            false,
        ),
        message(
            "e-del",
            CHAT_TG,
            ALICE,
            2200,
            "удалённое секретное сообщение",
            None,
            None,
            true,
        ),
        message(
            "e-t1",
            CHAT_TG,
            ALICE,
            2500,
            "Корень треда",
            None,
            None,
            false,
        ),
        message(
            "e-t2",
            CHAT_TG,
            BOB,
            2600,
            "Ответ один",
            Some("e-t1"),
            None,
            false,
        ),
        message(
            "e-t3",
            CHAT_TG,
            ALICE,
            2700,
            "Ответ два",
            Some("e-t2"),
            Some("e-t1"),
            false,
        ),
        message(
            "e-t4",
            CHAT_TG,
            BOB,
            2800,
            "Ветка треда",
            Some("e-t2"),
            None,
            false,
        ),
        message(
            "e-del-reply",
            CHAT_TG,
            BOB,
            2650,
            "удалённый ответ в треде",
            Some("e-t2"),
            None,
            true,
        ),
        message(
            "e-long", CHAT_TG, ALICE, 3000, &long_text, None, None, false,
        ),
        message(
            "j1",
            CHAT_JIRA,
            JIRA_BOT,
            1500,
            "Jira comment про релиз",
            None,
            None,
            false,
        ),
        message(
            "c1",
            CHAT_OTHER,
            ALICE,
            1200,
            "Сообщение в другом чате",
            None,
            None,
            false,
        ),
    ];
    for (event, msg) in &messages {
        repoto_assert_insert(&repo, event, msg).await;
    }

    let sha = format!("{:064x}", 1);
    assert!(
        repo.insert_file(&FileRecord {
            sha256: sha.clone(),
            disk_path: "data/files/secret-disk-path.bin".into(),
            thumb_path: None,
            mime_type: "application/pdf".into(),
            size_bytes: 42,
            width: None,
            height: None,
            duration_ms: None,
            created_at: NOW.into(),
        })
        .await
        .unwrap()
    );
    assert!(
        repo.insert_attachment(&Attachment {
            attachment_id: "att-1".into(),
            event_id: "e1".into(),
            sha256: sha.clone(),
            filename: Some("report.pdf".into()),
            role: "file".into(),
        })
        .await
        .unwrap()
    );

    add_link(
        &pool,
        &format!(
            "INSERT INTO core_backfill_jobs \
             (job_id, source_id, chat_id, from_ts, to_ts, job_cursor, status, stats, created_at, updated_at) VALUES \
             ('job-1', '{SRC_TG}', '{CHAT_TG}', 1000, 2000, 'job-cur-1', 'done', '{{\"downloaded\":3}}', '{NOW}', '{NOW}'), \
             ('job-2', '{SRC_JIRA}', '{CHAT_JIRA}', NULL, NULL, NULL, 'failed', 'not-json', '{NOW}', '{NOW}')"
        ),
    )
    .await;

    Fixture { pool, dir }
}

async fn repoto_assert_insert(repo: &Repository<'_>, event: &Event, message: &Message) {
    assert!(
        repo.insert_event_and_message(event, message).await.unwrap(),
        "insert {}",
        event.event_id
    );
}

fn message_ids(response: &Value) -> Vec<String> {
    response["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .map(|message| message["id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn lists_projects_sources_chats_participants_and_chat_info() {
    let fixture = make_fixture("lists").await;
    let pool = &fixture.pool;

    let projects = tools::list_projects(pool, ListProjectsParams::default())
        .await
        .unwrap();
    let projects = projects.as_array().unwrap();
    assert_eq!(projects.len(), 2);
    let alpha = projects
        .iter()
        .find(|project| project["id"] == PROJ1)
        .unwrap();
    assert_eq!(alpha["name"], "Проект Альфа");
    assert_eq!(alpha["status"], "active");
    assert_eq!(alpha["counts"]["chats"], 1);
    assert_eq!(alpha["counts"]["sources"], 1);
    assert_eq!(alpha["counts"]["messages"], 8);
    let beta = projects
        .iter()
        .find(|project| project["id"] == PROJ2)
        .unwrap();
    assert_eq!(beta["counts"]["chats"], 2);
    assert_eq!(beta["counts"]["messages"], 2);

    let archived = tools::list_projects(
        pool,
        ListProjectsParams {
            status: Some("archived".into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(archived.as_array().unwrap().len(), 1);
    assert_eq!(archived[0]["id"], PROJ2);
    let none = tools::list_projects(
        pool,
        ListProjectsParams {
            status: Some("missing".into()),
        },
    )
    .await
    .unwrap();
    assert!(none.as_array().unwrap().is_empty());

    let sources_value = tools::list_sources(pool, ListSourcesParams::default())
        .await
        .unwrap();
    assert!(!sources_value.to_string().contains(SECRET));
    let sources = sources_value.as_array().unwrap();
    assert_eq!(sources.len(), 2);
    let tg = sources
        .iter()
        .find(|source| source["id"] == SRC_TG)
        .unwrap();
    assert_eq!(tg["type"], "matrix");
    assert_eq!(tg["name"], "Telegram");
    assert_eq!(tg["coverage"]["chats"], 2);
    assert_eq!(tg["coverage"]["cursors"], 1);
    assert_eq!(tg["coverage"]["jobs"], 1);
    let jira = sources
        .iter()
        .find(|source| source["id"] == SRC_JIRA)
        .unwrap();
    assert_eq!(jira["coverage"]["chats"], 1);
    assert_eq!(jira["coverage"]["cursors"], 0);
    let filtered = tools::list_sources(
        pool,
        ListSourcesParams {
            project_id: Some(PROJ1.into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(filtered.as_array().unwrap().len(), 1);
    assert_eq!(filtered[0]["id"], SRC_TG);

    let chats = tools::list_chats(pool, ListChatsParams::default())
        .await
        .unwrap();
    let ids: Vec<_> = chats["chats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|chat| chat["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec![CHAT_TG, CHAT_JIRA, CHAT_OTHER]);
    let tg_chat = &chats["chats"][0];
    assert_eq!(tg_chat["title"], "Общий чат");
    assert_eq!(tg_chat["type"], "group");
    assert_eq!(tg_chat["last_ts"], 3000);
    assert_eq!(tg_chat["msg_count"], 8);
    assert!(chats.get("next_cursor").is_none());

    // Cursor pagination across chat pages: no duplicates and no skips.
    let page1 = tools::list_chats(
        pool,
        ListChatsParams {
            limit: Some(2),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(page1["chats"].as_array().unwrap().len(), 2);
    let next = page1["next_cursor"].as_str().unwrap().to_string();
    let page2 = tools::list_chats(
        pool,
        ListChatsParams {
            cursor: Some(next),
            limit: Some(999),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(page2["chats"].as_array().unwrap().len(), 1);
    assert_eq!(page2["chats"][0]["id"], CHAT_OTHER);
    assert!(page2.get("next_cursor").is_none());

    let by_project = tools::list_chats(
        pool,
        ListChatsParams {
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(by_project["chats"].as_array().unwrap().len(), 1);
    assert_eq!(by_project["chats"][0]["id"], CHAT_TG);
    let by_source = tools::list_chats(
        pool,
        ListChatsParams {
            source_id: Some(SRC_JIRA.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(by_source["chats"].as_array().unwrap().len(), 1);
    let by_type = tools::list_chats(
        pool,
        ListChatsParams {
            chat_type: Some("private".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(by_type["chats"][0]["id"], CHAT_OTHER);
    assert!(
        tools::list_chats(
            pool,
            ListChatsParams {
                cursor: Some("bad-cursor".into()),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );

    let participants = tools::list_participants(
        pool,
        ListParticipantsParams {
            project_id: None,
            chat_id: CHAT_TG.into(),
            limit: None,
        },
    )
    .await
    .unwrap();
    let participants = participants.as_array().unwrap();
    assert_eq!(participants.len(), 2);
    let alice = participants
        .iter()
        .find(|participant| participant["id"] == ALICE)
        .unwrap();
    assert_eq!(alice["name"], "Алиса");
    assert_eq!(alice["username"], "alice");
    assert_eq!(alice["bot"], false);
    assert_eq!(alice["role"], "admin");
    let limited = tools::list_participants(
        pool,
        ListParticipantsParams {
            project_id: None,
            chat_id: CHAT_TG.into(),
            limit: Some(1),
        },
    )
    .await
    .unwrap();
    assert_eq!(limited.as_array().unwrap().len(), 1);
    let unknown_chat = tools::list_participants(
        pool,
        ListParticipantsParams {
            project_id: None,
            chat_id: "missing-chat".into(),
            limit: None,
        },
    )
    .await
    .unwrap();
    assert!(unknown_chat.as_array().unwrap().is_empty());

    let info = tools::get_chat_info(
        pool,
        GetChatInfoParams {
            project_id: None,
            chat_id: CHAT_TG.into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(info["id"], CHAT_TG);
    assert_eq!(info["source"], SRC_TG);
    assert_eq!(info["title"], "Общий чат");
    assert_eq!(info["type"], "group");
    assert_eq!(info["msg_count"], 8);
    assert_eq!(info["participant_count"], 2);
    assert_eq!(info["cursor"], "cur-chat-1");
    assert_eq!(info["projects"], json!([PROJ1]));
    assert!(!info.to_string().contains(SECRET));
    assert!(
        tools::get_chat_info(
            pool,
            GetChatInfoParams {
                project_id: None,
                chat_id: "missing".into(),
            }
        )
        .await
        .is_err()
    );

    fixture.finish().await;
}

#[tokio::test]
async fn get_messages_filters_fields_attachments_and_cursor_boundaries() {
    let fixture = make_fixture("messages").await;
    let pool = &fixture.pool;

    let all = tools::get_messages(
        pool,
        GetMessagesParams {
            chat_id: Some(CHAT_TG.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ids = message_ids(&all);
    assert_eq!(
        ids,
        vec!["e1", "e2", "e3", "e-t1", "e-t2", "e-t3", "e-t4", "e-long"]
    );
    assert!(all.get("next_cursor").is_none());
    let serialized = all.to_string();
    assert!(!serialized.contains("e-del"));
    assert!(!serialized.contains("секретное"));
    assert!(!serialized.contains(SECRET));
    assert!(!serialized.contains("secret-disk-path"));
    let first = &all["messages"][0];
    assert_eq!(first["id"], "e1");
    assert_eq!(first["chat"], CHAT_TG);
    assert_eq!(first["ts"], 1000);
    assert_eq!(first["sender"], ALICE);
    assert_eq!(first["text"], "Привет команда, обсудим релиз завтра");
    assert_eq!(first["reply_to"], Value::Null);
    let attachments = first["attachments"].as_array().unwrap();
    assert_eq!(attachments.len(), 1);
    assert_eq!(attachments[0]["id"], "att-1");
    assert_eq!(attachments[0]["filename"], "report.pdf");
    assert_eq!(attachments[0]["mime"], "application/pdf");
    assert_eq!(attachments[0]["size"], 42);
    assert_eq!(attachments[0]["role"], "file");
    assert_eq!(attachments[0]["sha256"].as_str().unwrap().len(), 64);

    // Cursor pagination across equal timestamps: no duplicates, no skips.
    let mut collected = Vec::new();
    let mut cursor = None;
    loop {
        let page = tools::get_messages(
            pool,
            GetMessagesParams {
                chat_id: Some(CHAT_TG.into()),
                cursor: cursor.clone(),
                limit: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let page_ids = message_ids(&page);
        assert!(page_ids.len() <= 2);
        collected.extend(page_ids);
        match page["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.to_string()),
            None => break,
        }
    }
    assert_eq!(
        collected,
        vec!["e1", "e2", "e3", "e-t1", "e-t2", "e-t3", "e-t4", "e-long"]
    );

    let ranged = tools::get_messages(
        pool,
        GetMessagesParams {
            chat_id: Some(CHAT_TG.into()),
            from_ts: Some(2000),
            to_ts: Some(2500),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&ranged), vec!["e2", "e3", "e-t1"]);
    let by_sender = tools::get_messages(
        pool,
        GetMessagesParams {
            chat_id: Some(CHAT_TG.into()),
            sender_id: Some(BOB.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&by_sender), vec!["e2", "e-t2", "e-t4"]);
    let by_project = tools::get_messages(
        pool,
        GetMessagesParams {
            project_id: Some(PROJ2.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&by_project), vec!["c1", "j1"]);
    let intersection = tools::get_messages(
        pool,
        GetMessagesParams {
            chat_id: Some(CHAT_JIRA.into()),
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(intersection["messages"].as_array().unwrap().is_empty());

    let projected = tools::get_messages(
        pool,
        GetMessagesParams {
            chat_id: Some(CHAT_JIRA.into()),
            fields: Some(vec!["id".into(), "text".into(), "ts".into(), "id".into()]),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let item = &projected["messages"][0];
    let keys: Vec<_> = item.as_object().unwrap().keys().cloned().collect();
    assert_eq!(keys, vec!["id", "text", "ts"]);
    let unknown_field = tools::get_messages(
        pool,
        GetMessagesParams {
            fields: Some(vec!["nope".into()]),
            ..Default::default()
        },
    )
    .await;
    assert!(
        unknown_field
            .unwrap_err()
            .to_string()
            .contains("unknown field")
    );
    let empty_fields = tools::get_messages(
        pool,
        GetMessagesParams {
            fields: Some(vec![]),
            ..Default::default()
        },
    )
    .await;
    assert!(empty_fields.unwrap_err().to_string().contains("fields"));
    let bad_cursor = tools::get_messages(
        pool,
        GetMessagesParams {
            cursor: Some("not-a-cursor".into()),
            ..Default::default()
        },
    )
    .await;
    assert!(
        bad_cursor
            .unwrap_err()
            .to_string()
            .contains("invalid cursor")
    );

    fixture.finish().await;
}

#[tokio::test]
async fn search_messages_russian_snippet_filters_and_fallback() {
    let fixture = make_fixture("search").await;
    let pool = &fixture.pool;

    let hits_json = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "релиз".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(hits_json["fallback"], false);
    let mut hit_ids: Vec<_> = hits_json["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["id"].as_str().unwrap().to_string())
        .collect();
    hit_ids.sort();
    assert_eq!(hit_ids, vec!["e1", "j1"]);
    let e1_hit = hits_json["hits"]
        .as_array()
        .unwrap()
        .iter()
        .find(|hit| hit["id"] == "e1")
        .unwrap();
    assert_eq!(e1_hit["chat"], CHAT_TG);
    assert_eq!(e1_hit["ts"], 1000);
    assert!(e1_hit["snippet"].as_str().unwrap().contains("релиз"));
    assert!(e1_hit["score"].is_number());

    let by_project = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "релиз".into(),
            project_id: Some(PROJ1.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(by_project["hits"].as_array().unwrap().len(), 1);
    assert_eq!(by_project["hits"][0]["id"], "e1");
    let by_chat = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "релиз".into(),
            chat_id: Some(CHAT_JIRA.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(by_chat["hits"].as_array().unwrap().len(), 1);
    assert_eq!(by_chat["hits"][0]["id"], "j1");
    let by_date = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "релиз".into(),
            from: Some(1200),
            to: Some(2000),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(by_date["hits"].as_array().unwrap().len(), 1);
    assert_eq!(by_date["hits"][0]["id"], "j1");
    let limited = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "релиз".into(),
            limit: Some(1),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(limited["hits"].as_array().unwrap().len(), 1);

    let long_hit = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: LONG_MESSAGE_WORD.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let snippet = long_hit["hits"][0]["snippet"].as_str().unwrap();
    assert!(snippet.contains(LONG_MESSAGE_WORD));
    assert!(snippet.starts_with('…'));
    assert!(snippet.ends_with('…'));
    assert!(snippet.chars().count() <= LONG_MESSAGE_WORD.chars().count() + 242);
    assert!(snippet.chars().count() < 400);

    let deleted = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "секретное".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(deleted["hits"].as_array().unwrap().is_empty());

    let empty = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "   ".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(empty["hits"].as_array().unwrap().is_empty());
    assert_eq!(empty["fallback"], false);

    // Simulate unavailable FTS: the portable LIKE path must answer and be marked.
    pool.execute(
        "DROP TRIGGER messages_fts_insert; DROP TRIGGER messages_fts_update; DROP TRIGGER messages_fts_delete; DROP TABLE messages_fts;",
    )
    .await
    .unwrap();
    let fallback = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "релиз".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(fallback["fallback"], true);
    let mut fallback_ids: Vec<_> = fallback["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["id"].as_str().unwrap().to_string())
        .collect();
    fallback_ids.sort();
    assert_eq!(fallback_ids, vec!["e1", "j1"]);
    let fallback_deleted = tools::search_messages(
        pool,
        SearchMessagesParams {
            query: "секретное".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(fallback_deleted["fallback"], true);
    assert!(fallback_deleted["hits"].as_array().unwrap().is_empty());

    fixture.finish().await;
}

#[tokio::test]
async fn context_and_thread_cover_checkpoint_inherited_ranges() {
    let fixture = make_fixture("context").await;
    let pool = &fixture.pool;

    let window = tools::get_context(
        pool,
        GetContextParams {
            project_id: None,
            event_id: "e2".into(),
            before: Some(1),
            after: Some(2),
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&window), vec!["e1", "e2", "e3", "e-t1"]);
    let full = tools::get_context(
        pool,
        GetContextParams {
            project_id: None,
            event_id: "e2".into(),
            before: Some(999),
            after: Some(999),
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&full).len(), 8);
    assert!(!full.to_string().contains("e-del"));
    let only_anchor = tools::get_context(
        pool,
        GetContextParams {
            project_id: None,
            event_id: "e3".into(),
            before: Some(0),
            after: Some(0),
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&only_anchor), vec!["e3"]);
    let tie_before = tools::get_context(
        pool,
        GetContextParams {
            project_id: None,
            event_id: "e3".into(),
            before: Some(1),
            after: Some(1),
        },
    )
    .await
    .unwrap();
    assert_eq!(message_ids(&tie_before), vec!["e2", "e3", "e-t1"]);
    assert!(
        tools::get_context(
            pool,
            GetContextParams {
                project_id: None,
                event_id: "e-del".into(),
                before: None,
                after: None,
            }
        )
        .await
        .is_err()
    );
    assert!(
        tools::get_context(
            pool,
            GetContextParams {
                project_id: None,
                event_id: "missing".into(),
                before: None,
                after: None,
            }
        )
        .await
        .is_err()
    );

    let thread = tools::get_thread(
        pool,
        GetThreadParams {
            project_id: None,
            event_id: "e-t3".into(),
            limit: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(thread["root"], "e-t1");
    assert_eq!(message_ids(&thread), vec!["e-t1", "e-t2", "e-t3", "e-t4"]);
    assert!(!thread.to_string().contains("e-del-reply"));
    let limited = tools::get_thread(
        pool,
        GetThreadParams {
            project_id: None,
            event_id: "e-t2".into(),
            limit: Some(2),
        },
    )
    .await
    .unwrap();
    assert!(limited["messages"].as_array().unwrap().len() <= 2);
    assert!(
        tools::get_thread(
            pool,
            GetThreadParams {
                project_id: None,
                event_id: "e-del".into(),
                limit: None,
            }
        )
        .await
        .is_err()
    );
    assert!(
        tools::get_thread(
            pool,
            GetThreadParams {
                project_id: None,
                event_id: "missing".into(),
                limit: None,
            }
        )
        .await
        .is_err()
    );

    fixture.finish().await;
}

#[tokio::test]
async fn coverage_handles_empty_filters_counts_and_stats() {
    let fixture = make_fixture("coverage").await;
    let pool = &fixture.pool;

    let chat_coverage = tools::get_coverage(
        pool,
        GetCoverageParams {
            project_id: None,
            source_id: None,
            chat_id: Some(CHAT_TG.into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(chat_coverage["status"]["done"], 1);
    assert_eq!(chat_coverage["status"]["queued"], 0);
    assert_eq!(chat_coverage["chats"].as_array().unwrap().len(), 1);
    assert_eq!(chat_coverage["chats"][0]["cursor"], "cur-chat-1");
    assert_eq!(chat_coverage["jobs"][0]["id"], "job-1");
    assert_eq!(chat_coverage["jobs"][0]["cursor"], "job-cur-1");
    assert_eq!(chat_coverage["jobs"][0]["stats"]["downloaded"], 3);
    assert_eq!(chat_coverage["gaps"], json!([]));

    let all = tools::get_coverage(pool, GetCoverageParams::default())
        .await
        .unwrap();
    assert_eq!(all["chats"].as_array().unwrap().len(), 3);
    assert_eq!(all["jobs"].as_array().unwrap().len(), 2);
    assert_eq!(all["status"]["done"], 1);
    assert_eq!(all["status"]["failed"], 1);
    let failed = all["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|job| job["id"] == "job-2")
        .unwrap();
    assert_eq!(failed["stats"], "not-json");

    let source_coverage = tools::get_coverage(
        pool,
        GetCoverageParams {
            project_id: None,
            source_id: Some(SRC_JIRA.into()),
            chat_id: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(source_coverage["chats"].as_array().unwrap().len(), 1);
    assert_eq!(source_coverage["jobs"].as_array().unwrap().len(), 1);

    let empty = tools::get_coverage(
        pool,
        GetCoverageParams {
            project_id: None,
            source_id: Some("unknown-source".into()),
            chat_id: None,
        },
    )
    .await
    .unwrap();
    assert!(empty["chats"].as_array().unwrap().is_empty());
    assert!(empty["jobs"].as_array().unwrap().is_empty());
    for key in ["queued", "running", "done", "failed", "paused"] {
        assert_eq!(empty["status"][key], 0);
    }
    assert_eq!(empty["gaps"], json!([]));

    fixture.finish().await;
}

#[tokio::test]
async fn limits_are_clamped_on_large_result_sets() {
    let dir = temp_dir("limits");
    let pool = fresh_pool(&dir).await;
    let repo = Repository::new(&pool);
    repo.upsert_source(&source(SRC_TG, "matrix", "Telegram"))
        .await
        .unwrap();
    repo.upsert_participant(&participant(ALICE, SRC_TG, "Алиса", "alice", false))
        .await
        .unwrap();
    add_link(
        &pool,
        &format!(
            "INSERT INTO projects (project_id, name, description, status, metadata, created_at, updated_at) \
             VALUES ('{PROJ1}', 'Проект', NULL, 'active', NULL, '{NOW}', '{NOW}')"
        ),
    )
    .await;
    for index in 0..55 {
        let chat_id = format!("bulk-chat-{index:02}");
        repo.upsert_chat(&chat(
            &chat_id,
            SRC_TG,
            "group",
            &format!("Bulk {index}"),
            10_000 - index,
            None,
        ))
        .await
        .unwrap();
        add_link(
            &pool,
            &format!(
                "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ('{PROJ1}', '{chat_id}', 'primary', '{NOW}')"
            ),
        )
        .await;
    }
    for index in 906..1011 {
        let event_id = format!("bulk-{index}");
        let (event, msg) = message(
            &event_id,
            "bulk-chat-00",
            ALICE,
            20_000 + index,
            &format!("предел сообщение {index}"),
            None,
            None,
            false,
        );
        repoto_assert_insert(&repo, &event, &msg).await;
    }

    let chats = tools::list_chats(
        &pool,
        ListChatsParams {
            limit: Some(999),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(chats["chats"].as_array().unwrap().len(), 50);
    assert!(chats["next_cursor"].is_string());

    let messages = tools::get_messages(
        &pool,
        GetMessagesParams {
            chat_id: Some("bulk-chat-00".into()),
            limit: Some(999),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(messages["messages"].as_array().unwrap().len(), 100);
    assert!(messages["next_cursor"].is_string());

    let hits = tools::search_messages(
        &pool,
        SearchMessagesParams {
            query: "предел".into(),
            limit: Some(999),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(hits["hits"].as_array().unwrap().len(), 50);

    // Pick a middle anchor (event ids are zero-padded by the numeric suffix).
    let anchor = "bulk-956";
    let window = tools::get_context(
        &pool,
        GetContextParams {
            project_id: None,
            event_id: anchor.into(),
            before: Some(999),
            after: Some(999),
        },
    )
    .await
    .unwrap();
    let count = window["messages"].as_array().unwrap().len();
    assert_eq!(count, 101);
    assert_eq!(
        window["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["id"] == anchor)
            .count(),
        1
    );

    pool.close().await;
    let _ = std::fs::remove_dir_all(dir);
}

async fn read_jsonrpc_response(response: axum::response::Response) -> (StatusCode, Value) {
    let status = response.status();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    if content_type.starts_with("application/json") {
        let value = serde_json::from_slice(&bytes).expect("valid JSON body");
        (status, value)
    } else {
        let text = String::from_utf8(bytes.to_vec()).expect("UTF-8 SSE body");
        let data = text
            .lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(str::trim)
            .find(|line| !line.is_empty() && line.starts_with('{'))
            .unwrap_or_else(|| {
                panic!("SSE contains JSON data line: content_type={content_type} body={text}")
            });
        let value = serde_json::from_str(data).expect("valid JSON in SSE data");
        (status, value)
    }
}

fn mcp_request(token: Option<&str>, body: &Value, session_id: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri("http://127.0.0.1/mcp")
        .header("host", "127.0.0.1")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream");
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    if let Some(session_id) = session_id {
        builder = builder.header("mcp-session-id", session_id);
    }
    builder
        .body(Body::from(body.to_string()))
        .expect("build request")
}

#[tokio::test]
async fn http_transport_requires_bearer_and_serves_mcp_core_tools() {
    let fixture = make_fixture("http").await;
    let app = router(Arc::new(fixture.pool.clone()), "test-mcp-token");
    let initialize = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "mcp-core-test", "version": "0.1.0"}
        }
    });

    let missing = app
        .clone()
        .oneshot(mcp_request(None, &initialize, None))
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    let wrong = app
        .clone()
        .oneshot(mcp_request(Some("wrong-token"), &initialize, None))
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
    let basic = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("http://127.0.0.1/mcp")
                .header("host", "127.0.0.1")
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("authorization", "Basic dXNlcjpwYXNz")
                .body(Body::from(initialize.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(basic.status(), StatusCode::UNAUTHORIZED);

    let init_response = app
        .clone()
        .oneshot(mcp_request(Some("test-mcp-token"), &initialize, None))
        .await
        .unwrap();
    assert_eq!(init_response.status(), StatusCode::OK);
    let session_id = init_response
        .headers()
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    let (_, init_body) = read_jsonrpc_response(init_response).await;
    assert_eq!(init_body["result"]["serverInfo"]["name"], "se-memory");
    assert!(init_body["result"]["capabilities"]["tools"].is_object());

    let initialized = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    });
    let ack = app
        .clone()
        .oneshot(mcp_request(
            Some("test-mcp-token"),
            &initialized,
            session_id.as_deref(),
        ))
        .await
        .unwrap();
    assert!(ack.status().is_success());

    let list_request = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {}
    });
    let list_response = app
        .clone()
        .oneshot(mcp_request(
            Some("test-mcp-token"),
            &list_request,
            session_id.as_deref(),
        ))
        .await
        .unwrap();
    assert_eq!(list_response.status(), StatusCode::OK);
    let (_, list_body) = read_jsonrpc_response(list_response).await;
    let tools_list = list_body["result"]["tools"].as_array().unwrap();
    let mut names: Vec<_> = tools_list
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "get_chat_info",
            "get_context",
            "get_coverage",
            "get_messages",
            "get_project_stats",
            "get_thread",
            "list_chats",
            "list_participants",
            "list_projects",
            "list_sources",
            "project_brief",
            "project_recall",
            "search_messages",
            "semantic_search",
            "session_brief",
            "session_checkpoint",
            "session_expand",
            "session_note",
            "session_recall",
            "session_resume",
            "session_status",
            "session_timeline",
            "session_whoami",
        ]
    );
    for tool in tools_list {
        let name = tool["name"].as_str().unwrap();
        let expected_read_only = !matches!(name, "session_note" | "session_checkpoint");
        assert_eq!(
            tool["annotations"]["readOnlyHint"], expected_read_only,
            "tool={name}"
        );
        assert!(!tool["description"].as_str().unwrap().is_empty());
        assert!(tool["inputSchema"].is_object());
    }

    let call_request = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"name": "list_projects", "arguments": {}}
    });
    let call_response = app
        .clone()
        .oneshot(mcp_request(
            Some("test-mcp-token"),
            &call_request,
            session_id.as_deref(),
        ))
        .await
        .unwrap();
    assert_eq!(call_response.status(), StatusCode::OK);
    let (_, call_body) = read_jsonrpc_response(call_response).await;
    assert!(call_body.get("error").is_none());
    assert_eq!(call_body["result"]["isError"], false);
    assert!(call_body["result"].get("structuredContent").is_none());
    let text = call_body["result"]["content"][0]["text"].as_str().unwrap();
    assert!(!text.contains("\n"));
    let parsed: Value = serde_json::from_str(text).unwrap();
    assert_eq!(parsed.as_array().unwrap().len(), 2);
    assert_eq!(text, serde_json::to_string(&parsed).unwrap());

    let project_call = json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "tools/call",
        "params": {
            "name": "get_messages",
            "arguments": {
                "chat_id": CHAT_TG,
                "limit": 999,
                "fields": "id,text"
            }
        }
    });
    let project_response = app
        .clone()
        .oneshot(mcp_request(
            Some("test-mcp-token"),
            &project_call,
            session_id.as_deref(),
        ))
        .await
        .unwrap();
    let (_, project_body) = read_jsonrpc_response(project_response).await;
    let content_text = project_body["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let content: Value = serde_json::from_str(content_text).unwrap();
    assert_eq!(content["messages"].as_array().unwrap().len(), 8);
    let keys: Vec<String> = content["messages"][0]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert_eq!(keys, vec!["id".to_string(), "text".to_string()]);

    let bad_call = json!({
        "jsonrpc": "2.0",
        "id": 5,
        "method": "tools/call",
        "params": {
            "name": "get_messages",
            "arguments": {"fields": ["nope"]}
        }
    });
    let bad_response = app
        .clone()
        .oneshot(mcp_request(
            Some("test-mcp-token"),
            &bad_call,
            session_id.as_deref(),
        ))
        .await
        .unwrap();
    let (_, bad_body) = read_jsonrpc_response(bad_response).await;
    assert!(
        bad_body["result"]["isError"] == true || bad_body.get("error").is_some(),
        "unexpected bad response: {bad_body}"
    );
    let bad_serialized = bad_body.to_string();
    assert!(
        bad_serialized.contains("unknown field"),
        "error must explain the unknown field: {bad_serialized}"
    );

    let invalid_args = json!({
        "jsonrpc": "2.0",
        "id": 6,
        "method": "tools/call",
        "params": {"name": "get_messages", "arguments": {"limit": "not-a-number"}}
    });
    let invalid_response = app
        .clone()
        .oneshot(mcp_request(
            Some("test-mcp-token"),
            &invalid_args,
            session_id.as_deref(),
        ))
        .await
        .unwrap();
    let (status, invalid_body) = read_jsonrpc_response(invalid_response).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        invalid_body["result"]["isError"] == true || invalid_body.get("error").is_some(),
        "unexpected invalid response: {invalid_body}"
    );
    assert!(
        invalid_body.to_string().contains("deserialize")
            || invalid_body.to_string().contains("error")
    );

    fixture.finish().await;
}
