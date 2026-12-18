//! Read-side SQL primitives used by the MCP core tools (task 15).
//!
//! Every statement is parameterized with dialect placeholders. Identifiers in
//! SQL are internal literals only; user-supplied values are always bound.
//! Queries are portable across SQLite, PostgreSQL and MySQL.

use crate::db::{DbPool, Dialect};
use crate::repo::{Message, RepoError};

macro_rules! fetch_all_rows {
    ($pool:expr, $sql:expr, $row:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_all(pool)
                .await?,
        }
    }};
}

macro_rules! fetch_optional_row {
    ($pool:expr, $sql:expr, $row:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_as::<_, $row>($sql)
                $(.bind($bind))*
                .fetch_optional(pool)
                .await?,
        }
    }};
}

macro_rules! fetch_one_scalar {
    ($pool:expr, $sql:expr, $ty:ty, [$($bind:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => sqlx::query_scalar::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_one(pool)
                .await?,
            DbPool::Postgres(pool) => sqlx::query_scalar::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_one(pool)
                .await?,
            DbPool::MySql(pool) => sqlx::query_scalar::<_, $ty>($sql)
                $(.bind($bind))*
                .fetch_one(pool)
                .await?,
        }
    }};
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectSummary {
    pub id: String,
    pub name: String,
    pub status: String,
    pub chats: i64,
    pub sources: i64,
    pub messages: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceSummary {
    pub id: String,
    pub source_type: String,
    pub display_name: Option<String>,
    pub chats: i64,
    pub cursors: i64,
    pub jobs: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatSummary {
    pub id: String,
    pub source_id: String,
    pub title: Option<String>,
    pub chat_type: String,
    pub last_activity_ts: Option<i64>,
    pub msg_count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentRecord {
    pub attachment_id: String,
    pub sha256: String,
    pub filename: Option<String>,
    pub role: String,
    pub mime_type: String,
    pub size_bytes: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParticipantSummary {
    pub participant_id: String,
    pub display_name: Option<String>,
    pub username: Option<String>,
    pub is_bot: bool,
    pub role: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageChat {
    pub id: String,
    pub source_id: String,
    pub cursor: Option<String>,
    pub last_activity_ts: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillJob {
    pub job_id: String,
    pub source_id: String,
    pub chat_id: Option<String>,
    pub from_ts: Option<i64>,
    pub to_ts: Option<i64>,
    pub cursor: Option<String>,
    pub status: String,
    pub stats: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectStatsTotals {
    pub messages: i64,
    pub chars: i64,
    pub first_ts: Option<i64>,
    pub last_ts: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectParticipantStats {
    pub participant_id: String,
    pub display_name: Option<String>,
    pub username: Option<String>,
    pub messages: i64,
    pub chars: i64,
    pub first_ts: i64,
    pub last_ts: i64,
    /// Additive contribution from the optional knowledge_extractor plugin
    /// (authored facts of any kind); zero when the plugin is absent/disabled.
    pub facts: i64,
    pub decisions: i64,
    pub tasks: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectChatStats {
    pub chat_id: String,
    pub source_id: String,
    pub title: Option<String>,
    pub messages: i64,
    pub chars: i64,
    pub first_ts: i64,
    pub last_ts: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectStats {
    pub totals: ProjectStatsTotals,
    pub participants: Vec<ProjectParticipantStats>,
    pub top_chats: Vec<ProjectChatStats>,
}

const MESSAGE_COLUMNS: &str = "m.event_id, m.chat_id, m.sender_id, m.origin_server_ts, m.msg_type, m.text_body, m.reply_to_event_id, m.thread_root_id, m.is_edited, m.is_deleted, m.edit_ts, m.provenance, m.project_id, m.metadata";

type MessageRow = (
    String,
    String,
    Option<String>,
    i64,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
    bool,
    Option<i64>,
    String,
    Option<String>,
    Option<String>,
);

type ProjectRow = (String, String, String, i64, i64, i64);
type SourceRow = (String, String, Option<String>, i64, i64, i64);
type ChatSummaryRow = (String, String, Option<String>, String, Option<i64>, i64);
type AttachmentRow = (String, String, Option<String>, String, String, i64);
type ParticipantRow = (String, Option<String>, Option<String>, bool, Option<String>);
type CoverageChatRow = (String, String, Option<String>, Option<i64>);
type BackfillJobRow = (
    String,
    String,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<String>,
    String,
    Option<String>,
    String,
    String,
);
type ProjectParticipantRow = (String, Option<String>, Option<String>, i64, i64, i64, i64);
type ProjectChatRow = (String, String, Option<String>, i64, i64, i64, i64);
type ProjectTotalsRow = (i64, i64, Option<i64>, Option<i64>);

fn message_from_row(row: MessageRow) -> Message {
    Message {
        event_id: row.0,
        chat_id: row.1,
        sender_id: row.2,
        origin_server_ts: row.3,
        msg_type: row.4,
        text_body: row.5,
        reply_to_event_id: row.6,
        thread_root_id: row.7,
        is_edited: row.8,
        is_deleted: row.9,
        edit_ts: row.10,
        provenance: row.11,
        project_id: row.12,
        metadata: row.13,
    }
}

fn p(dialect: Dialect, index: usize) -> String {
    dialect.placeholder(index)
}

pub async fn list_projects(
    pool: &DbPool,
    status: Option<&str>,
) -> Result<Vec<ProjectSummary>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT p.project_id, p.name, p.status, \
         (SELECT COUNT(*) FROM project_chats pc WHERE pc.project_id = p.project_id), \
         (SELECT COUNT(*) FROM project_sources ps WHERE ps.project_id = p.project_id), \
         (SELECT COUNT(*) FROM messages m JOIN project_chats pc2 ON pc2.chat_id = m.chat_id WHERE pc2.project_id = p.project_id AND NOT m.is_deleted) \
         FROM projects p WHERE ({} IS NULL OR p.status = {}) ORDER BY p.name, p.project_id",
        p(d, 1),
        p(d, 2)
    );
    let rows: Vec<ProjectRow> = fetch_all_rows!(pool, &sql, ProjectRow, [status, status]);
    Ok(rows
        .into_iter()
        .map(
            |(id, name, status, chats, sources, messages)| ProjectSummary {
                id,
                name,
                status,
                chats,
                sources,
                messages,
            },
        )
        .collect())
}

pub async fn list_sources(
    pool: &DbPool,
    project_id: Option<&str>,
) -> Result<Vec<SourceSummary>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT s.source_id, s.source_type, s.display_name, \
         (SELECT COUNT(*) FROM chats c WHERE c.source_id = s.source_id), \
         (SELECT COUNT(*) FROM chats c WHERE c.source_id = s.source_id AND c.backfill_cursor IS NOT NULL), \
         (SELECT COUNT(*) FROM core_backfill_jobs j WHERE j.source_id = s.source_id) \
         FROM sources s \
         WHERE ({} IS NULL OR EXISTS (SELECT 1 FROM project_sources ps WHERE ps.source_id = s.source_id AND ps.project_id = {})) \
         ORDER BY s.source_id",
        p(d, 1),
        p(d, 2)
    );
    let rows: Vec<SourceRow> = fetch_all_rows!(pool, &sql, SourceRow, [project_id, project_id]);
    Ok(rows
        .into_iter()
        .map(
            |(id, source_type, display_name, chats, cursors, jobs)| SourceSummary {
                id,
                source_type,
                display_name,
                chats,
                cursors,
                jobs,
            },
        )
        .collect())
}

pub async fn list_chats(
    pool: &DbPool,
    project_id: Option<&str>,
    source_id: Option<&str>,
    chat_type: Option<&str>,
    cursor: Option<(i64, &str)>,
    limit: i64,
) -> Result<Vec<ChatSummary>, RepoError> {
    let d = pool.dialect();
    let (cursor_ts, cursor_id) = match cursor {
        Some((ts, id)) => (Some(ts), Some(id)),
        None => (None, None),
    };
    let sql = format!(
        "SELECT c.chat_id, c.source_id, c.title, c.chat_type, c.last_activity_ts, \
         (SELECT COUNT(*) FROM messages m WHERE m.chat_id = c.chat_id AND NOT m.is_deleted) \
         FROM chats c \
         WHERE ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = c.chat_id AND pc.project_id = {})) \
           AND ({} IS NULL OR c.source_id = {}) \
           AND ({} IS NULL OR c.chat_type = {}) \
           AND ({} IS NULL OR COALESCE(c.last_activity_ts, 0) < {} OR (COALESCE(c.last_activity_ts, 0) = {} AND c.chat_id < {})) \
         ORDER BY COALESCE(c.last_activity_ts, 0) DESC, c.chat_id DESC LIMIT {}",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5),
        p(d, 6),
        p(d, 7),
        p(d, 8),
        p(d, 9),
        p(d, 10),
        p(d, 11)
    );
    let rows: Vec<ChatSummaryRow> = fetch_all_rows!(
        pool,
        &sql,
        ChatSummaryRow,
        [
            project_id, project_id, source_id, source_id, chat_type, chat_type, cursor_ts,
            cursor_ts, cursor_ts, cursor_id, limit
        ]
    );
    Ok(rows
        .into_iter()
        .map(
            |(id, source_id, title, chat_type, last_activity_ts, msg_count)| ChatSummary {
                id,
                source_id,
                title,
                chat_type,
                last_activity_ts,
                msg_count,
            },
        )
        .collect())
}

#[allow(clippy::too_many_arguments)]
pub async fn list_messages(
    pool: &DbPool,
    chat_id: Option<&str>,
    project_id: Option<&str>,
    from_ts: Option<i64>,
    to_ts: Option<i64>,
    sender_id: Option<&str>,
    cursor: Option<(i64, &str)>,
    limit: i64,
) -> Result<Vec<Message>, RepoError> {
    let d = pool.dialect();
    let (cursor_ts, cursor_id) = match cursor {
        Some((ts, id)) => (Some(ts), Some(id)),
        None => (None, None),
    };
    let sql = format!(
        "SELECT {MESSAGE_COLUMNS} FROM messages m \
         WHERE NOT m.is_deleted \
           AND ({} IS NULL OR m.chat_id = {}) \
           AND ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = m.chat_id AND pc.project_id = {})) \
           AND ({} IS NULL OR m.origin_server_ts >= {}) \
           AND ({} IS NULL OR m.origin_server_ts <= {}) \
           AND ({} IS NULL OR m.sender_id = {}) \
           AND ({} IS NULL OR m.origin_server_ts > {} OR (m.origin_server_ts = {} AND m.event_id > {})) \
         ORDER BY m.origin_server_ts ASC, m.event_id ASC LIMIT {}",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5),
        p(d, 6),
        p(d, 7),
        p(d, 8),
        p(d, 9),
        p(d, 10),
        p(d, 11),
        p(d, 12),
        p(d, 13),
        p(d, 14),
        p(d, 15)
    );
    let rows: Vec<MessageRow> = fetch_all_rows!(
        pool,
        &sql,
        MessageRow,
        [
            chat_id, chat_id, project_id, project_id, from_ts, from_ts, to_ts, to_ts, sender_id,
            sender_id, cursor_ts, cursor_ts, cursor_ts, cursor_id, limit
        ]
    );
    Ok(rows.into_iter().map(message_from_row).collect())
}

pub async fn get_message(pool: &DbPool, event_id: &str) -> Result<Option<Message>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT {MESSAGE_COLUMNS} FROM messages m WHERE m.event_id = {}",
        p(d, 1)
    );
    let row: Option<MessageRow> = fetch_optional_row!(pool, &sql, MessageRow, [event_id]);
    Ok(row.map(message_from_row))
}

/// Return the searchable projection body for an event: `normalized_body`
/// when present, otherwise `text_body` (task 19 tool-noise policy).
pub async fn get_message_search_body(
    pool: &DbPool,
    event_id: &str,
) -> Result<Option<String>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT COALESCE(NULLIF(normalized_body, ''), text_body) FROM messages WHERE event_id = {}",
        p(d, 1)
    );
    let row: Option<(Option<String>,)> =
        fetch_optional_row!(pool, &sql, (Option<String>,), [event_id]);
    Ok(row.and_then(|row| row.0))
}

pub async fn attachments_for_event(
    pool: &DbPool,
    event_id: &str,
) -> Result<Vec<AttachmentRecord>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT a.attachment_id, a.sha256, a.filename, a.role, f.mime_type, f.size_bytes \
         FROM attachments a JOIN files f ON f.sha256 = a.sha256 \
         WHERE a.event_id = {} ORDER BY a.attachment_id",
        p(d, 1)
    );
    let rows: Vec<AttachmentRow> = fetch_all_rows!(pool, &sql, AttachmentRow, [event_id]);
    Ok(rows
        .into_iter()
        .map(
            |(attachment_id, sha256, filename, role, mime_type, size_bytes)| AttachmentRecord {
                attachment_id,
                sha256,
                filename,
                role,
                mime_type,
                size_bytes,
            },
        )
        .collect())
}

pub async fn context_before(
    pool: &DbPool,
    chat_id: &str,
    anchor_ts: i64,
    anchor_event_id: &str,
    limit: i64,
) -> Result<Vec<Message>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT {MESSAGE_COLUMNS} FROM messages m \
         WHERE NOT m.is_deleted AND m.chat_id = {} \
           AND (m.origin_server_ts < {} OR (m.origin_server_ts = {} AND m.event_id < {})) \
         ORDER BY m.origin_server_ts DESC, m.event_id DESC LIMIT {}",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5)
    );
    let rows: Vec<MessageRow> = fetch_all_rows!(
        pool,
        &sql,
        MessageRow,
        [chat_id, anchor_ts, anchor_ts, anchor_event_id, limit]
    );
    Ok(rows.into_iter().map(message_from_row).collect())
}

pub async fn context_after(
    pool: &DbPool,
    chat_id: &str,
    anchor_ts: i64,
    anchor_event_id: &str,
    limit: i64,
) -> Result<Vec<Message>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT {MESSAGE_COLUMNS} FROM messages m \
         WHERE NOT m.is_deleted AND m.chat_id = {} \
           AND (m.origin_server_ts > {} OR (m.origin_server_ts = {} AND m.event_id > {})) \
         ORDER BY m.origin_server_ts ASC, m.event_id ASC LIMIT {}",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5)
    );
    let rows: Vec<MessageRow> = fetch_all_rows!(
        pool,
        &sql,
        MessageRow,
        [chat_id, anchor_ts, anchor_ts, anchor_event_id, limit]
    );
    Ok(rows.into_iter().map(message_from_row).collect())
}

pub async fn thread_messages(
    pool: &DbPool,
    chat_id: &str,
    root_id: &str,
) -> Result<Vec<Message>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT {MESSAGE_COLUMNS} FROM messages m \
         WHERE NOT m.is_deleted AND m.chat_id = {} AND (m.thread_root_id = {} OR m.event_id = {}) \
         ORDER BY m.origin_server_ts ASC, m.event_id ASC",
        p(d, 1),
        p(d, 2),
        p(d, 3)
    );
    let rows: Vec<MessageRow> =
        fetch_all_rows!(pool, &sql, MessageRow, [chat_id, root_id, root_id]);
    Ok(rows.into_iter().map(message_from_row).collect())
}

pub async fn replies_to(
    pool: &DbPool,
    chat_id: &str,
    parent_id: &str,
) -> Result<Vec<Message>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT {MESSAGE_COLUMNS} FROM messages m \
         WHERE NOT m.is_deleted AND m.chat_id = {} AND m.reply_to_event_id = {} \
         ORDER BY m.origin_server_ts ASC, m.event_id ASC",
        p(d, 1),
        p(d, 2)
    );
    let rows: Vec<MessageRow> = fetch_all_rows!(pool, &sql, MessageRow, [chat_id, parent_id]);
    Ok(rows.into_iter().map(message_from_row).collect())
}

pub async fn list_participants(
    pool: &DbPool,
    chat_id: &str,
    project_id: Option<&str>,
    limit: i64,
) -> Result<Vec<ParticipantSummary>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT p.participant_id, p.display_name, p.username, p.is_bot, cp.role \
         FROM chat_participants cp JOIN participants p ON p.participant_id = cp.participant_id \
         WHERE cp.chat_id = {} \
           AND ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = cp.chat_id AND pc.project_id = {})) \
         ORDER BY p.participant_id LIMIT {}",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4)
    );
    let rows: Vec<ParticipantRow> = fetch_all_rows!(
        pool,
        &sql,
        ParticipantRow,
        [chat_id, project_id, project_id, limit]
    );
    Ok(rows
        .into_iter()
        .map(
            |(participant_id, display_name, username, is_bot, role)| ParticipantSummary {
                participant_id,
                display_name,
                username,
                is_bot,
                role,
            },
        )
        .collect())
}

pub async fn chat_message_count(pool: &DbPool, chat_id: &str) -> Result<i64, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT COUNT(*) FROM messages m WHERE m.chat_id = {} AND NOT m.is_deleted",
        p(d, 1)
    );
    Ok(fetch_one_scalar!(pool, &sql, i64, [chat_id]))
}

pub async fn chat_participant_count(pool: &DbPool, chat_id: &str) -> Result<i64, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT COUNT(*) FROM chat_participants cp WHERE cp.chat_id = {}",
        p(d, 1)
    );
    Ok(fetch_one_scalar!(pool, &sql, i64, [chat_id]))
}

pub async fn chat_project_ids(pool: &DbPool, chat_id: &str) -> Result<Vec<String>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT project_id FROM project_chats WHERE chat_id = {} ORDER BY project_id",
        p(d, 1)
    );
    let rows: Vec<String> = match pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_scalar(&sql)
                .bind(chat_id)
                .fetch_all(sqlite)
                .await?
        }
        DbPool::Postgres(postgres) => {
            sqlx::query_scalar(&sql)
                .bind(chat_id)
                .fetch_all(postgres)
                .await?
        }
        DbPool::MySql(mysql) => {
            sqlx::query_scalar(&sql)
                .bind(chat_id)
                .fetch_all(mysql)
                .await?
        }
    };
    Ok(rows)
}

pub async fn chat_in_project(
    pool: &DbPool,
    chat_id: &str,
    project_id: &str,
) -> Result<bool, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT COUNT(*) FROM project_chats WHERE chat_id = {} AND project_id = {}",
        p(d, 1),
        p(d, 2)
    );
    let count = fetch_one_scalar!(pool, &sql, i64, [chat_id, project_id]);
    Ok(count > 0)
}

fn chars_sum_expression(dialect: Dialect) -> String {
    match dialect {
        Dialect::MySql => "CAST(COALESCE(SUM(CASE WHEN m.text_body IS NULL THEN 0 ELSE CHAR_LENGTH(m.text_body) END), 0) AS SIGNED)".to_string(),
        Dialect::Postgres => "CAST(COALESCE(SUM(CASE WHEN m.text_body IS NULL THEN 0 ELSE LENGTH(m.text_body) END), 0) AS BIGINT)".to_string(),
        Dialect::Sqlite => "COALESCE(SUM(CASE WHEN m.text_body IS NULL THEN 0 ELSE LENGTH(m.text_body) END), 0)".to_string(),
    }
}

/// §13.2 project contribution stats. All queries filter through
/// `project_chats` (so multi-project chats count in each linked project) and
/// exclude deleted messages; date bounds are inclusive. `chars` is measured in
/// characters with a dialect-specific function (`length` on SQLite/PostgreSQL,
/// `CHAR_LENGTH` on MySQL).
pub async fn get_project_stats(
    pool: &DbPool,
    project_id: &str,
    from_ts: Option<i64>,
    to_ts: Option<i64>,
    top_chat_limit: i64,
) -> Result<ProjectStats, RepoError> {
    let d = pool.dialect();
    let chars = chars_sum_expression(d);
    let totals_sql = format!(
        "SELECT COUNT(*), {chars}, MIN(m.origin_server_ts), MAX(m.origin_server_ts) \
         FROM messages m JOIN project_chats pc ON pc.chat_id = m.chat_id \
         WHERE pc.project_id = {} AND NOT m.is_deleted \
           AND ({} IS NULL OR m.origin_server_ts >= {}) \
           AND ({} IS NULL OR m.origin_server_ts <= {})",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5)
    );
    let totals_row: ProjectTotalsRow = fetch_optional_row!(
        pool,
        &totals_sql,
        ProjectTotalsRow,
        [project_id, from_ts, from_ts, to_ts, to_ts]
    )
    .ok_or_else(|| RepoError::Sqlx(sqlx::Error::RowNotFound))?;
    let totals = ProjectStatsTotals {
        messages: totals_row.0,
        chars: totals_row.1,
        first_ts: totals_row.2,
        last_ts: totals_row.3,
    };

    let participants_sql = format!(
        "SELECT p.participant_id, p.display_name, p.username, COUNT(*) AS messages, {chars}, \
                MIN(m.origin_server_ts), MAX(m.origin_server_ts) \
         FROM messages m \
         JOIN project_chats pc ON pc.chat_id = m.chat_id \
         JOIN participants p ON p.participant_id = m.sender_id \
         WHERE pc.project_id = {} AND NOT m.is_deleted \
           AND ({} IS NULL OR m.origin_server_ts >= {}) \
           AND ({} IS NULL OR m.origin_server_ts <= {}) \
         GROUP BY p.participant_id, p.display_name, p.username \
         ORDER BY messages DESC, p.participant_id ASC",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5)
    );
    let participant_rows: Vec<ProjectParticipantRow> = fetch_all_rows!(
        pool,
        &participants_sql,
        ProjectParticipantRow,
        [project_id, from_ts, from_ts, to_ts, to_ts]
    );
    // Additive knowledge-plugin contribution per participant. The base §13.2
    // SQL above is untouched; when the plugin is not installed/enabled (or
    // tables are absent) every participant gets zero counts.
    let mut knowledge_counts: std::collections::HashMap<String, (i64, i64, i64)> =
        std::collections::HashMap::new();
    if crate::knowledge::knowledge_plugin_active(pool).await {
        let sql = format!(
            "SELECT r.source_id, f.kind, COUNT(DISTINCT f.fact_id) \
             FROM knowledge_extractor_relations r \
             JOIN knowledge_extractor_facts f \
               ON f.fact_id = r.target_id AND f.project_id = r.project_id \
             WHERE r.project_id = {} \
               AND r.source_type = 'participant' \
               AND r.target_type = 'fact' \
               AND r.relation_type = 'authored' \
               AND ({} IS NULL OR (f.event_ts IS NOT NULL AND f.event_ts >= {})) \
               AND ({} IS NULL OR (f.event_ts IS NOT NULL AND f.event_ts <= {})) \
             GROUP BY r.source_id, f.kind",
            p(d, 1),
            p(d, 2),
            p(d, 3),
            p(d, 4),
            p(d, 5)
        );
        let rows: Vec<(String, String, i64)> = fetch_all_rows!(
            pool,
            &sql,
            (String, String, i64),
            [project_id, from_ts, from_ts, to_ts, to_ts]
        );
        for (participant_id, kind, count) in rows {
            let entry = knowledge_counts.entry(participant_id).or_insert((0, 0, 0));
            entry.0 += count;
            match kind.as_str() {
                "decision" => entry.1 += count,
                "task" => entry.2 += count,
                _ => {}
            }
        }
    }
    let participants = participant_rows
        .into_iter()
        .map(
            |(participant_id, display_name, username, messages, chars, first_ts, last_ts)| {
                let (facts, decisions, tasks) = knowledge_counts
                    .get(&participant_id)
                    .copied()
                    .unwrap_or((0, 0, 0));
                ProjectParticipantStats {
                    participant_id,
                    display_name,
                    username,
                    messages,
                    chars,
                    first_ts,
                    last_ts,
                    facts,
                    decisions,
                    tasks,
                }
            },
        )
        .collect();

    let chats_sql = format!(
        "SELECT c.chat_id, c.source_id, c.title, COUNT(*) AS messages, {chars}, \
                MIN(m.origin_server_ts), MAX(m.origin_server_ts) \
         FROM messages m \
         JOIN project_chats pc ON pc.chat_id = m.chat_id \
         JOIN chats c ON c.chat_id = m.chat_id \
         WHERE pc.project_id = {} AND NOT m.is_deleted \
           AND ({} IS NULL OR m.origin_server_ts >= {}) \
           AND ({} IS NULL OR m.origin_server_ts <= {}) \
         GROUP BY c.chat_id, c.source_id, c.title \
         ORDER BY messages DESC, c.chat_id ASC LIMIT {}",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5),
        p(d, 6)
    );
    let chat_rows: Vec<ProjectChatRow> = fetch_all_rows!(
        pool,
        &chats_sql,
        ProjectChatRow,
        [project_id, from_ts, from_ts, to_ts, to_ts, top_chat_limit]
    );
    let top_chats = chat_rows
        .into_iter()
        .map(
            |(chat_id, source_id, title, messages, chars, first_ts, last_ts)| ProjectChatStats {
                chat_id,
                source_id,
                title,
                messages,
                chars,
                first_ts,
                last_ts,
            },
        )
        .collect();

    Ok(ProjectStats {
        totals,
        participants,
        top_chats,
    })
}

pub async fn list_coverage_chats(
    pool: &DbPool,
    source_id: Option<&str>,
    chat_id: Option<&str>,
    project_id: Option<&str>,
) -> Result<Vec<CoverageChat>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT c.chat_id, c.source_id, c.backfill_cursor, c.last_activity_ts FROM chats c \
         WHERE ({} IS NULL OR c.source_id = {}) AND ({} IS NULL OR c.chat_id = {}) \
           AND ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = c.chat_id AND pc.project_id = {})) \
         ORDER BY c.chat_id",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5),
        p(d, 6)
    );
    let rows: Vec<CoverageChatRow> = fetch_all_rows!(
        pool,
        &sql,
        CoverageChatRow,
        [
            source_id, source_id, chat_id, chat_id, project_id, project_id
        ]
    );
    Ok(rows
        .into_iter()
        .map(|(id, source_id, cursor, last_activity_ts)| CoverageChat {
            id,
            source_id,
            cursor,
            last_activity_ts,
        })
        .collect())
}

pub async fn list_backfill_jobs(
    pool: &DbPool,
    source_id: Option<&str>,
    chat_id: Option<&str>,
    project_id: Option<&str>,
) -> Result<Vec<BackfillJob>, RepoError> {
    let d = pool.dialect();
    let sql = format!(
        "SELECT j.job_id, j.source_id, j.chat_id, j.from_ts, j.to_ts, j.job_cursor, j.status, j.stats, j.created_at, j.updated_at \
         FROM core_backfill_jobs j \
         WHERE ({} IS NULL OR j.source_id = {}) AND ({} IS NULL OR j.chat_id = {}) \
           AND ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = j.chat_id AND pc.project_id = {}) \
                OR (j.chat_id IS NULL AND EXISTS (SELECT 1 FROM project_sources ps WHERE ps.source_id = j.source_id AND ps.project_id = {}))) \
         ORDER BY j.created_at, j.job_id",
        p(d, 1),
        p(d, 2),
        p(d, 3),
        p(d, 4),
        p(d, 5),
        p(d, 6),
        p(d, 7)
    );
    let rows: Vec<BackfillJobRow> = fetch_all_rows!(
        pool,
        &sql,
        BackfillJobRow,
        [
            source_id, source_id, chat_id, chat_id, project_id, project_id, project_id
        ]
    );
    Ok(rows
        .into_iter()
        .map(
            |(
                job_id,
                source_id,
                chat_id,
                from_ts,
                to_ts,
                cursor,
                status,
                stats,
                created_at,
                updated_at,
            )| BackfillJob {
                job_id,
                source_id,
                chat_id,
                from_ts,
                to_ts,
                cursor,
                status,
                stats,
                created_at,
                updated_at,
            },
        )
        .collect())
}
