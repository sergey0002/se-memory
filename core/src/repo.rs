//! Small, parameterized repositories for the core schema (task 03).
//!
//! SQL statements are dispatched through [`DbPool`]. FTS errors or an FTS
//! query with no results fall back to `LIKE`, which is portable but slower on
//! large message tables. Snippets are always cut from `text_body` in Rust.

use crate::db::{DbError, DbPool, Dialect, is_mysql_duplicate};

macro_rules! execute_bound {
    ($pool:expr, $sql:expr, [$($value:expr),* $(,)?]) => {{
        match $pool {
            DbPool::Sqlite(pool) => {
                let query = sqlx::query($sql)$(.bind($value))*;
                query.execute(pool).await.map(|result| result.rows_affected())?
            }
            DbPool::Postgres(pool) => {
                let query = sqlx::query($sql)$(.bind($value))*;
                query.execute(pool).await.map(|result| result.rows_affected())?
            }
            DbPool::MySql(pool) => {
                let query = sqlx::query($sql)$(.bind($value))*;
                query.execute(pool).await.map(|result| result.rows_affected())?
            }
        }
    }};
}

macro_rules! upsert_source_tx {
    ($tx:expr, $dialect:expr, $source:expr) => {{
        let exists_sql = format!(
            "SELECT source_id FROM sources WHERE source_id = {}",
            $dialect.placeholder(1)
        );
        let existing: Option<String> = sqlx::query_scalar(&exists_sql)
            .bind(&$source.source_id)
            .fetch_optional(&mut **$tx)
            .await?;
        let conflict_cols: &[&str] = if existing.is_some() {
            &["source_id"]
        } else if $source.external_id.is_some() {
            &["source_type", "external_id"]
        } else {
            &["source_id"]
        };
        let (_, conflict) = $dialect.upsert_clause(
            conflict_cols,
            &[
                "external_id",
                "display_name",
                "avatar_sha256",
                "config",
                "updated_at",
            ],
            false,
        )?;
        let sql = format!(
            "INSERT INTO sources (source_id, source_type, external_id, display_name, avatar_sha256, config, created_at, updated_at) VALUES ({}) {conflict}",
            placeholders($dialect, 8)
        );
        sqlx::query(&sql)
            .bind(&$source.source_id)
            .bind(&$source.source_type)
            .bind($source.external_id.as_deref())
            .bind($source.display_name.as_deref())
            .bind($source.avatar_sha256.as_deref())
            .bind($source.config.as_deref())
            .bind(&$source.created_at)
            .bind(&$source.updated_at)
            .execute(&mut **$tx)
            .await?;
    }};
}

macro_rules! upsert_appservice_tx {
    ($tx:expr, $sql:expr, $appservice:expr) => {{
        sqlx::query($sql)
            .bind(&$appservice.token_hash)
            .bind(&$appservice.source_id)
            .bind(&$appservice.appservice_id)
            .bind(&$appservice.connector)
            .bind(&$appservice.sender_localpart)
            .bind(&$appservice.namespaces)
            .bind(&$appservice.registered_at)
            .execute(&mut **$tx)
            .await?;
    }};
}

macro_rules! insert_message_tx {
    ($tx:expr, $sql:expr, $m:expr) => {{
        sqlx::query($sql)
            .bind(&$m.event_id)
            .bind(&$m.chat_id)
            .bind($m.sender_id.as_deref())
            .bind($m.origin_server_ts)
            .bind(&$m.msg_type)
            .bind($m.text_body.as_deref())
            .bind($m.reply_to_event_id.as_deref())
            .bind($m.thread_root_id.as_deref())
            .bind($m.is_edited)
            .bind($m.is_deleted)
            .bind($m.edit_ts)
            .bind(&$m.provenance)
            .bind($m.project_id.as_deref())
            .bind($m.metadata.as_deref())
            .execute(&mut **$tx)
            .await?
    }};
}

macro_rules! insert_event_tx {
    ($dialect:expr, $tx:expr, $event:expr) => {{
        if $dialect == Dialect::MySql {
            let existing: Option<String> = sqlx::query_scalar(&format!(
                "SELECT event_id FROM events WHERE event_id = {} FOR UPDATE",
                $dialect.placeholder(1)
            ))
            .bind(&$event.event_id)
            .fetch_optional(&mut **$tx)
            .await?;
            if existing.is_some() {
                false
            } else {
                let sql = format!(
                    "INSERT INTO events (event_id, chat_id, sender_id, event_type, origin_server_ts, received_at, provenance, json) VALUES ({})",
                    placeholders($dialect, 8)
                );
                sqlx::query(&sql)
                    .bind(&$event.event_id)
                    .bind(&$event.chat_id)
                    .bind($event.sender_id.as_deref())
                    .bind(&$event.event_type)
                    .bind($event.origin_server_ts)
                    .bind(&$event.received_at)
                    .bind(&$event.provenance)
                    .bind(&$event.json)
                    .execute(&mut **$tx)
                    .await?;
                true
            }
        } else {
            let sql = format!(
                "INSERT INTO events (event_id, chat_id, sender_id, event_type, origin_server_ts, received_at, provenance, json) VALUES ({}) {} RETURNING event_id",
                placeholders($dialect, 8),
                conflict_nothing($dialect, &["event_id"])
            );
            let stored: Option<String> = sqlx::query_scalar(&sql)
                .bind(&$event.event_id)
                .bind(&$event.chat_id)
                .bind($event.sender_id.as_deref())
                .bind(&$event.event_type)
                .bind($event.origin_server_ts)
                .bind(&$event.received_at)
                .bind(&$event.provenance)
                .bind(&$event.json)
                .fetch_optional(&mut **$tx)
                .await?;
            stored.is_some()
        }
    }};
}

/// Robust "insert if absent" for a table with a single text primary key.
/// SQLite/PostgreSQL use RETURNING + ON CONFLICT DO NOTHING; MySQL runs a
/// plain INSERT (no ON DUPLICATE KEY/INSERT IGNORE) and maps only
/// `ER_DUP_ENTRY` (1062) to `false`, so FK and other errors still surface.
macro_rules! insert_new_bool {
    ($pool:expr, $dialect:expr, $table:literal, $cols:literal, $ph_count:expr, $pk:literal, $returning:literal, [$($val:expr),* $(,)?]) => {{
        let dialect = $dialect;
        let base = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            $table,
            $cols,
            placeholders(dialect, $ph_count)
        );
        match $pool {
            DbPool::Sqlite(pool) => {
                let sql = format!(
                    "{base} {} RETURNING {}",
                    conflict_nothing(dialect, &[$pk]),
                    $returning
                );
                let q = sqlx::query_scalar::<_, String>(&sql)$(.bind($val))*;
                q.fetch_optional(pool).await?.is_some()
            }
            DbPool::Postgres(pool) => {
                let sql = format!(
                    "{base} {} RETURNING {}",
                    conflict_nothing(dialect, &[$pk]),
                    $returning
                );
                let q = sqlx::query_scalar::<_, String>(&sql)$(.bind($val))*;
                q.fetch_optional(pool).await?.is_some()
            }
            DbPool::MySql(pool) => {
                let q = sqlx::query(&base)$(.bind($val))*;
                match q.execute(pool).await {
                    Ok(_) => true,
                    Err(error) if is_mysql_duplicate(&error) => false,
                    Err(error) => return Err(error.into()),
                }
            }
        }
    }};
}

#[derive(Debug, thiserror::Error)]
pub enum RepoError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error("event and message event_id must match")]
    EventIdMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub source_id: String,
    pub source_type: String,
    pub external_id: Option<String>,
    pub display_name: Option<String>,
    pub avatar_sha256: Option<String>,
    pub config: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chat {
    pub chat_id: String,
    pub source_id: String,
    pub external_id: Option<String>,
    pub chat_type: String,
    pub title: Option<String>,
    pub topic: Option<String>,
    pub avatar_sha256: Option<String>,
    pub is_archived: bool,
    pub last_activity_ts: Option<i64>,
    pub backfill_cursor: Option<String>,
    pub metadata: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Participant {
    pub participant_id: String,
    pub source_id: String,
    pub external_id: Option<String>,
    pub display_name: Option<String>,
    pub username: Option<String>,
    pub avatar_sha256: Option<String>,
    pub is_bot: bool,
    pub metadata: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub event_id: String,
    pub chat_id: String,
    pub sender_id: Option<String>,
    pub event_type: String,
    pub origin_server_ts: i64,
    pub received_at: String,
    pub provenance: String,
    pub json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub event_id: String,
    pub chat_id: String,
    pub sender_id: Option<String>,
    pub origin_server_ts: i64,
    pub msg_type: String,
    pub text_body: Option<String>,
    pub reply_to_event_id: Option<String>,
    pub thread_root_id: Option<String>,
    pub is_edited: bool,
    pub is_deleted: bool,
    pub edit_ts: Option<i64>,
    pub provenance: String,
    pub project_id: Option<String>,
    pub metadata: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRecord {
    pub sha256: String,
    pub disk_path: String,
    pub thumb_path: Option<String>,
    pub mime_type: String,
    pub size_bytes: i64,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub duration_ms: Option<i32>,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaFile {
    pub sha256: String,
    pub disk_path: String,
    pub mime_type: String,
    pub size_bytes: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attachment {
    pub attachment_id: String,
    pub event_id: String,
    pub sha256: String,
    pub filename: Option<String>,
    pub role: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Appservice {
    /// SHA-256 of the as_token; raw tokens are never stored.
    pub token_hash: String,
    pub source_id: String,
    pub appservice_id: String,
    pub connector: String,
    pub sender_localpart: String,
    pub namespaces: String,
    pub registered_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendTxn {
    pub token_hash: String,
    pub user_id: String,
    pub room_id: String,
    pub event_type: String,
    pub txn_id: String,
    pub event_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MessageFilters {
    pub chat_id: Option<String>,
    pub project_id: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    pub event_id: String,
    /// Backend rank (SQLite BM25 is negative; higher PostgreSQL/MySQL is better).
    pub score: f64,
    pub snippet: String,
}

/// Extended search filters used by the MCP read side (task 15): chat/project
/// scope plus an inclusive event-time range. The provider only returns
/// `event_id` + backend score; snippets are assembled by the application.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SearchFilters {
    pub chat_id: Option<String>,
    pub project_id: Option<String>,
    pub from_ts: Option<i64>,
    pub to_ts: Option<i64>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchMatch {
    pub event_id: String,
    pub score: f64,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct SearchOutcome {
    pub matches: Vec<SearchMatch>,
    /// True when the slow portable LIKE fallback answered the query.
    pub fallback: bool,
}

pub struct Repository<'a> {
    pool: &'a DbPool,
}

impl<'a> Repository<'a> {
    pub fn new(pool: &'a DbPool) -> Self {
        Self { pool }
    }

    /// Check whether a row with the given primary key already exists.
    /// Table/column names are internal literals, never user input.
    async fn exists_by_pk(&self, table: &str, pk_col: &str, pk: &str) -> Result<bool, RepoError> {
        let sql = format!(
            "SELECT {pk_col} FROM {table} WHERE {pk_col} = {}",
            self.pool.dialect().placeholder(1)
        );
        let row: Option<String> = match self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(pk)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(pk)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_scalar(&sql)
                    .bind(pk)
                    .fetch_optional(pool)
                    .await?
            }
        };
        Ok(row.is_some())
    }

    pub async fn upsert_source(&self, source: &Source) -> Result<(), RepoError> {
        let dialect = self.pool.dialect();
        // If the PK row already exists (possibly with NULL or a different
        // external_id), conflict on the PK so the update can set
        // external_id. Otherwise an incoming external_id targets the unique
        // natural key; NULL does not collide in UNIQUE indexes, so use the PK.
        let existing = self
            .exists_by_pk("sources", "source_id", &source.source_id)
            .await?;
        let conflict_cols: &[&str] = if existing {
            &["source_id"]
        } else if source.external_id.is_some() {
            &["source_type", "external_id"]
        } else {
            &["source_id"]
        };
        let (_, conflict) = dialect.upsert_clause(
            conflict_cols,
            &[
                "external_id",
                "display_name",
                "avatar_sha256",
                "config",
                "updated_at",
            ],
            false,
        )?;
        let sql = format!(
            "INSERT INTO sources (source_id, source_type, external_id, display_name, avatar_sha256, config, created_at, updated_at) VALUES ({}) {conflict}",
            placeholders(dialect, 8)
        );
        execute_bound!(
            self.pool,
            &sql,
            [
                &source.source_id,
                &source.source_type,
                source.external_id.as_deref(),
                source.display_name.as_deref(),
                source.avatar_sha256.as_deref(),
                source.config.as_deref(),
                &source.created_at,
                &source.updated_at
            ]
        );
        Ok(())
    }

    pub async fn upsert_chat(&self, chat: &Chat) -> Result<(), RepoError> {
        let dialect = self.pool.dialect();
        let existing = self.exists_by_pk("chats", "chat_id", &chat.chat_id).await?;
        let conflict_cols: &[&str] = if existing {
            &["chat_id"]
        } else if chat.external_id.is_some() {
            &["source_id", "external_id"]
        } else {
            &["chat_id"]
        };
        let (_, conflict) = dialect.upsert_clause(
            conflict_cols,
            &[
                "external_id",
                "chat_type",
                "title",
                "topic",
                "avatar_sha256",
                "is_archived",
                "last_activity_ts",
                "backfill_cursor",
                "metadata",
                "updated_at",
            ],
            false,
        )?;
        let sql = format!(
            "INSERT INTO chats (chat_id, source_id, external_id, chat_type, title, topic, avatar_sha256, is_archived, last_activity_ts, backfill_cursor, metadata, created_at, updated_at) VALUES ({}) {conflict}",
            placeholders(dialect, 13)
        );
        execute_bound!(
            self.pool,
            &sql,
            [
                &chat.chat_id,
                &chat.source_id,
                chat.external_id.as_deref(),
                &chat.chat_type,
                chat.title.as_deref(),
                chat.topic.as_deref(),
                chat.avatar_sha256.as_deref(),
                chat.is_archived,
                chat.last_activity_ts,
                chat.backfill_cursor.as_deref(),
                chat.metadata.as_deref(),
                &chat.created_at,
                &chat.updated_at
            ]
        );
        Ok(())
    }

    pub async fn upsert_participant(&self, p: &Participant) -> Result<(), RepoError> {
        let dialect = self.pool.dialect();
        let existing = self
            .exists_by_pk("participants", "participant_id", &p.participant_id)
            .await?;
        let conflict_cols: &[&str] = if existing {
            &["participant_id"]
        } else if p.external_id.is_some() {
            &["source_id", "external_id"]
        } else {
            &["participant_id"]
        };
        let (_, conflict) = dialect.upsert_clause(
            conflict_cols,
            &[
                "external_id",
                "display_name",
                "username",
                "avatar_sha256",
                "is_bot",
                "metadata",
                "updated_at",
            ],
            false,
        )?;
        let sql = format!(
            "INSERT INTO participants (participant_id, source_id, external_id, display_name, username, avatar_sha256, is_bot, metadata, created_at, updated_at) VALUES ({}) {conflict}",
            placeholders(dialect, 10)
        );
        execute_bound!(
            self.pool,
            &sql,
            [
                &p.participant_id,
                &p.source_id,
                p.external_id.as_deref(),
                p.display_name.as_deref(),
                p.username.as_deref(),
                p.avatar_sha256.as_deref(),
                p.is_bot,
                p.metadata.as_deref(),
                &p.created_at,
                &p.updated_at
            ]
        );
        Ok(())
    }

    /// Fetch a participant by its source-local Matrix user ID.
    pub async fn get_participant(
        &self,
        source_id: &str,
        external_id: &str,
    ) -> Result<Option<Participant>, RepoError> {
        let sql = format!(
            "SELECT participant_id, source_id, external_id, display_name, username, avatar_sha256, is_bot, metadata, created_at, updated_at FROM participants WHERE source_id = {} AND external_id = {}",
            self.pool.dialect().placeholder(1),
            self.pool.dialect().placeholder(2)
        );
        let row: Option<ParticipantRow> = match self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(source_id)
                    .bind(external_id)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(source_id)
                    .bind(external_id)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(source_id)
                    .bind(external_id)
                    .fetch_optional(pool)
                    .await?
            }
        };
        Ok(row.map(
            |(
                participant_id,
                source_id,
                external_id,
                display_name,
                username,
                avatar_sha256,
                is_bot,
                metadata,
                created_at,
                updated_at,
            )| Participant {
                participant_id,
                source_id,
                external_id,
                display_name,
                username,
                avatar_sha256,
                is_bot,
                metadata,
                created_at,
                updated_at,
            },
        ))
    }

    /// Return all chats owned by an appservice source.
    pub async fn list_chats_by_source(&self, source_id: &str) -> Result<Vec<Chat>, RepoError> {
        let sql = format!(
            "SELECT chat_id, source_id, external_id, chat_type, title, topic, avatar_sha256, is_archived, last_activity_ts, backfill_cursor, metadata, created_at, updated_at FROM chats WHERE source_id = {} ORDER BY created_at, chat_id",
            self.pool.dialect().placeholder(1)
        );
        let rows: Vec<ChatRow> = match self.pool {
            DbPool::Sqlite(pool) => sqlx::query_as(&sql).bind(source_id).fetch_all(pool).await?,
            DbPool::Postgres(pool) => sqlx::query_as(&sql).bind(source_id).fetch_all(pool).await?,
            DbPool::MySql(pool) => sqlx::query_as(&sql).bind(source_id).fetch_all(pool).await?,
        };
        Ok(rows.into_iter().map(chat_from_tuple).collect())
    }

    /// Insert the event and its read-side message projection atomically.
    /// Returns false for a repeated event ID and leaves the existing projection
    /// untouched.
    pub async fn insert_event_and_message(
        &self,
        event: &Event,
        message: &Message,
    ) -> Result<bool, RepoError> {
        if event.event_id != message.event_id {
            return Err(RepoError::EventIdMismatch);
        }
        let dialect = self.pool.dialect();
        let message_sql = format!(
            "INSERT INTO messages (event_id, chat_id, sender_id, origin_server_ts, msg_type, text_body, reply_to_event_id, thread_root_id, is_edited, is_deleted, edit_ts, provenance, project_id, metadata) VALUES ({}) {}",
            placeholders(dialect, 14),
            conflict_nothing(dialect, &["event_id"])
        );

        match self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                if !insert_event_tx!(dialect, &mut tx, event) {
                    tx.rollback().await?;
                    return Ok(false);
                }
                insert_message_tx!(&mut tx, &message_sql, message);
                tx.commit().await?;
                Ok(true)
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                if !insert_event_tx!(dialect, &mut tx, event) {
                    tx.rollback().await?;
                    return Ok(false);
                }
                insert_message_tx!(&mut tx, &message_sql, message);
                tx.commit().await?;
                Ok(true)
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                if !insert_event_tx!(dialect, &mut tx, event) {
                    tx.rollback().await?;
                    return Ok(false);
                }
                insert_message_tx!(&mut tx, &message_sql, message);
                tx.commit().await?;
                Ok(true)
            }
        }
    }

    pub async fn insert_file(&self, file: &FileRecord) -> Result<bool, RepoError> {
        let dialect = self.pool.dialect();
        Ok(insert_new_bool!(
            self.pool,
            dialect,
            "files",
            "sha256, disk_path, thumb_path, mime_type, size_bytes, width, height, duration_ms, created_at",
            9,
            "sha256",
            "sha256",
            [
                &file.sha256,
                &file.disk_path,
                file.thumb_path.as_deref(),
                &file.mime_type,
                file.size_bytes,
                file.width,
                file.height,
                file.duration_ms,
                &file.created_at
            ]
        ))
    }

    /// Fetch the full `files` row by content hash. Used by the media module to
    /// derive thumbnails/metadata without touching immutable CAS fields.
    pub async fn get_file(&self, sha256: &str) -> Result<Option<FileRecord>, RepoError> {
        let sql = format!(
            "SELECT sha256, disk_path, thumb_path, mime_type, size_bytes, width, height, duration_ms, created_at FROM files WHERE sha256 = {}",
            self.pool.dialect().placeholder(1)
        );
        let row: Option<FileRow> = match self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(sha256)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(sha256)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(sha256)
                    .fetch_optional(pool)
                    .await?
            }
        };
        Ok(row.map(
            |(
                sha256,
                disk_path,
                thumb_path,
                mime_type,
                size_bytes,
                width,
                height,
                duration_ms,
                created_at,
            )| FileRecord {
                sha256,
                disk_path,
                thumb_path,
                mime_type,
                size_bytes,
                width,
                height,
                duration_ms,
                created_at,
            },
        ))
    }

    /// Update only derived media metadata on an existing `files` row. Immutable
    /// CAS fields (`sha256`, `size_bytes`, `disk_path`, `created_at`) are never
    /// modified. Returns whether the row existed.
    pub async fn update_file_media(
        &self,
        sha256: &str,
        mime_type: &str,
        thumb_path: Option<&str>,
        width: Option<i32>,
        height: Option<i32>,
        duration_ms: Option<i32>,
    ) -> Result<bool, RepoError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "UPDATE files SET thumb_path = {}, mime_type = {}, width = {}, height = {}, duration_ms = {} WHERE sha256 = {}",
            dialect.placeholder(1),
            dialect.placeholder(2),
            dialect.placeholder(3),
            dialect.placeholder(4),
            dialect.placeholder(5),
            dialect.placeholder(6)
        );
        let affected = execute_bound!(
            self.pool,
            &sql,
            [thumb_path, mime_type, width, height, duration_ms, sha256]
        );
        Ok(affected > 0)
    }

    /// Map an MXC URI to a stored CAS file; mxc is unique and sha256 is FK
    /// checked by the schema.
    pub async fn upsert_media_map(&self, mxc: &str, sha256: &str) -> Result<(), RepoError> {
        let dialect = self.pool.dialect();
        let (_, conflict) = dialect.upsert_clause(&["mxc"], &["sha256"], false)?;
        let sql = format!(
            "INSERT INTO core_media_map (mxc, sha256) VALUES ({}, {}) {conflict}",
            dialect.placeholder(1),
            dialect.placeholder(2)
        );
        execute_bound!(self.pool, &sql, [mxc, sha256]);
        Ok(())
    }

    pub async fn get_media_file(&self, mxc: &str) -> Result<Option<MediaFile>, RepoError> {
        let sql = format!(
            "SELECT f.sha256, f.disk_path, f.mime_type, f.size_bytes FROM core_media_map m JOIN files f ON f.sha256 = m.sha256 WHERE m.mxc = {}",
            self.pool.dialect().placeholder(1)
        );
        let row: Option<(String, String, String, i64)> = match self.pool {
            DbPool::Sqlite(pool) => sqlx::query_as(&sql).bind(mxc).fetch_optional(pool).await?,
            DbPool::Postgres(pool) => sqlx::query_as(&sql).bind(mxc).fetch_optional(pool).await?,
            DbPool::MySql(pool) => sqlx::query_as(&sql).bind(mxc).fetch_optional(pool).await?,
        };
        Ok(
            row.map(|(sha256, disk_path, mime_type, size_bytes)| MediaFile {
                sha256,
                disk_path,
                mime_type,
                size_bytes,
            }),
        )
    }

    pub async fn insert_attachment(&self, attachment: &Attachment) -> Result<bool, RepoError> {
        let dialect = self.pool.dialect();
        Ok(insert_new_bool!(
            self.pool,
            dialect,
            "attachments",
            "attachment_id, event_id, sha256, filename, role",
            5,
            "attachment_id",
            "attachment_id",
            [
                &attachment.attachment_id,
                &attachment.event_id,
                &attachment.sha256,
                attachment.filename.as_deref(),
                &attachment.role
            ]
        ))
    }

    pub async fn upsert_appservice(&self, appservice: &Appservice) -> Result<(), RepoError> {
        let dialect = self.pool.dialect();
        let (_, conflict) = dialect.upsert_clause(
            &["token_hash"],
            &[
                "source_id",
                "appservice_id",
                "connector",
                "sender_localpart",
                "namespaces",
                "registered_at",
            ],
            false,
        )?;
        let sql = format!(
            "INSERT INTO core_appservices (token_hash, source_id, appservice_id, connector, sender_localpart, namespaces, registered_at) VALUES ({}) {conflict}",
            placeholders(dialect, 7)
        );
        execute_bound!(
            self.pool,
            &sql,
            [
                &appservice.token_hash,
                &appservice.source_id,
                &appservice.appservice_id,
                &appservice.connector,
                &appservice.sender_localpart,
                &appservice.namespaces,
                &appservice.registered_at
            ]
        );
        Ok(())
    }

    /// Atomically replace the appservice registry with the given source and
    /// appservice rows: delete old `core_appservices` entries, then upsert all
    /// sources and appservices in one transaction. Any SQL failure rolls the
    /// whole replacement back, leaving the previous registry intact.
    pub async fn replace_appservice_registry(
        &self,
        entries: &[(Source, Appservice)],
    ) -> Result<(), RepoError> {
        let dialect = self.pool.dialect();
        let (_, conflict) = dialect.upsert_clause(
            &["token_hash"],
            &[
                "source_id",
                "appservice_id",
                "connector",
                "sender_localpart",
                "namespaces",
                "registered_at",
            ],
            false,
        )?;
        let appservice_sql = format!(
            "INSERT INTO core_appservices (token_hash, source_id, appservice_id, connector, sender_localpart, namespaces, registered_at) VALUES ({}) {conflict}",
            placeholders(dialect, 7)
        );

        match self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                sqlx::query("DELETE FROM core_appservices")
                    .execute(&mut *tx)
                    .await?;
                for (source, appservice) in entries {
                    upsert_source_tx!(&mut tx, dialect, source);
                    upsert_appservice_tx!(&mut tx, &appservice_sql, appservice);
                }
                tx.commit().await?;
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::query("DELETE FROM core_appservices")
                    .execute(&mut *tx)
                    .await?;
                for (source, appservice) in entries {
                    upsert_source_tx!(&mut tx, dialect, source);
                    upsert_appservice_tx!(&mut tx, &appservice_sql, appservice);
                }
                tx.commit().await?;
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::query("DELETE FROM core_appservices")
                    .execute(&mut *tx)
                    .await?;
                for (source, appservice) in entries {
                    upsert_source_tx!(&mut tx, dialect, source);
                    upsert_appservice_tx!(&mut tx, &appservice_sql, appservice);
                }
                tx.commit().await?;
            }
        }
        Ok(())
    }

    /// Fetch an appservice registration by the SHA-256 hash of its as_token.
    /// Callers must never pass or log the plaintext token beyond the hash step.
    pub async fn get_appservice_by_token_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<Appservice>, RepoError> {
        let sql = format!(
            "SELECT token_hash, source_id, appservice_id, connector, sender_localpart, namespaces, registered_at FROM core_appservices WHERE token_hash = {}",
            self.pool.dialect().placeholder(1)
        );
        let row: Option<(String, String, String, String, String, String, String)> = match self.pool
        {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(token_hash)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(token_hash)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(token_hash)
                    .fetch_optional(pool)
                    .await?
            }
        };
        Ok(row.map(
            |(
                token_hash,
                source_id,
                appservice_id,
                connector,
                sender_localpart,
                namespaces,
                registered_at,
            )| Appservice {
                token_hash,
                source_id,
                appservice_id,
                connector,
                sender_localpart,
                namespaces,
                registered_at,
            },
        ))
    }

    /// Insert a Matrix client send transaction key. False means it was already
    /// seen (idempotent response path for task 05).
    pub async fn insert_send_txn(&self, send: &SendTxn) -> Result<bool, RepoError> {
        let dialect = self.pool.dialect();
        match self.pool {
            DbPool::Sqlite(pool) => {
                let sql = format!(
                    "INSERT INTO core_send_txns (token_hash, user_id, room_id, event_type, txn_id, event_id) VALUES ({}) {} RETURNING txn_id",
                    placeholders(dialect, 6),
                    conflict_nothing(
                        dialect,
                        &["token_hash", "user_id", "room_id", "event_type", "txn_id"]
                    )
                );
                let stored: Option<String> = sqlx::query_scalar(&sql)
                    .bind(&send.token_hash)
                    .bind(&send.user_id)
                    .bind(&send.room_id)
                    .bind(&send.event_type)
                    .bind(&send.txn_id)
                    .bind(send.event_id.as_deref())
                    .fetch_optional(pool)
                    .await?;
                Ok(stored.is_some())
            }
            DbPool::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO core_send_txns (token_hash, user_id, room_id, event_type, txn_id, event_id) VALUES ({}) {} RETURNING txn_id",
                    placeholders(dialect, 6),
                    conflict_nothing(
                        dialect,
                        &["token_hash", "user_id", "room_id", "event_type", "txn_id"]
                    )
                );
                let stored: Option<String> = sqlx::query_scalar(&sql)
                    .bind(&send.token_hash)
                    .bind(&send.user_id)
                    .bind(&send.room_id)
                    .bind(&send.event_type)
                    .bind(&send.txn_id)
                    .bind(send.event_id.as_deref())
                    .fetch_optional(pool)
                    .await?;
                Ok(stored.is_some())
            }
            DbPool::MySql(pool) => {
                let sql = format!(
                    "INSERT INTO core_send_txns (token_hash, user_id, room_id, event_type, txn_id, event_id) VALUES ({})",
                    placeholders(dialect, 6)
                );
                match sqlx::query(&sql)
                    .bind(&send.token_hash)
                    .bind(&send.user_id)
                    .bind(&send.room_id)
                    .bind(&send.event_type)
                    .bind(&send.txn_id)
                    .bind(send.event_id.as_deref())
                    .execute(pool)
                    .await
                {
                    Ok(_) => Ok(true),
                    Err(error) if is_mysql_duplicate(&error) => Ok(false),
                    Err(error) => Err(error.into()),
                }
            }
        }
    }

    pub async fn get_chat(&self, chat_id: &str) -> Result<Option<Chat>, RepoError> {
        let sql = format!(
            "SELECT chat_id, source_id, external_id, chat_type, title, topic, avatar_sha256, is_archived, last_activity_ts, backfill_cursor, metadata, created_at, updated_at FROM chats WHERE chat_id = {}",
            self.pool.dialect().placeholder(1)
        );
        let row: Option<ChatRow> = match self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(chat_id)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(chat_id)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(chat_id)
                    .fetch_optional(pool)
                    .await?
            }
        };
        Ok(row.map(chat_from_tuple))
    }

    pub async fn get_message(&self, event_id: &str) -> Result<Option<Message>, RepoError> {
        let sql = format!(
            "{MESSAGE_SELECT} WHERE event_id = {}",
            self.pool.dialect().placeholder(1)
        );
        let row: Option<MessageRow> = match self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(event_id)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(event_id)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(event_id)
                    .fetch_optional(pool)
                    .await?
            }
        };
        Ok(row.map(message_from_tuple))
    }

    pub async fn list_messages(&self, filters: &MessageFilters) -> Result<Vec<Message>, RepoError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "{MESSAGE_SELECT} WHERE ({} IS NULL OR chat_id = {}) AND ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = messages.chat_id AND pc.project_id = {})) ORDER BY origin_server_ts, event_id LIMIT {}",
            dialect.placeholder(1),
            dialect.placeholder(2),
            dialect.placeholder(3),
            dialect.placeholder(4),
            dialect.placeholder(5)
        );
        let limit = filters.limit.unwrap_or(100).clamp(1, 1000);
        let rows: Vec<MessageRow> = match self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
        };
        Ok(rows.into_iter().map(message_from_tuple).collect())
    }

    async fn search_fts(
        &self,
        query: &str,
        filters: &SearchFilters,
    ) -> Result<Vec<SearchRow>, RepoError> {
        let dialect = self.pool.dialect();
        let limit = filters.limit.unwrap_or(50).clamp(1, 1000);
        let sql = match dialect {
            Dialect::Sqlite => format!(
                "SELECT m.event_id, bm25(messages_fts) AS score, COALESCE(NULLIF(m.normalized_body, ''), m.text_body) AS body FROM messages_fts JOIN messages m ON m.rowid = messages_fts.rowid WHERE messages_fts MATCH {} AND NOT m.is_deleted AND ({} IS NULL OR m.chat_id = {}) AND ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = m.chat_id AND pc.project_id = {})) AND ({} IS NULL OR m.origin_server_ts >= {}) AND ({} IS NULL OR m.origin_server_ts <= {}) ORDER BY score LIMIT {}",
                dialect.placeholder(1),
                dialect.placeholder(2),
                dialect.placeholder(3),
                dialect.placeholder(4),
                dialect.placeholder(5),
                dialect.placeholder(6),
                dialect.placeholder(7),
                dialect.placeholder(8),
                dialect.placeholder(9),
                dialect.placeholder(10)
            ),
            Dialect::Postgres => {
                "WITH q AS (SELECT plainto_tsquery('russian', $1) || plainto_tsquery('english', $1) AS query) \
                 SELECT m.event_id, ts_rank(m.text_search, q.query)::double precision AS score, COALESCE(NULLIF(m.normalized_body, ''), m.text_body) AS body \
                 FROM messages m CROSS JOIN q WHERE m.text_search @@ q.query AND NOT m.is_deleted \
                 AND ($2 IS NULL OR m.chat_id = $3) \
                 AND ($4 IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = m.chat_id AND pc.project_id = $5)) \
                 AND ($6 IS NULL OR m.origin_server_ts >= $7) \
                 AND ($8 IS NULL OR m.origin_server_ts <= $9) \
                 ORDER BY score DESC LIMIT $10"
                    .to_string()
            }
            Dialect::MySql => format!(
                "SELECT m.event_id, GREATEST(CASE WHEN (m.normalized_body IS NULL OR m.normalized_body = '') THEN MATCH(m.text_body) AGAINST ({} IN NATURAL LANGUAGE MODE) ELSE 0 END, CASE WHEN (m.normalized_body IS NOT NULL AND m.normalized_body <> '') THEN MATCH(m.normalized_body) AGAINST ({} IN NATURAL LANGUAGE MODE) ELSE 0 END) AS score, COALESCE(NULLIF(m.normalized_body, ''), m.text_body) AS body FROM messages m WHERE (((m.normalized_body IS NULL OR m.normalized_body = '') AND MATCH(m.text_body) AGAINST ({} IN NATURAL LANGUAGE MODE)) OR ((m.normalized_body IS NOT NULL AND m.normalized_body <> '') AND MATCH(m.normalized_body) AGAINST ({} IN NATURAL LANGUAGE MODE))) AND NOT m.is_deleted AND ({} IS NULL OR m.chat_id = {}) AND ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = m.chat_id AND pc.project_id = {})) AND ({} IS NULL OR m.origin_server_ts >= {}) AND ({} IS NULL OR m.origin_server_ts <= {}) ORDER BY score DESC LIMIT {}",
                dialect.placeholder(1),
                dialect.placeholder(2),
                dialect.placeholder(3),
                dialect.placeholder(4),
                dialect.placeholder(5),
                dialect.placeholder(6),
                dialect.placeholder(7),
                dialect.placeholder(8),
                dialect.placeholder(9),
                dialect.placeholder(10),
                dialect.placeholder(11),
                dialect.placeholder(12),
                dialect.placeholder(13)
            ),
        };
        let rows: Vec<SearchRow> = match self.pool {
            DbPool::Sqlite(pool) => {
                let fts_query = fts5_query(query);
                sqlx::query_as(&sql)
                    .bind(fts_query)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.from_ts)
                    .bind(filters.from_ts)
                    .bind(filters.to_ts)
                    .bind(filters.to_ts)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(query)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.from_ts)
                    .bind(filters.from_ts)
                    .bind(filters.to_ts)
                    .bind(filters.to_ts)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(query)
                    .bind(query)
                    .bind(query)
                    .bind(query)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.from_ts)
                    .bind(filters.from_ts)
                    .bind(filters.to_ts)
                    .bind(filters.to_ts)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
        };
        Ok(rows)
    }

    async fn search_like(
        &self,
        query: &str,
        filters: &SearchFilters,
    ) -> Result<Vec<SearchRow>, RepoError> {
        let dialect = self.pool.dialect();
        let limit = filters.limit.unwrap_or(50).clamp(1, 1000);
        let pattern = format!("%{query}%");
        let sql = match dialect {
            Dialect::Postgres => {
                "SELECT m.event_id, 0.0::double precision AS score, COALESCE(NULLIF(m.normalized_body, ''), m.text_body) AS body FROM messages m \
                 WHERE COALESCE(NULLIF(m.normalized_body, ''), m.text_body) ILIKE $1 AND NOT m.is_deleted \
                 AND ($2 IS NULL OR m.chat_id = $3) \
                 AND ($4 IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = m.chat_id AND pc.project_id = $5)) \
                 AND ($6 IS NULL OR m.origin_server_ts >= $7) \
                 AND ($8 IS NULL OR m.origin_server_ts <= $9) \
                 ORDER BY m.origin_server_ts DESC LIMIT $10"
                    .to_string()
            }
            Dialect::Sqlite | Dialect::MySql => format!(
                "SELECT m.event_id, 0.0 AS score, COALESCE(NULLIF(m.normalized_body, ''), m.text_body) AS body FROM messages m WHERE COALESCE(NULLIF(m.normalized_body, ''), m.text_body) LIKE {} AND NOT m.is_deleted AND ({} IS NULL OR m.chat_id = {}) AND ({} IS NULL OR EXISTS (SELECT 1 FROM project_chats pc WHERE pc.chat_id = m.chat_id AND pc.project_id = {})) AND ({} IS NULL OR m.origin_server_ts >= {}) AND ({} IS NULL OR m.origin_server_ts <= {}) ORDER BY m.origin_server_ts DESC LIMIT {}",
                dialect.placeholder(1),
                dialect.placeholder(2),
                dialect.placeholder(3),
                dialect.placeholder(4),
                dialect.placeholder(5),
                dialect.placeholder(6),
                dialect.placeholder(7),
                dialect.placeholder(8),
                dialect.placeholder(9),
                dialect.placeholder(10)
            ),
        };
        let rows: Vec<SearchRow> = match self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(&pattern)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.from_ts)
                    .bind(filters.from_ts)
                    .bind(filters.to_ts)
                    .bind(filters.to_ts)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(&pattern)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.from_ts)
                    .bind(filters.from_ts)
                    .bind(filters.to_ts)
                    .bind(filters.to_ts)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(&pattern)
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.chat_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.project_id.as_deref())
                    .bind(filters.from_ts)
                    .bind(filters.from_ts)
                    .bind(filters.to_ts)
                    .bind(filters.to_ts)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?
            }
        };
        Ok(rows)
    }
}

async fn search_raw(
    pool: &DbPool,
    query: &str,
    filters: &SearchFilters,
) -> Result<(Vec<SearchRow>, bool), RepoError> {
    if query.trim().is_empty() {
        return Ok((Vec::new(), false));
    }
    let repo = Repository::new(pool);
    match repo.search_fts(query, filters).await {
        Ok(rows) if rows.is_empty() => Ok((repo.search_like(query, filters).await?, true)),
        Ok(rows) => Ok((rows, false)),
        Err(_) => Ok((repo.search_like(query, filters).await?, true)),
    }
}

/// Unified search facade. FTS errors and empty FTS result sets use a slower
/// portable LIKE query; callers do not need to know the active SQL dialect.
#[allow(async_fn_in_trait)]
pub trait SearchProvider {
    async fn search(&self, query: &str, filters: &MessageFilters) -> Result<Vec<Hit>, RepoError>;

    /// Extended search returning only `event_id` + score and a fallback flag.
    /// The default implementation preserves compatibility for external
    /// providers by delegating to [`SearchProvider::search`].
    async fn search_scored(
        &self,
        query: &str,
        filters: &SearchFilters,
    ) -> Result<SearchOutcome, RepoError> {
        if query.trim().is_empty() {
            return Ok(SearchOutcome::default());
        }
        let hits = self
            .search(
                query,
                &MessageFilters {
                    chat_id: filters.chat_id.clone(),
                    project_id: filters.project_id.clone(),
                    limit: filters.limit,
                },
            )
            .await?;
        Ok(SearchOutcome {
            matches: hits
                .into_iter()
                .map(|hit| SearchMatch {
                    event_id: hit.event_id,
                    score: hit.score,
                })
                .collect(),
            fallback: false,
        })
    }
}

impl SearchProvider for DbPool {
    async fn search(&self, query: &str, filters: &MessageFilters) -> Result<Vec<Hit>, RepoError> {
        let search_filters = SearchFilters {
            chat_id: filters.chat_id.clone(),
            project_id: filters.project_id.clone(),
            from_ts: None,
            to_ts: None,
            limit: filters.limit,
        };
        let (rows, _fallback) = search_raw(self, query, &search_filters).await?;
        Ok(rows
            .into_iter()
            .map(|(event_id, score, text)| Hit {
                event_id,
                score,
                snippet: snippet(text.as_deref().unwrap_or(""), query),
            })
            .collect())
    }

    async fn search_scored(
        &self,
        query: &str,
        filters: &SearchFilters,
    ) -> Result<SearchOutcome, RepoError> {
        let (rows, fallback) = search_raw(self, query, filters).await?;
        Ok(SearchOutcome {
            matches: rows
                .into_iter()
                .map(|(event_id, score, _text)| SearchMatch { event_id, score })
                .collect(),
            fallback,
        })
    }
}

const MESSAGE_SELECT: &str = "SELECT event_id, chat_id, sender_id, origin_server_ts, msg_type, text_body, reply_to_event_id, thread_root_id, is_edited, is_deleted, edit_ts, provenance, project_id, metadata FROM messages";

type ChatRow = (
    String,
    String,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
    Option<i64>,
    Option<String>,
    Option<String>,
    String,
    String,
);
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
type FileRow = (
    String,
    String,
    Option<String>,
    String,
    i64,
    Option<i32>,
    Option<i32>,
    Option<i32>,
    String,
);
type SearchRow = (String, f64, Option<String>);
type ParticipantRow = (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
    Option<String>,
    String,
    String,
);

fn chat_from_tuple(row: ChatRow) -> Chat {
    Chat {
        chat_id: row.0,
        source_id: row.1,
        external_id: row.2,
        chat_type: row.3,
        title: row.4,
        topic: row.5,
        avatar_sha256: row.6,
        is_archived: row.7,
        last_activity_ts: row.8,
        backfill_cursor: row.9,
        metadata: row.10,
        created_at: row.11,
        updated_at: row.12,
    }
}

fn message_from_tuple(row: MessageRow) -> Message {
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

fn placeholders(dialect: Dialect, count: usize) -> String {
    (1..=count)
        .map(|n| dialect.placeholder(n))
        .collect::<Vec<_>>()
        .join(", ")
}

fn conflict_nothing(dialect: Dialect, columns: &[&str]) -> String {
    if dialect == Dialect::MySql {
        let pk = columns.first().copied().unwrap_or("id");
        format!("ON DUPLICATE KEY UPDATE {pk} = {pk}")
    } else {
        dialect
            .upsert_clause(columns, &[], true)
            .expect("static conflict columns are valid")
            .1
    }
}

/// Extract searchable tokens from a raw query: whitespace split, strip
/// quotes/FTS punctuation, lowercase.
fn query_tokens(query: &str) -> Vec<String> {
    query
        .split_whitespace()
        .filter_map(|raw| {
            let trimmed = raw.trim_matches(|c: char| !(c.is_alphanumeric() || c == '_'));
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_lowercase())
            }
        })
        .collect()
}

/// Build a safe FTS5 MATCH expression from arbitrary user text: each token
/// is double-quoted so FTS operators/punctuation cannot cause syntax errors.
fn fts5_query(query: &str) -> String {
    query_tokens(query)
        .into_iter()
        .map(|token| format!("\"{}\"", token.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn snippet(text: &str, query: &str) -> String {
    let text_chars: Vec<(usize, char)> = text.char_indices().collect();
    if text_chars.is_empty() {
        return String::new();
    }
    let folded_text: Vec<(char, usize)> = text
        .char_indices()
        .flat_map(|(byte_offset, character)| {
            character
                .to_lowercase()
                .map(move |folded_character| (folded_character, byte_offset))
        })
        .collect();
    let tokens = query_tokens(query);
    // Find the earliest occurrence of any query token and use that token's
    // length for the window. This works for quoted queries, punctuation and
    // natural-language multi-word queries.
    let mut best: Option<(usize, usize)> = None; // (folded position, token char len)
    for token in &tokens {
        let folded_query: Vec<char> = token.chars().flat_map(|ch| ch.to_lowercase()).collect();
        if folded_query.is_empty() || folded_query.len() > folded_text.len() {
            continue;
        }
        if let Some(pos) = folded_text.windows(folded_query.len()).position(|window| {
            window
                .iter()
                .map(|(folded_character, _)| *folded_character)
                .eq(folded_query.iter().copied())
        }) && best.map(|(best_pos, _)| pos < best_pos).unwrap_or(true)
        {
            best = Some((pos, token.chars().count()));
        }
    }
    let match_char = best.map(|(folded_index, _)| {
        let byte_offset = folded_text[folded_index].1;
        text[..byte_offset].chars().count()
    });
    let token_len = best.map(|(_, len)| len).unwrap_or(0);
    let start_char = match_char
        .map(|index| index.saturating_sub(120))
        .unwrap_or(0);
    let end_char = match_char
        .map(|index| index + token_len + 120)
        .unwrap_or(start_char + 240)
        .min(text_chars.len());
    let start_byte = text_chars[start_char].0;
    let end_byte = if end_char == text_chars.len() {
        text.len()
    } else {
        text_chars[end_char].0
    };
    let mut result = String::new();
    if start_char > 0 {
        result.push('…');
    }
    result.push_str(&text[start_byte..end_byte]);
    if end_char < text_chars.len() {
        result.push('…');
    }
    result
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snippet_is_bounded_and_centers_on_russian_match() {
        let text = format!(
            "{} Найденное слово {}",
            "до ".repeat(100),
            "после ".repeat(100)
        );
        let got = snippet(&text, "НАЙДЕННОЕ");
        assert!(got.contains("Найденное"));
        assert!(got.starts_with('…'));
        assert!(got.ends_with('…'));
        assert!(got.chars().count() <= 251);
    }

    #[test]
    fn snippet_handles_empty_and_no_match() {
        assert_eq!(snippet("", "что-то"), "");
        assert_eq!(snippet("короткий текст", "нет"), "короткий текст");
        assert!(snippet(&format!("{} X {}", "a".repeat(130), "b".repeat(130)), "x").contains('X'));
        assert_eq!(placeholders(Dialect::Postgres, 3), "$1, $2, $3");
        assert_eq!(placeholders(Dialect::Sqlite, 2), "?, ?");
        assert!(conflict_nothing(Dialect::Postgres, &["id"]).contains("DO NOTHING"));
        assert_eq!(
            conflict_nothing(Dialect::MySql, &["id"]),
            "ON DUPLICATE KEY UPDATE id = id"
        );
        assert_eq!(
            fts5_query("\"Встреча\" по* проекту"),
            "\"встреча\" \"по\" \"проекту\""
        );
        assert_eq!(fts5_query("   "), "");
        let quoted = snippet(
            &format!(
                "{} Встреча по проекту {}",
                "до ".repeat(100),
                "после ".repeat(100)
            ),
            "\"встреча\" по*",
        );
        assert!(quoted.contains("Встреча"));
    }
}
