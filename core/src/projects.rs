//! Project bindings and deterministic `messages.project_id` maintenance (task 16).
//!
//! `messages.project_id` is a denormalized fast-path column that is valid only
//! when a chat is linked to exactly one project. Assigning or unassigning a
//! chat recomputes it in the same transaction for every message of the chat:
//! one remaining project fills the column, zero or multiple projects clear it
//! to NULL. `project.assigned` pre-commit events emitted through a
//! [`HookEngine`] trigger the same recalculation inside their transaction, so
//! the fast-path cannot go stale after binding changes made through this API or
//! the hook event.

use chrono::Utc;
use serde_json::json;
use sqlx::{MySqlConnection, PgConnection, SqliteConnection};

use crate::db::{DbPool, Dialect};
use crate::hooks::{HookEngine, HookEvent};
use crate::ingest::{HookError, HookTx};

/// Error of project binding operations. Hook failures are surfaced so callers
/// can roll back the surrounding transaction as with other pre-commit hooks.
#[derive(Debug, thiserror::Error)]
pub enum ProjectError {
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error("project hook rejected the binding change: {0}")]
    Hook(String),
}

fn placeholders(dialect: Dialect, count: usize) -> String {
    (1..=count)
        .map(|index| dialect.placeholder(index))
        .collect::<Vec<_>>()
        .join(", ")
}

async fn recalc_chat_sqlite(
    connection: &mut SqliteConnection,
    chat_id: &str,
) -> Result<u64, sqlx::Error> {
    let project_ids: Vec<String> = sqlx::query_scalar(
        "SELECT project_id FROM project_chats WHERE chat_id = ? ORDER BY project_id",
    )
    .bind(chat_id)
    .fetch_all(&mut *connection)
    .await?;
    let target = if project_ids.len() == 1 {
        Some(project_ids[0].as_str())
    } else {
        None
    };
    let result = sqlx::query("UPDATE messages SET project_id = ? WHERE chat_id = ?")
        .bind(target)
        .bind(chat_id)
        .execute(connection)
        .await?;
    Ok(result.rows_affected())
}

async fn recalc_chat_postgres(
    connection: &mut PgConnection,
    chat_id: &str,
) -> Result<u64, sqlx::Error> {
    let project_ids: Vec<String> = sqlx::query_scalar(
        "SELECT project_id FROM project_chats WHERE chat_id = $1 ORDER BY project_id",
    )
    .bind(chat_id)
    .fetch_all(&mut *connection)
    .await?;
    let target = if project_ids.len() == 1 {
        Some(project_ids[0].as_str())
    } else {
        None
    };
    let result = sqlx::query("UPDATE messages SET project_id = $1 WHERE chat_id = $2")
        .bind(target)
        .bind(chat_id)
        .execute(connection)
        .await?;
    Ok(result.rows_affected())
}

async fn recalc_chat_mysql(
    connection: &mut MySqlConnection,
    chat_id: &str,
) -> Result<u64, sqlx::Error> {
    let project_ids: Vec<String> = sqlx::query_scalar(
        "SELECT project_id FROM project_chats WHERE chat_id = ? ORDER BY project_id",
    )
    .bind(chat_id)
    .fetch_all(&mut *connection)
    .await?;
    let target = if project_ids.len() == 1 {
        Some(project_ids[0].as_str())
    } else {
        None
    };
    let result = sqlx::query("UPDATE messages SET project_id = ? WHERE chat_id = ?")
        .bind(target)
        .bind(chat_id)
        .execute(connection)
        .await?;
    Ok(result.rows_affected())
}

/// Recalculate `messages.project_id` for one chat inside an open pre-commit
/// transaction (used by the built-in `project.assigned` hook handling).
pub async fn recalculate_chat_messages_in_tx(
    tx: &mut HookTx<'_>,
    chat_id: &str,
) -> Result<u64, HookError> {
    let result = match tx {
        HookTx::Sqlite(connection) => recalc_chat_sqlite(connection, chat_id).await,
        HookTx::Postgres(connection) => recalc_chat_postgres(connection, chat_id).await,
        HookTx::MySql(connection) => recalc_chat_mysql(connection, chat_id).await,
    };
    result.map_err(|error| HookError::new(format!("recalculate messages.project_id: {error}")))
}

/// Recalculate `messages.project_id` for one chat in its own transaction.
pub async fn recalculate_chat_messages(pool: &DbPool, chat_id: &str) -> Result<u64, ProjectError> {
    match pool {
        DbPool::Sqlite(pool) => {
            let mut tx = pool.begin().await?;
            let affected = recalc_chat_sqlite(&mut tx, chat_id).await?;
            tx.commit().await?;
            Ok(affected)
        }
        DbPool::Postgres(pool) => {
            let mut tx = pool.begin().await?;
            let affected = recalc_chat_postgres(&mut tx, chat_id).await?;
            tx.commit().await?;
            Ok(affected)
        }
        DbPool::MySql(pool) => {
            let mut tx = pool.begin().await?;
            let affected = recalc_chat_mysql(&mut tx, chat_id).await?;
            tx.commit().await?;
            Ok(affected)
        }
    }
}

async fn emit_event_sqlite(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    hooks: Option<&HookEngine>,
    event: &HookEvent,
) -> Result<(), ProjectError> {
    if let Some(engine) = hooks {
        let mut hook_tx = HookTx::Sqlite(tx);
        engine
            .emit_pre_commit(&mut hook_tx, std::slice::from_ref(event))
            .await
            .map_err(|error| ProjectError::Hook(error.to_string()))?;
    }
    Ok(())
}

async fn emit_event_postgres(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    hooks: Option<&HookEngine>,
    event: &HookEvent,
) -> Result<(), ProjectError> {
    if let Some(engine) = hooks {
        let mut hook_tx = HookTx::Postgres(tx);
        engine
            .emit_pre_commit(&mut hook_tx, std::slice::from_ref(event))
            .await
            .map_err(|error| ProjectError::Hook(error.to_string()))?;
    }
    Ok(())
}

async fn emit_event_mysql(
    tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
    hooks: Option<&HookEngine>,
    event: &HookEvent,
) -> Result<(), ProjectError> {
    if let Some(engine) = hooks {
        let mut hook_tx = HookTx::MySql(tx);
        engine
            .emit_pre_commit(&mut hook_tx, std::slice::from_ref(event))
            .await
            .map_err(|error| ProjectError::Hook(error.to_string()))?;
    }
    Ok(())
}

/// Repository for project membership tables (`project_chats`,
/// `project_sources`, `project_participants`) and the derived
/// `messages.project_id` fast path.
pub struct ProjectRepository<'a> {
    pool: &'a DbPool,
}

impl<'a> ProjectRepository<'a> {
    pub fn new(pool: &'a DbPool) -> Self {
        Self { pool }
    }

    pub async fn assign_chat(
        &self,
        project_id: &str,
        chat_id: &str,
        role: &str,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        self.change_chat_binding(project_id, chat_id, Some(role), hooks)
            .await
    }

    pub async fn unassign_chat(
        &self,
        project_id: &str,
        chat_id: &str,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        self.change_chat_binding(project_id, chat_id, None, hooks)
            .await
    }

    async fn change_chat_binding(
        &self,
        project_id: &str,
        chat_id: &str,
        role: Option<&str>,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        let dialect = self.pool.dialect();
        let (_, conflict) = dialect
            .upsert_clause(&["project_id", "chat_id"], &["role", "assigned_at"], false)
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
        let insert_sql = format!(
            "INSERT INTO project_chats (project_id, chat_id, role, assigned_at) VALUES ({}) {conflict}",
            placeholders(dialect, 4)
        );
        let delete_sql = format!(
            "DELETE FROM project_chats WHERE project_id = {} AND chat_id = {}",
            dialect.placeholder(1),
            dialect.placeholder(2)
        );
        let now = Utc::now().to_rfc3339();
        let event = HookEvent::new(
            "project.assigned",
            json!({"project_id": project_id, "chat_id": chat_id}),
        );
        match self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if let Some(role) = role {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(chat_id)
                            .bind(role)
                            .bind(&now)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(chat_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    recalc_chat_sqlite(&mut tx, chat_id).await?;
                    emit_event_sqlite(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if let Some(role) = role {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(chat_id)
                            .bind(role)
                            .bind(&now)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(chat_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    recalc_chat_postgres(&mut tx, chat_id).await?;
                    emit_event_postgres(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if let Some(role) = role {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(chat_id)
                            .bind(role)
                            .bind(&now)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(chat_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    recalc_chat_mysql(&mut tx, chat_id).await?;
                    emit_event_mysql(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
        }
    }

    pub async fn assign_source(
        &self,
        project_id: &str,
        source_id: &str,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        self.change_source_binding(project_id, source_id, true, hooks)
            .await
    }

    pub async fn unassign_source(
        &self,
        project_id: &str,
        source_id: &str,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        self.change_source_binding(project_id, source_id, false, hooks)
            .await
    }

    async fn change_source_binding(
        &self,
        project_id: &str,
        source_id: &str,
        assign: bool,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        let dialect = self.pool.dialect();
        let (_, conflict) = dialect
            .upsert_clause(&["project_id", "source_id"], &["assigned_at"], false)
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
        let insert_sql = format!(
            "INSERT INTO project_sources (project_id, source_id, assigned_at) VALUES ({}) {conflict}",
            placeholders(dialect, 3)
        );
        let delete_sql = format!(
            "DELETE FROM project_sources WHERE project_id = {} AND source_id = {}",
            dialect.placeholder(1),
            dialect.placeholder(2)
        );
        let now = Utc::now().to_rfc3339();
        let event = HookEvent::new(
            "project.assigned",
            json!({"project_id": project_id, "source_id": source_id}),
        );
        match self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if assign {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(source_id)
                            .bind(&now)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(source_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    emit_event_sqlite(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if assign {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(source_id)
                            .bind(&now)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(source_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    emit_event_postgres(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if assign {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(source_id)
                            .bind(&now)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(source_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    emit_event_mysql(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
        }
    }

    pub async fn assign_participant(
        &self,
        project_id: &str,
        participant_id: &str,
        role: &str,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        self.change_participant_binding(project_id, participant_id, true, role, hooks)
            .await
    }

    pub async fn unassign_participant(
        &self,
        project_id: &str,
        participant_id: &str,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        self.change_participant_binding(project_id, participant_id, false, "member", hooks)
            .await
    }

    async fn change_participant_binding(
        &self,
        project_id: &str,
        participant_id: &str,
        assign: bool,
        role: &str,
        hooks: Option<&HookEngine>,
    ) -> Result<(), ProjectError> {
        let dialect = self.pool.dialect();
        let (_, conflict) = dialect
            .upsert_clause(
                &["project_id", "participant_id"],
                &["role", "joined_at"],
                false,
            )
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
        let insert_sql = format!(
            "INSERT INTO project_participants (project_id, participant_id, role, joined_at, left_at) VALUES ({}) {conflict}",
            placeholders(dialect, 5)
        );
        let delete_sql = format!(
            "DELETE FROM project_participants WHERE project_id = {} AND participant_id = {}",
            dialect.placeholder(1),
            dialect.placeholder(2)
        );
        let now = Utc::now().to_rfc3339();
        let event = HookEvent::new(
            "project.assigned",
            json!({"project_id": project_id, "participant_id": participant_id}),
        );
        match self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if assign {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(participant_id)
                            .bind(role)
                            .bind(&now)
                            .bind(None::<&str>)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(participant_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    emit_event_sqlite(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if assign {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(participant_id)
                            .bind(role)
                            .bind(&now)
                            .bind(None::<&str>)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(participant_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    emit_event_postgres(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                let result: Result<(), ProjectError> = async {
                    if assign {
                        sqlx::query(&insert_sql)
                            .bind(project_id)
                            .bind(participant_id)
                            .bind(role)
                            .bind(&now)
                            .bind(None::<&str>)
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        sqlx::query(&delete_sql)
                            .bind(project_id)
                            .bind(participant_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    emit_event_mysql(&mut tx, hooks, &event).await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        tx.commit().await?;
                        Ok(())
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            }
        }
    }
}
