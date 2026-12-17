//! SQLite sqlite-vec `VectorStore` backend (task 23 gate/go).
//!
//! The sqlite-vec C extension is compiled into the binary under the
//! `vectorizer-sqlite` feature and registered once through SQLite's
//! `sqlite3_auto_extension` hook *before* sqlx opens connections, so every
//! connection in the pool gets `vec0`/`vec_version()` (audit A7). The vec0
//! virtual table lives in the SQLite database file and survives pool/process
//! restarts. The extension is not linked at all when the feature is off.

use std::sync::{Arc, Once};

use async_trait::async_trait;
use serde_json::{Value, json};
use sqlx::SqlitePool;

use crate::db::DbPool;

use super::{
    VectorFilter, VectorHit, VectorStore, VectorizerError, model_from_meta, vector_to_json,
};

/// Register the sqlite-vec extension process-wide via SQLite's auto-extension
/// hook. Idempotent; must be called before opening pooled SQLite connections.
pub fn register_sqlite_vec_once() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        // SAFETY: sqlite_vec::sqlite3_vec_init is the extension entry point
        // compiled from the sqlite-vec C source; SQLite's auto-extension
        // hook has the standard entry-point signature (db, errmsg, api).
        unsafe {
            let entry: unsafe extern "C" fn(
                *mut libsqlite3_sys::sqlite3,
                *mut *mut std::os::raw::c_char,
                *const libsqlite3_sys::sqlite3_api_routines,
            ) -> std::os::raw::c_int =
                std::mem::transmute(sqlite_vec::sqlite3_vec_init as *const ());
            let rc = libsqlite3_sys::sqlite3_auto_extension(Some(entry));
            if rc != 0 {
                tracing::warn!(
                    plugin = "core",
                    module = "vectorizer",
                    rc,
                    "sqlite3_auto_extension(sqlite-vec) returned non-zero"
                );
            }
        }
    });
}

const VEC_TABLE: &str = "core_vec_embeddings";

/// Vector store backed by a sqlite-vec `vec0` virtual table.
#[derive(Clone)]
pub struct SqliteVecStore {
    pool: DbPool,
    schema_lock: Arc<tokio::sync::Mutex<()>>,
}

impl std::fmt::Debug for SqliteVecStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteVecStore").finish_non_exhaustive()
    }
}

impl SqliteVecStore {
    pub fn new(pool: DbPool) -> Result<Self, VectorizerError> {
        if !matches!(pool, DbPool::Sqlite(_)) {
            return Err(VectorizerError::UnsupportedBackend(format!(
                "sqlite-vec backend requires db.driver=sqlite, got {}",
                pool.driver()
            )));
        }
        register_sqlite_vec_once();
        Ok(Self {
            pool,
            schema_lock: Arc::new(tokio::sync::Mutex::new(())),
        })
    }

    fn sqlite(&self) -> Result<&SqlitePool, VectorizerError> {
        match &self.pool {
            DbPool::Sqlite(pool) => Ok(pool),
            _ => Err(VectorizerError::UnsupportedBackend(
                "sqlite-vec backend requires db.driver=sqlite".into(),
            )),
        }
    }

    async fn table_sql(pool: &SqlitePool) -> Result<Option<String>, VectorizerError> {
        let sql: Option<String> = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='core_vec_embeddings'",
        )
        .fetch_optional(pool)
        .await?;
        Ok(sql)
    }

    fn parse_dim(sql: &str) -> Option<usize> {
        let lower = sql.to_ascii_lowercase();
        let start = lower.find("float[")? + "float[".len();
        let end = lower[start..].find(']')? + start;
        lower[start..end].trim().parse::<usize>().ok()
    }

    async fn ensure_table(&self, pool: &SqlitePool, dim: usize) -> Result<(), VectorizerError> {
        if dim == 0 {
            return Err(VectorizerError::InvalidResponse(
                "embedding vector is empty".into(),
            ));
        }
        if let Some(sql) = Self::table_sql(pool).await? {
            if let Some(existing_dim) = Self::parse_dim(&sql)
                && existing_dim != dim
            {
                return Err(VectorizerError::DimMismatch {
                    index: VEC_TABLE.to_string(),
                    expected: existing_dim,
                    found: dim,
                });
            }
            return Ok(());
        }
        let create = format!(
            "CREATE VIRTUAL TABLE {VEC_TABLE} USING vec0(id TEXT PRIMARY KEY, embedding float[{dim}] distance_metric=cosine, embedding_model text, metadata text)"
        );
        match sqlx::query(&create).execute(pool).await {
            Ok(_) => Ok(()),
            Err(error) => {
                // Another connection may have created it concurrently.
                if let Some(sql) = Self::table_sql(pool).await? {
                    if let Some(existing_dim) = Self::parse_dim(&sql)
                        && existing_dim != dim
                    {
                        return Err(VectorizerError::DimMismatch {
                            index: VEC_TABLE.to_string(),
                            expected: existing_dim,
                            found: dim,
                        });
                    }
                    return Ok(());
                }
                Err(VectorizerError::Store(format!(
                    "failed to create sqlite-vec virtual table: {error}"
                )))
            }
        }
    }

    async fn current_model(pool: &SqlitePool) -> Result<Option<String>, VectorizerError> {
        if Self::table_sql(pool).await?.is_none() {
            return Ok(None);
        }
        let model: Option<String> =
            sqlx::query_scalar("SELECT embedding_model FROM core_vec_embeddings LIMIT 1")
                .fetch_optional(pool)
                .await?;
        Ok(model)
    }

    async fn ensure_model(pool: &SqlitePool, requested: &str) -> Result<(), VectorizerError> {
        if let Some(existing) = Self::current_model(pool).await?
            && existing != requested
        {
            return Err(VectorizerError::ModelMismatch {
                index: VEC_TABLE.to_string(),
                expected: requested.to_string(),
                found: existing,
            });
        }
        Ok(())
    }
}

#[async_trait]
impl VectorStore for SqliteVecStore {
    async fn upsert(&self, id: &str, emb: &[f32], meta: Value) -> Result<(), VectorizerError> {
        super::validate_vector(emb)?;
        let model = model_from_meta(&meta)?.to_string();
        let metadata_json = serde_json::to_string(&meta).unwrap_or_else(|_| "{}".to_string());
        let pool = self.sqlite()?;
        let _guard = self.schema_lock.lock().await;
        self.ensure_table(pool, emb.len()).await?;
        Self::ensure_model(pool, &model).await?;
        let vector_json = vector_to_json(emb);
        // vec0 supports DELETE by primary key; replace preserves upsert semantics.
        sqlx::query(&format!("DELETE FROM {VEC_TABLE} WHERE id = ?"))
            .bind(id)
            .execute(pool)
            .await?;
        sqlx::query(&format!(
            "INSERT INTO {VEC_TABLE}(id, embedding, embedding_model, metadata) VALUES (?, ?, ?, ?)"
        ))
        .bind(id)
        .bind(vector_json)
        .bind(&model)
        .bind(metadata_json)
        .execute(pool)
        .await
        .map_err(|error| VectorizerError::Store(format!("sqlite-vec upsert failed: {error}")))?;
        Ok(())
    }

    async fn knn(
        &self,
        emb: &[f32],
        k: usize,
        filter: VectorFilter,
    ) -> Result<Vec<VectorHit>, VectorizerError> {
        super::validate_vector(emb)?;
        if k == 0 {
            return Ok(Vec::new());
        }
        let pool = self.sqlite()?;
        let Some(sql) = Self::table_sql(pool).await? else {
            return Ok(Vec::new());
        };
        if let Some(dim) = Self::parse_dim(&sql)
            && dim != emb.len()
        {
            return Err(VectorizerError::DimMismatch {
                index: VEC_TABLE.to_string(),
                expected: dim,
                found: emb.len(),
            });
        }
        if let Some(requested) = &filter.embedding_model {
            Self::ensure_model(pool, requested).await?;
        }
        let filtered =
            filter.chat_id.is_some() || filter.project_id.is_some() || filter.entity_type.is_some();
        let total_rows: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {VEC_TABLE}"))
            .fetch_one(pool)
            .await?;
        let total = usize::try_from(total_rows.max(0)).unwrap_or(0);
        if total == 0 {
            return Ok(Vec::new());
        }
        let query_vector = vector_to_json(emb);
        let mut candidates = if filtered {
            k.saturating_mul(8).max(64)
        } else {
            k
        }
        .clamp(1, total);
        loop {
            let rows: Vec<(String, f64, String, String)> = sqlx::query_as(&format!(
                "SELECT id, distance, embedding_model, metadata FROM {VEC_TABLE} WHERE embedding MATCH ? AND k = ? ORDER BY distance"
            ))
            .bind(&query_vector)
            .bind(candidates as i64)
            .fetch_all(pool)
            .await
            .map_err(|error| VectorizerError::Store(format!("sqlite-vec knn failed: {error}")))?;
            let mut hits = Vec::new();
            for (id, distance, model, metadata) in rows {
                let mut meta: Value = serde_json::from_str(&metadata).unwrap_or_else(|_| json!({}));
                if let Some(object) = meta.as_object_mut() {
                    object
                        .entry("embedding_model".to_string())
                        .or_insert_with(|| Value::String(model.clone()));
                }
                if !filter.matches(&meta) {
                    continue;
                }
                hits.push(VectorHit {
                    id,
                    score: 1.0 - distance,
                    meta,
                });
                if hits.len() >= k {
                    break;
                }
            }
            if hits.len() >= k || candidates >= total {
                return Ok(hits);
            }
            // Exact bounded expansion: double/quadruple the candidate window
            // until enough matches are found or the whole index was scanned.
            let next = candidates.saturating_mul(4).max(candidates + 1).min(total);
            if next == candidates {
                return Ok(hits);
            }
            candidates = next;
        }
    }

    async fn delete(&self, id: &str) -> Result<bool, VectorizerError> {
        let pool = self.sqlite()?;
        if Self::table_sql(pool).await?.is_none() {
            return Ok(false);
        }
        let result = sqlx::query(&format!("DELETE FROM {VEC_TABLE} WHERE id = ?"))
            .bind(id)
            .execute(pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn clear(&self) -> Result<(), VectorizerError> {
        let pool = self.sqlite()?;
        let _guard = self.schema_lock.lock().await;
        if Self::table_sql(pool).await?.is_some() {
            sqlx::query(&format!("DROP TABLE {VEC_TABLE}"))
                .execute(pool)
                .await
                .map_err(|error| {
                    VectorizerError::Store(format!("drop sqlite-vec table failed: {error}"))
                })?;
        }
        Ok(())
    }

    async fn count(&self) -> Result<u64, VectorizerError> {
        let pool = self.sqlite()?;
        if Self::table_sql(pool).await?.is_none() {
            return Ok(0);
        }
        let count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {VEC_TABLE}"))
            .fetch_one(pool)
            .await?;
        Ok(count.max(0) as u64)
    }
}
