//! PostgreSQL pgvector `VectorStore` backend (task 23).
//!
//! pgvector is used as a SQL extension (no extra Rust crate): the extension
//! and the backend-specific `core_vec_embeddings` table are created lazily by
//! this store (not by common migrations, so a PostgreSQL database without
//! pgvector still migrates and runs the rest of the core). If the extension
//! is unavailable, initialization returns a clear `BackendUnavailable` error.

use async_trait::async_trait;
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::db::DbPool;

use super::{
    VectorFilter, VectorHit, VectorStore, VectorizerError, model_from_meta, validate_vector,
    vector_to_json,
};

const VEC_TABLE: &str = "core_vec_embeddings";

#[derive(Clone)]
pub struct PgVectorStore {
    pool: DbPool,
}

impl std::fmt::Debug for PgVectorStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgVectorStore").finish_non_exhaustive()
    }
}

impl PgVectorStore {
    pub fn new(pool: DbPool) -> Result<Self, VectorizerError> {
        if !matches!(pool, DbPool::Postgres(_)) {
            return Err(VectorizerError::UnsupportedBackend(format!(
                "pgvector backend requires db.driver=postgres, got {}",
                pool.driver()
            )));
        }
        Ok(Self { pool })
    }

    fn pg(&self) -> Result<&PgPool, VectorizerError> {
        match &self.pool {
            DbPool::Postgres(pool) => Ok(pool),
            _ => Err(VectorizerError::UnsupportedBackend(
                "pgvector backend requires db.driver=postgres".into(),
            )),
        }
    }

    async fn ensure_schema(&self, pool: &PgPool) -> Result<(), VectorizerError> {
        sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
            .execute(pool)
            .await
            .map_err(|error| {
                VectorizerError::BackendUnavailable(format!(
                    "pgvector extension is not available: {error}"
                ))
            })?;
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {VEC_TABLE} (\
                id VARCHAR(255) PRIMARY KEY, \
                embedding vector NOT NULL, \
                embedding_model VARCHAR(255) NOT NULL, \
                metadata TEXT NOT NULL, \
                updated_at VARCHAR(64) NOT NULL\
            )"
        ))
        .execute(pool)
        .await
        .map_err(|error| {
            VectorizerError::BackendUnavailable(format!("failed to create pgvector table: {error}"))
        })?;
        Ok(())
    }

    async fn ensure_model(pool: &PgPool, requested: &str) -> Result<(), VectorizerError> {
        let existing: Option<String> =
            sqlx::query_scalar(&format!("SELECT embedding_model FROM {VEC_TABLE} LIMIT 1"))
                .fetch_optional(pool)
                .await?;
        if let Some(existing) = existing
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
impl VectorStore for PgVectorStore {
    async fn upsert(&self, id: &str, emb: &[f32], meta: Value) -> Result<(), VectorizerError> {
        validate_vector(emb)?;
        let model = model_from_meta(&meta)?;
        let metadata_json = serde_json::to_string(&meta).unwrap_or_else(|_| "{}".to_string());
        let pool = self.pg()?;
        self.ensure_schema(pool).await?;
        Self::ensure_model(pool, model).await?;
        let vector = vector_to_json(emb);
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query(&format!(
            "INSERT INTO {VEC_TABLE} (id, embedding, embedding_model, metadata, updated_at) \
             VALUES ($1, $2::vector, $3, $4, $5) \
             ON CONFLICT (id) DO UPDATE SET embedding = EXCLUDED.embedding, \
             embedding_model = EXCLUDED.embedding_model, metadata = EXCLUDED.metadata, \
             updated_at = EXCLUDED.updated_at"
        ))
        .bind(id)
        .bind(vector)
        .bind(model)
        .bind(metadata_json)
        .bind(now)
        .execute(pool)
        .await
        .map_err(|error| VectorizerError::Store(format!("pgvector upsert failed: {error}")))?;
        Ok(())
    }

    async fn knn(
        &self,
        emb: &[f32],
        k: usize,
        filter: VectorFilter,
    ) -> Result<Vec<VectorHit>, VectorizerError> {
        validate_vector(emb)?;
        if k == 0 {
            return Ok(Vec::new());
        }
        let pool = self.pg()?;
        self.ensure_schema(pool).await?;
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
        let vector = vector_to_json(emb);
        let mut candidates = if filtered {
            k.saturating_mul(8).max(64)
        } else {
            k
        }
        .clamp(1, total);
        loop {
            let rows: Vec<(String, f64, String, String)> = sqlx::query_as(&format!(
                "SELECT id, (1.0 - (embedding <=> $1::vector))::double precision AS score, embedding_model, metadata \
                 FROM {VEC_TABLE} ORDER BY embedding <=> $1::vector LIMIT $2"
            ))
            .bind(&vector)
            .bind(candidates as i64)
            .fetch_all(pool)
            .await
            .map_err(|error| VectorizerError::Store(format!("pgvector knn failed: {error}")))?;
            let mut hits = Vec::new();
            for (id, score, model, metadata) in rows {
                let mut meta: Value = serde_json::from_str(&metadata).unwrap_or_else(|_| json!({}));
                if let Some(object) = meta.as_object_mut() {
                    object
                        .entry("embedding_model".to_string())
                        .or_insert_with(|| Value::String(model.clone()));
                }
                if !filter.matches(&meta) {
                    continue;
                }
                hits.push(VectorHit { id, score, meta });
                if hits.len() >= k {
                    break;
                }
            }
            if hits.len() >= k || candidates >= total {
                return Ok(hits);
            }
            let next = candidates.saturating_mul(4).max(candidates + 1).min(total);
            if next == candidates {
                return Ok(hits);
            }
            candidates = next;
        }
    }

    async fn delete(&self, id: &str) -> Result<bool, VectorizerError> {
        let pool = self.pg()?;
        self.ensure_schema(pool).await?;
        let result = sqlx::query(&format!("DELETE FROM {VEC_TABLE} WHERE id = $1"))
            .bind(id)
            .execute(pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn clear(&self) -> Result<(), VectorizerError> {
        let pool = self.pg()?;
        self.ensure_schema(pool).await?;
        sqlx::query(&format!("DELETE FROM {VEC_TABLE}"))
            .execute(pool)
            .await?;
        Ok(())
    }

    async fn count(&self) -> Result<u64, VectorizerError> {
        let pool = self.pg()?;
        self.ensure_schema(pool).await?;
        let count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {VEC_TABLE}"))
            .fetch_one(pool)
            .await?;
        Ok(count.max(0) as u64)
    }
}
