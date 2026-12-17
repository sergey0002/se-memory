//! Optional vectorizer module (task 23, spec §6.1/§6.2/§14).
//!
//! Provides the `EmbeddingProvider` / `VectorStore` traits, OpenAI-compatible
//! HTTP embeddings (reusing `ai.base_url` / `ai.api_key_env`), a persistent
//! embedding cache, and an asynchronous message-indexing pipeline with an
//! explicit model-change reindex rule.
//!
//! Backend selection is runtime config (`vectorizer.backend` + `db.driver`),
//! not blind feature combinatorics:
//! - `auto`: SQLite → `sqlite-vec`, PostgreSQL → `pgvector`;
//! - `sqlite-vec` (requires `vectorizer-sqlite`),
//! - `pgvector` (requires `vectorizer-pg`),
//! - `qdrant` (requires `vectorizer-qdrant` sub-feature + `qdrant_url`).
//!
//! MySQL has no built-in vector backend: use `qdrant` explicitly or receive a
//! clear `UnsupportedBackend` error.

use async_trait::async_trait;
use serde_json::Value;

pub mod embedding;
pub mod pipeline;
#[cfg(feature = "vectorizer-pg")]
pub mod store_pg;
#[cfg(feature = "vectorizer-qdrant")]
pub mod store_qdrant;
#[cfg(feature = "vectorizer-sqlite")]
pub mod store_sqlite;

pub use embedding::{OpenAiEmbeddingProvider, embedding_content_hash};
pub use pipeline::{
    IndexStats, Vectorizer, VectorizerHookHandler, VectorizerWorker, register_vectorizer_hook,
};

#[cfg(feature = "vectorizer-pg")]
pub use store_pg::PgVectorStore;
#[cfg(feature = "vectorizer-qdrant")]
pub use store_qdrant::QdrantVectorStore;
#[cfg(feature = "vectorizer-sqlite")]
pub use store_sqlite::{SqliteVecStore, register_sqlite_vec_once};

/// Typed vectorizer errors. Error strings never include API keys or raw
/// response bodies (HTTP excerpts are truncated and redacted).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VectorizerError {
    #[error("invalid vectorizer configuration: {0}")]
    InvalidConfig(String),
    #[error("vectorizer backend unavailable: {0}")]
    BackendUnavailable(String),
    #[error("unsupported vectorizer backend: {0}")]
    UnsupportedBackend(String),
    #[error("vectorizer database error: {0}")]
    Db(String),
    #[error("vectorizer request timed out after {timeout_ms} ms")]
    Timeout { timeout_ms: u64 },
    #[error("vectorizer request failed: {0}")]
    Request(String),
    #[error("embeddings endpoint returned HTTP {status}: {excerpt}")]
    HttpStatus { status: u16, excerpt: String },
    #[error("invalid embeddings response: {0}")]
    InvalidResponse(String),
    #[error("vector store error: {0}")]
    Store(String),
    #[error(
        "embedding model mismatch for index '{index}': index uses '{found}', requested '{expected}'; run an explicit reindex"
    )]
    ModelMismatch {
        index: String,
        expected: String,
        found: String,
    },
    #[error("embedding dimension mismatch for index '{index}': expected {expected}, got {found}")]
    DimMismatch {
        index: String,
        expected: usize,
        found: usize,
    },
    #[error("vectorizer background task failed: {0}")]
    Task(String),
}

impl From<sqlx::Error> for VectorizerError {
    fn from(error: sqlx::Error) -> Self {
        VectorizerError::Db(error.to_string())
    }
}

impl VectorizerError {
    /// True for permanent input-level provider rejections (HTTP 4xx other than
    /// 408/429): one bad text should be skipped/marked failed instead of
    /// poisoning every batch forever. Timeouts, transport errors, 5xx/429 and
    /// DB/store errors stay retryable and abort the batch without side effects.
    pub fn is_permanent_input_error(&self) -> bool {
        matches!(
            self,
            VectorizerError::HttpStatus { status, .. }
                if (400..500).contains(status) && *status != 408 && *status != 429
        )
    }
}

/// Embedding provider abstraction. Implementations may call an HTTP endpoint
/// (the only v1 implementation) or a deterministic test double.
#[async_trait]
pub trait EmbeddingProvider: Send + Sync {
    /// Model name used for every embedding produced by this provider. Stored
    /// in index metadata and part of the content hash/cache key.
    fn model(&self) -> &str;

    /// Embed a batch of texts. The returned vector count must match `texts`.
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, VectorizerError>;
}

/// Backend-independent filter passed to [`VectorStore::knn`]. Unknown filter
/// fields are ignored; an `embedding_model` filter additionally rejects an
/// index containing vectors from another model.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VectorFilter {
    pub chat_id: Option<String>,
    pub project_id: Option<String>,
    pub entity_type: Option<String>,
    pub embedding_model: Option<String>,
}

impl VectorFilter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_chat_id(mut self, chat_id: impl Into<String>) -> Self {
        self.chat_id = Some(chat_id.into());
        self
    }

    pub fn with_project_id(mut self, project_id: impl Into<String>) -> Self {
        self.project_id = Some(project_id.into());
        self
    }

    pub fn with_embedding_model(mut self, model: impl Into<String>) -> Self {
        self.embedding_model = Some(model.into());
        self
    }

    fn matches(&self, meta: &Value) -> bool {
        if let Some(chat_id) = &self.chat_id
            && meta.get("chat_id").and_then(Value::as_str) != Some(chat_id.as_str())
        {
            return false;
        }
        if let Some(project_id) = &self.project_id
            && meta.get("project_id").and_then(Value::as_str) != Some(project_id.as_str())
        {
            return false;
        }
        if let Some(entity_type) = &self.entity_type
            && meta.get("entity_type").and_then(Value::as_str) != Some(entity_type.as_str())
        {
            return false;
        }
        true
    }
}

/// One kNN hit: higher `score` means closer (cosine similarity for cosine
/// backends).
#[derive(Debug, Clone, PartialEq)]
pub struct VectorHit {
    pub id: String,
    pub score: f64,
    pub meta: Value,
}

/// Vector store abstraction (spec §6.1): `upsert(id, emb, meta)` and
/// `knn(emb, k, filter)`, plus minimal maintenance helpers. Every upsert's
/// `meta` must carry `embedding_model`; mixing models in one index is rejected.
#[async_trait]
pub trait VectorStore: Send + Sync {
    async fn upsert(&self, id: &str, emb: &[f32], meta: Value) -> Result<(), VectorizerError>;
    async fn knn(
        &self,
        emb: &[f32],
        k: usize,
        filter: VectorFilter,
    ) -> Result<Vec<VectorHit>, VectorizerError>;
    async fn delete(&self, id: &str) -> Result<bool, VectorizerError>;
    async fn clear(&self) -> Result<(), VectorizerError>;
    async fn count(&self) -> Result<u64, VectorizerError>;
}

pub(crate) fn model_from_meta(meta: &Value) -> Result<&str, VectorizerError> {
    meta.get("embedding_model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .ok_or_else(|| {
            VectorizerError::Store("vector metadata must contain non-empty embedding_model".into())
        })
}

pub(crate) fn vector_to_json(emb: &[f32]) -> String {
    // Compact JSON array of finite floats.
    let mut out = String::with_capacity(emb.len() * 10 + 2);
    out.push('[');
    for (index, value) in emb.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&format!("{}", value));
    }
    out.push(']');
    out
}

pub(crate) fn parse_vector_json(text: &str) -> Result<Vec<f32>, VectorizerError> {
    let values: Vec<f64> = serde_json::from_str(text).map_err(|error| {
        VectorizerError::InvalidResponse(format!("invalid stored vector: {error}"))
    })?;
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        if !value.is_finite() {
            return Err(VectorizerError::InvalidResponse(
                "stored vector contains non-finite value".into(),
            ));
        }
        out.push(value as f32);
    }
    if out.is_empty() {
        return Err(VectorizerError::InvalidResponse(
            "stored vector is empty".into(),
        ));
    }
    Ok(out)
}

pub(crate) fn validate_vector(emb: &[f32]) -> Result<(), VectorizerError> {
    if emb.is_empty() {
        return Err(VectorizerError::InvalidResponse(
            "embedding vector is empty".into(),
        ));
    }
    if emb.iter().any(|value| !value.is_finite()) {
        return Err(VectorizerError::InvalidResponse(
            "embedding vector contains non-finite value".into(),
        ));
    }
    Ok(())
}
