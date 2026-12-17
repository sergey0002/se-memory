//! Asynchronous embedding pipeline over the core database (task 23).
//!
//! Indexing never runs inside the ingest transaction: messages are discovered
//! by the worker/backfill from committed rows (`messages`), embeddings come
//! from the OpenAI-compatible endpoint (or a test provider), and the common
//! metadata/cache tables plus the selected vector backend are updated after
//! the HTTP call succeeds. Embedding failures/timeouts leave no partial index
//! rows or cache entries behind.
//!
//! Model consistency: `core_vector_index_meta` records the embedding model
//! of the active index and every row stores `embedding_model`. Indexing with a
//! different model returns `ModelMismatch` until an explicit [`Vectorizer::reindex`]
//! clears the old index and rebuilds it with the new model.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;

use crate::config::{AppConfig, EnvLookup, VectorizerConfig};
use crate::db::{DbPool, Dialect};
use crate::hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler};
use crate::ingest::HookError;

use super::embedding::embedding_content_hash;
use super::{
    EmbeddingProvider, OpenAiEmbeddingProvider, VectorFilter, VectorHit, VectorStore,
    VectorizerError, parse_vector_json, validate_vector, vector_to_json,
};

/// Name of the core message-vector index in `core_vector_index_meta`.
pub const MESSAGE_INDEX: &str = "messages";

/// Result of one indexing/backfill/reindex operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexStats {
    /// Messages/texts indexed.
    pub processed: usize,
    /// Indexed items whose embedding came from `core_embedding_cache`.
    pub cache_hits: usize,
    /// Indexed items whose embedding was fetched from the provider.
    pub embedded: usize,
    /// Number of provider HTTP calls made (one per uncached batch).
    pub http_requests: usize,
}

impl IndexStats {
    fn add(&mut self, other: IndexStats) {
        self.processed += other.processed;
        self.cache_hits += other.cache_hits;
        self.embedded += other.embedded;
        self.http_requests += other.http_requests;
    }
}

#[derive(Debug, Clone)]
struct PendingMessage {
    event_id: String,
    text: String,
    chat_id: String,
    project_id: Option<String>,
    sender_id: Option<String>,
    origin_server_ts: i64,
}

/// Message embedding/index pipeline.
pub struct Vectorizer {
    pool: DbPool,
    config: VectorizerConfig,
    provider: Arc<dyn EmbeddingProvider>,
    store: Arc<dyn VectorStore>,
    notify: Arc<Notify>,
}

impl std::fmt::Debug for Vectorizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Vectorizer")
            .field("model", &self.provider.model())
            .field("config", &self.config)
            .field("driver", &self.pool.driver())
            .finish_non_exhaustive()
    }
}

impl Vectorizer {
    /// Build from explicit provider/store (used by tests and future
    /// session-scoped integration).
    pub fn new(
        pool: DbPool,
        config: VectorizerConfig,
        provider: Arc<dyn EmbeddingProvider>,
        store: Arc<dyn VectorStore>,
    ) -> Self {
        Self {
            pool,
            config,
            provider,
            store,
            notify: Arc::new(Notify::new()),
        }
    }

    /// Build from application config: embedding endpoint reuses `ai.base_url`
    /// / `ai.api_key_env`, model/timeout from `vectorizer.*`, and the vector
    /// backend is selected by `vectorizer.backend` + `db.driver`.
    pub fn from_config(
        pool: DbPool,
        config: &AppConfig,
        lookup: EnvLookup<'_>,
    ) -> Result<Self, VectorizerError> {
        let provider = OpenAiEmbeddingProvider::from_app_config(config, lookup)?;
        let store = build_store(&pool, config)?;
        Ok(Self::new(
            pool,
            config.vectorizer.clone(),
            Arc::new(provider),
            store,
        ))
    }

    pub fn config(&self) -> &VectorizerConfig {
        &self.config
    }

    pub fn pool(&self) -> &DbPool {
        &self.pool
    }

    pub fn store(&self) -> &Arc<dyn VectorStore> {
        &self.store
    }

    pub fn provider(&self) -> &Arc<dyn EmbeddingProvider> {
        &self.provider
    }

    pub fn model(&self) -> &str {
        self.provider.model()
    }

    /// Wake a running worker after new messages/backfill work appears.
    pub fn wake(&self) {
        self.notify.notify_waiters();
    }

    async fn current_index_meta(&self) -> Result<Option<(String, i64)>, VectorizerError> {
        get_index_meta(&self.pool, MESSAGE_INDEX).await
    }

    async fn ensure_index_compatible(&self) -> Result<Option<(String, i64)>, VectorizerError> {
        let model = self.model().trim();
        if model.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "embedding provider model must not be empty".into(),
            ));
        }
        let meta = self.current_index_meta().await?;
        if let Some((found, _dim)) = &meta
            && found != model
        {
            return Err(VectorizerError::ModelMismatch {
                index: MESSAGE_INDEX.to_string(),
                expected: model.to_string(),
                found: found.clone(),
            });
        }
        Ok(meta)
    }

    /// Index one text/entity with caching and model checks. Writes nothing if
    /// the embedding provider fails.
    pub async fn index_text(
        &self,
        id: &str,
        text: &str,
        metadata: Value,
    ) -> Result<IndexStats, VectorizerError> {
        if id.trim().is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "vector id must not be empty".into(),
            ));
        }
        if text.trim().is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "cannot embed empty text".into(),
            ));
        }
        let model = self.model().trim().to_string();
        if model.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "embedding provider model must not be empty".into(),
            ));
        }
        let meta = self.ensure_index_compatible().await?;
        let content_hash = embedding_content_hash(text, &model);
        let mut stats = IndexStats::default();
        let vector = if let Some(cached) = cache_get(&self.pool, &content_hash, &model).await? {
            stats.cache_hits += 1;
            cached
        } else {
            let vectors = self.provider.embed(&[text.to_string()]).await?;
            stats.http_requests += 1;
            stats.embedded += 1;
            if vectors.len() != 1 {
                return Err(VectorizerError::InvalidResponse(format!(
                    "expected 1 embedding, got {}",
                    vectors.len()
                )));
            }
            let vector = vectors.into_iter().next().unwrap_or_default();
            validate_vector(&vector)?;
            vector
        };
        if let Some((_, dim)) = &meta
            && *dim as usize != vector.len()
        {
            return Err(VectorizerError::DimMismatch {
                index: MESSAGE_INDEX.to_string(),
                expected: *dim as usize,
                found: vector.len(),
            });
        }
        let dim = vector.len();
        let (entity_type, entity_id, mut meta_value) = prepare_metadata(id, &model, metadata);
        // Metadata sent to the backend store carries the model for its checks.
        let backend_meta = meta_value.clone();
        self.store.upsert(id, &vector, backend_meta).await?;
        if let Err(error) = ensure_index_meta(&self.pool, MESSAGE_INDEX, &model, dim).await {
            let _ = self.store.delete(id).await;
            return Err(error);
        }
        let now = chrono::Utc::now().to_rfc3339();
        if let Err(error) = upsert_embedding_row(
            &self.pool,
            id,
            &entity_type,
            &entity_id,
            &model,
            dim,
            &content_hash,
            &meta_value,
            &now,
        )
        .await
        {
            let _ = self.store.delete(id).await;
            return Err(error);
        }
        cache_put(
            &self.pool,
            &content_hash,
            &model,
            dim,
            &vector_to_json(&vector),
            &now,
        )
        .await?;
        if let Some(object) = meta_value.as_object_mut() {
            object.insert("id".into(), Value::String(id.to_string()));
        }
        stats.processed += 1;
        Ok(stats)
    }

    /// Index up to `limit` committed messages that do not yet have an index
    /// row. Uses one embeddings HTTP batch for all uncached unique texts and
    /// the persistent `(text, model)` cache for repeats.
    pub async fn process_pending(&self, limit: usize) -> Result<IndexStats, VectorizerError> {
        if limit == 0 {
            return Ok(IndexStats::default());
        }
        let model = self.model().trim().to_string();
        if model.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "embedding provider model must not be empty".into(),
            ));
        }
        let meta = self.ensure_index_compatible().await?;
        let pending = select_pending_messages(&self.pool, limit).await?;
        if pending.is_empty() {
            return Ok(IndexStats::default());
        }

        // Group unique content hashes, preserving first-seen order for a
        // deterministic HTTP batch.
        let mut hash_of: Vec<String> = Vec::with_capacity(pending.len());
        let mut unique_order: Vec<String> = Vec::new();
        let mut unique_texts: HashMap<String, String> = HashMap::new();
        for message in &pending {
            let hash = embedding_content_hash(&message.text, &model);
            if !unique_texts.contains_key(&hash) {
                unique_texts.insert(hash.clone(), message.text.clone());
                unique_order.push(hash.clone());
            }
            hash_of.push(hash);
        }

        // Cache hits first; only misses go to the HTTP endpoint.
        let mut vectors: HashMap<String, Vec<f32>> = HashMap::new();
        let mut missing_hashes: Vec<String> = Vec::new();
        for hash in &unique_order {
            if let Some(vector) = cache_get(&self.pool, hash, &model).await? {
                vectors.insert(hash.clone(), vector);
            } else {
                missing_hashes.push(hash.clone());
            }
        }
        let mut stats = IndexStats::default();
        let mut new_vectors: HashMap<String, Vec<f32>> = HashMap::new();
        if !missing_hashes.is_empty() {
            let inputs: Vec<String> = missing_hashes
                .iter()
                .map(|hash| unique_texts.get(hash).cloned().unwrap_or_default())
                .collect();
            // Provider failure returns before any DB/index write.
            let returned = self.provider.embed(&inputs).await?;
            stats.http_requests += 1;
            if returned.len() != missing_hashes.len() {
                return Err(VectorizerError::InvalidResponse(format!(
                    "expected {} embeddings, got {}",
                    missing_hashes.len(),
                    returned.len()
                )));
            }
            let mut dim: Option<usize> = None;
            for (hash, vector) in missing_hashes.iter().zip(returned) {
                validate_vector(&vector)?;
                if let Some(expected) = dim
                    && expected != vector.len()
                {
                    return Err(VectorizerError::InvalidResponse(format!(
                        "inconsistent embedding dimensions in batch: {expected} vs {}",
                        vector.len()
                    )));
                }
                dim = Some(vector.len());
                vectors.insert(hash.clone(), vector.clone());
                new_vectors.insert(hash.clone(), vector);
            }
        }

        // Validate dimension consistency with the existing index before any
        // vector/row writes.
        let batch_dim = vectors.values().next().map(Vec::len);
        if let (Some((_, meta_dim)), Some(dim)) = (&meta, batch_dim)
            && *meta_dim as usize != dim
        {
            return Err(VectorizerError::DimMismatch {
                index: MESSAGE_INDEX.to_string(),
                expected: *meta_dim as usize,
                found: dim,
            });
        }
        if let Some(dim) = batch_dim {
            for vector in vectors.values() {
                if vector.len() != dim {
                    return Err(VectorizerError::InvalidResponse(format!(
                        "inconsistent embedding dimensions: {dim} vs {}",
                        vector.len()
                    )));
                }
            }
        }

        let now = chrono::Utc::now().to_rfc3339();
        let mut written_hashes: HashSet<String> = HashSet::new();
        for (message, hash) in pending.iter().zip(hash_of.iter()) {
            let vector = vectors.get(hash).ok_or_else(|| {
                VectorizerError::InvalidResponse("missing embedding for pending message".into())
            })?;
            let metadata = message_metadata(message, &model);
            self.store
                .upsert(&message.event_id, vector, metadata.clone())
                .await?;
            ensure_index_meta(&self.pool, MESSAGE_INDEX, &model, vector.len()).await?;
            upsert_embedding_row(
                &self.pool,
                &message.event_id,
                "message",
                &message.event_id,
                &model,
                vector.len(),
                hash,
                &metadata,
                &now,
            )
            .await?;
            if !new_vectors.contains_key(hash) {
                stats.cache_hits += 1;
            } else {
                stats.embedded += 1;
            }
            if new_vectors.contains_key(hash) && written_hashes.insert(hash.clone()) {
                let vector_json = vector_to_json(vector);
                cache_put(&self.pool, hash, &model, vector.len(), &vector_json, &now).await?;
            }
            stats.processed += 1;
        }
        Ok(stats)
    }

    /// Explicit index backfill operation: process pending messages in batches
    /// up to `max_messages` (0 means no limit).
    pub async fn backfill(&self, max_messages: usize) -> Result<IndexStats, VectorizerError> {
        let limit = if max_messages == 0 {
            usize::MAX
        } else {
            max_messages
        };
        let batch = (self.config.batch_size as usize).max(1);
        let mut total = IndexStats::default();
        while total.processed < limit {
            let chunk = batch.min(limit - total.processed);
            let stats = self.process_pending(chunk).await?;
            let processed = stats.processed;
            if processed == 0 {
                break;
            }
            total.add(stats);
            if processed < chunk {
                break;
            }
        }
        Ok(total)
    }

    /// Explicit full reindex with the provider's current model. Clears the old
    /// vector table and embedding rows first, so vectors from different models
    /// never coexist. `max_messages = 0` reindexes all pending messages.
    pub async fn reindex(&self, max_messages: usize) -> Result<IndexStats, VectorizerError> {
        let model = self.model().trim();
        if model.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "embedding provider model must not be empty".into(),
            ));
        }
        delete_all_embeddings(&self.pool).await?;
        self.store.clear().await?;
        delete_index_meta(&self.pool, MESSAGE_INDEX).await?;
        self.backfill(max_messages).await
    }

    /// Embed a query text (cached by hash(text+model)) and return its vector.
    pub async fn embed_query(&self, text: &str) -> Result<Vec<f32>, VectorizerError> {
        if text.trim().is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "cannot embed empty query".into(),
            ));
        }
        let model = self.model().trim().to_string();
        if model.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "embedding provider model must not be empty".into(),
            ));
        }
        self.ensure_index_compatible().await?;
        let hash = embedding_content_hash(text, &model);
        if let Some(vector) = cache_get(&self.pool, &hash, &model).await? {
            return Ok(vector);
        }
        let vectors = self.provider.embed(&[text.to_string()]).await?;
        if vectors.len() != 1 {
            return Err(VectorizerError::InvalidResponse(format!(
                "expected 1 embedding, got {}",
                vectors.len()
            )));
        }
        let vector = vectors.into_iter().next().unwrap_or_default();
        validate_vector(&vector)?;
        let now = chrono::Utc::now().to_rfc3339();
        cache_put(
            &self.pool,
            &hash,
            &model,
            vector.len(),
            &vector_to_json(&vector),
            &now,
        )
        .await?;
        Ok(vector)
    }

    /// Search the active index; enforces the provider's model in the filter.
    pub async fn search(
        &self,
        emb: &[f32],
        k: usize,
        mut filter: VectorFilter,
    ) -> Result<Vec<VectorHit>, VectorizerError> {
        let model = self.model().trim().to_string();
        self.ensure_index_compatible().await?;
        if filter.embedding_model.is_none() {
            filter.embedding_model = Some(model);
        }
        self.store.knn(emb, k, filter).await
    }

    /// Start the background worker loop (graceful shutdown via handle).
    pub fn start_worker(self: &Arc<Self>) -> VectorizerWorker {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let this = Arc::clone(self);
        let task = tokio::spawn(async move {
            this.worker_loop(shutdown_rx).await;
        });
        VectorizerWorker {
            shutdown_tx,
            tasks: vec![task],
        }
    }

    async fn worker_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let batch = (self.config.batch_size as usize).max(1);
        loop {
            if *shutdown.borrow() {
                break;
            }
            loop {
                if *shutdown.borrow() {
                    return;
                }
                match self.process_pending(batch).await {
                    Ok(stats) if stats.processed > 0 => {
                        tracing::debug!(
                            plugin = "core",
                            module = "vectorizer",
                            processed = stats.processed,
                            cache_hits = stats.cache_hits,
                            embedded = stats.embedded,
                            "vectorizer indexed batch"
                        );
                        if stats.processed < batch {
                            break;
                        }
                    }
                    Ok(_) => break,
                    Err(error) => {
                        tracing::warn!(
                            plugin = "core",
                            module = "vectorizer",
                            error = %error,
                            "vectorizer batch failed"
                        );
                        break;
                    }
                }
            }
            let sleep =
                tokio::time::sleep(Duration::from_millis(self.config.poll_interval_ms.max(1)));
            tokio::pin!(sleep);
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = self.notify.notified() => {},
                _ = &mut sleep => {},
            }
        }
    }
}

/// Handle for graceful shutdown of the vectorizer worker.
pub struct VectorizerWorker {
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl VectorizerWorker {
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
}

impl Drop for VectorizerWorker {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

/// Post-commit `message.created` hook that only wakes the background worker
/// (never performs HTTP or any indexing inside the ingest transaction).
#[derive(Clone)]
pub struct VectorizerHookHandler {
    vectorizer: Arc<Vectorizer>,
}

#[async_trait]
impl InternalHandler for VectorizerHookHandler {
    async fn post_commit(&self, _event: &HookEvent) -> Result<(), HookError> {
        self.vectorizer.wake();
        Ok(())
    }
}

/// Register the vectorizer wake-up hook on post-commit `message.created`.
pub fn register_vectorizer_hook(
    engine: &HookEngine,
    vectorizer: Arc<Vectorizer>,
) -> VectorizerHookHandler {
    let handler = VectorizerHookHandler { vectorizer };
    engine.register_internal(
        HookRegistration::new("vectorizer", "message.created", HookPhase::PostCommit),
        handler.clone(),
    );
    handler
}

fn build_store(pool: &DbPool, config: &AppConfig) -> Result<Arc<dyn VectorStore>, VectorizerError> {
    let requested = config.vectorizer.backend.trim();
    let backend = match requested {
        "auto" => match pool.dialect() {
            Dialect::Sqlite => "sqlite-vec",
            Dialect::Postgres => "pgvector",
            Dialect::MySql => {
                return Err(VectorizerError::UnsupportedBackend(
                    "auto vectorizer backend has no MySQL implementation; set vectorizer.backend=qdrant"
                        .into(),
                ));
            }
        },
        other => other,
    };
    match backend {
        "sqlite-vec" => {
            #[cfg(feature = "vectorizer-sqlite")]
            {
                Ok(Arc::new(super::store_sqlite::SqliteVecStore::new(
                    pool.clone(),
                )?))
            }
            #[cfg(not(feature = "vectorizer-sqlite"))]
            {
                Err(VectorizerError::BackendUnavailable(
                    "vectorizer-sqlite feature is not compiled into this binary".into(),
                ))
            }
        }
        "pgvector" => {
            #[cfg(feature = "vectorizer-pg")]
            {
                Ok(Arc::new(super::store_pg::PgVectorStore::new(pool.clone())?))
            }
            #[cfg(not(feature = "vectorizer-pg"))]
            {
                Err(VectorizerError::BackendUnavailable(
                    "vectorizer-pg feature is not compiled into this binary".into(),
                ))
            }
        }
        "qdrant" => {
            #[cfg(feature = "vectorizer-qdrant")]
            {
                let url = config
                    .vectorizer
                    .qdrant_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|url| !url.is_empty())
                    .ok_or_else(|| {
                        VectorizerError::InvalidConfig(
                            "vectorizer.qdrant_url is required for backend=qdrant".into(),
                        )
                    })?;
                Ok(Arc::new(super::store_qdrant::QdrantVectorStore::new(
                    url,
                    &config.vectorizer.qdrant_collection,
                )?))
            }
            #[cfg(not(feature = "vectorizer-qdrant"))]
            {
                Err(VectorizerError::BackendUnavailable(
                    "vectorizer-qdrant feature is not compiled into this binary".into(),
                ))
            }
        }
        other => Err(VectorizerError::InvalidConfig(format!(
            "unsupported vectorizer.backend \"{other}\""
        ))),
    }
}

fn prepare_metadata(id: &str, model: &str, metadata: Value) -> (String, String, Value) {
    let mut object = match metadata {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    let entity_type = object
        .get("entity_type")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| "message".to_string());
    let entity_id = object
        .get("entity_id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| id.to_string());
    object.insert("entity_type".into(), Value::String(entity_type.clone()));
    object.insert("entity_id".into(), Value::String(entity_id.clone()));
    object.insert("embedding_model".into(), Value::String(model.to_string()));
    (entity_type, entity_id, Value::Object(object))
}

fn message_metadata(message: &PendingMessage, model: &str) -> Value {
    json!({
        "entity_type": "message",
        "entity_id": message.event_id,
        "event_id": message.event_id,
        "chat_id": message.chat_id,
        "project_id": message.project_id,
        "sender_id": message.sender_id,
        "origin_server_ts": message.origin_server_ts,
        "embedding_model": model,
    })
}

async fn get_index_meta(
    pool: &DbPool,
    index: &str,
) -> Result<Option<(String, i64)>, VectorizerError> {
    let row = match pool {
        DbPool::Sqlite(p) => {
            sqlx::query_as::<_, (String, i64)>(
                "SELECT embedding_model, dim FROM core_vector_index_meta WHERE index_name = ?",
            )
            .bind(index)
            .fetch_optional(p)
            .await?
        }
        DbPool::Postgres(p) => {
            sqlx::query_as::<_, (String, i64)>(
                "SELECT embedding_model, dim FROM core_vector_index_meta WHERE index_name = $1",
            )
            .bind(index)
            .fetch_optional(p)
            .await?
        }
        DbPool::MySql(p) => {
            sqlx::query_as::<_, (String, i64)>(
                "SELECT embedding_model, dim FROM core_vector_index_meta WHERE index_name = ?",
            )
            .bind(index)
            .fetch_optional(p)
            .await?
        }
    };
    Ok(row)
}

async fn ensure_index_meta(
    pool: &DbPool,
    index: &str,
    model: &str,
    dim: usize,
) -> Result<(), VectorizerError> {
    if let Some((found, found_dim)) = get_index_meta(pool, index).await? {
        if found != model {
            return Err(VectorizerError::ModelMismatch {
                index: index.to_string(),
                expected: model.to_string(),
                found,
            });
        }
        if found_dim as usize != dim {
            return Err(VectorizerError::DimMismatch {
                index: index.to_string(),
                expected: found_dim as usize,
                found: dim,
            });
        }
        return Ok(());
    }
    let now = chrono::Utc::now().to_rfc3339();
    let dim_i64 = i64::try_from(dim).unwrap_or(i64::MAX);
    let dialect = pool.dialect();
    let sql = match dialect {
        Dialect::Sqlite | Dialect::Postgres => format!(
            "INSERT INTO core_vector_index_meta (index_name, embedding_model, dim, updated_at) VALUES ({}, {}, {}, {}) ON CONFLICT (index_name) DO NOTHING",
            dialect.placeholder(1),
            dialect.placeholder(2),
            dialect.placeholder(3),
            dialect.placeholder(4),
        ),
        Dialect::MySql => "INSERT IGNORE INTO core_vector_index_meta (index_name, embedding_model, dim, updated_at) VALUES (?, ?, ?, ?)".to_string(),
    };
    match pool {
        DbPool::Sqlite(p) => {
            sqlx::query(&sql)
                .bind(index)
                .bind(model)
                .bind(dim_i64)
                .bind(&now)
                .execute(p)
                .await?;
        }
        DbPool::Postgres(p) => {
            sqlx::query(&sql)
                .bind(index)
                .bind(model)
                .bind(dim_i64)
                .bind(&now)
                .execute(p)
                .await?;
        }
        DbPool::MySql(p) => {
            sqlx::query(&sql)
                .bind(index)
                .bind(model)
                .bind(dim_i64)
                .bind(&now)
                .execute(p)
                .await?;
        }
    }
    if let Some((found, found_dim)) = get_index_meta(pool, index).await? {
        if found != model {
            return Err(VectorizerError::ModelMismatch {
                index: index.to_string(),
                expected: model.to_string(),
                found,
            });
        }
        if found_dim as usize != dim {
            return Err(VectorizerError::DimMismatch {
                index: index.to_string(),
                expected: found_dim as usize,
                found: dim,
            });
        }
    }
    Ok(())
}

async fn delete_index_meta(pool: &DbPool, index: &str) -> Result<(), VectorizerError> {
    match pool {
        DbPool::Sqlite(p) => {
            sqlx::query("DELETE FROM core_vector_index_meta WHERE index_name = ?")
                .bind(index)
                .execute(p)
                .await?;
        }
        DbPool::Postgres(p) => {
            sqlx::query("DELETE FROM core_vector_index_meta WHERE index_name = $1")
                .bind(index)
                .execute(p)
                .await?;
        }
        DbPool::MySql(p) => {
            sqlx::query("DELETE FROM core_vector_index_meta WHERE index_name = ?")
                .bind(index)
                .execute(p)
                .await?;
        }
    }
    Ok(())
}

async fn cache_get(
    pool: &DbPool,
    content_hash: &str,
    model: &str,
) -> Result<Option<Vec<f32>>, VectorizerError> {
    let row: Option<(String, i64)> = match pool {
        DbPool::Sqlite(p) => {
            sqlx::query_as(
                "SELECT vector, dim FROM core_embedding_cache WHERE content_hash = ? AND embedding_model = ?",
            )
            .bind(content_hash)
            .bind(model)
            .fetch_optional(p)
            .await?
        }
        DbPool::Postgres(p) => {
            sqlx::query_as(
                "SELECT vector, dim FROM core_embedding_cache WHERE content_hash = $1 AND embedding_model = $2",
            )
            .bind(content_hash)
            .bind(model)
            .fetch_optional(p)
            .await?
        }
        DbPool::MySql(p) => {
            sqlx::query_as(
                "SELECT vector, dim FROM core_embedding_cache WHERE content_hash = ? AND embedding_model = ?",
            )
            .bind(content_hash)
            .bind(model)
            .fetch_optional(p)
            .await?
        }
    };
    match row {
        Some((raw, stored_dim)) => {
            let vector = parse_vector_json(&raw)?;
            if stored_dim > 0 && vector.len() != stored_dim as usize {
                return Err(VectorizerError::InvalidResponse(format!(
                    "cached vector dimension mismatch: stored {stored_dim}, parsed {}",
                    vector.len()
                )));
            }
            Ok(Some(vector))
        }
        None => Ok(None),
    }
}

async fn cache_put(
    pool: &DbPool,
    content_hash: &str,
    model: &str,
    dim: usize,
    vector_json: &str,
    now: &str,
) -> Result<(), VectorizerError> {
    let dialect = pool.dialect();
    let (_, conflict) = dialect
        .upsert_clause(
            &["content_hash", "embedding_model"],
            &["dim", "vector", "created_at"],
            false,
        )
        .map_err(|error| VectorizerError::Db(error.to_string()))?;
    let sql = format!(
        "INSERT INTO core_embedding_cache (content_hash, embedding_model, dim, vector, created_at) VALUES ({}, {}, {}, {}, {}) {conflict}",
        dialect.placeholder(1),
        dialect.placeholder(2),
        dialect.placeholder(3),
        dialect.placeholder(4),
        dialect.placeholder(5),
    );
    let dim_i64 = i64::try_from(dim).unwrap_or(i64::MAX);
    match pool {
        DbPool::Sqlite(p) => {
            sqlx::query(&sql)
                .bind(content_hash)
                .bind(model)
                .bind(dim_i64)
                .bind(vector_json)
                .bind(now)
                .execute(p)
                .await?;
        }
        DbPool::Postgres(p) => {
            sqlx::query(&sql)
                .bind(content_hash)
                .bind(model)
                .bind(dim_i64)
                .bind(vector_json)
                .bind(now)
                .execute(p)
                .await?;
        }
        DbPool::MySql(p) => {
            sqlx::query(&sql)
                .bind(content_hash)
                .bind(model)
                .bind(dim_i64)
                .bind(vector_json)
                .bind(now)
                .execute(p)
                .await?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn upsert_embedding_row(
    pool: &DbPool,
    id: &str,
    entity_type: &str,
    entity_id: &str,
    model: &str,
    dim: usize,
    content_hash: &str,
    metadata: &Value,
    now: &str,
) -> Result<(), VectorizerError> {
    let dialect = pool.dialect();
    let (_, conflict) = dialect
        .upsert_clause(
            &["id"],
            &[
                "entity_type",
                "entity_id",
                "embedding_model",
                "dim",
                "content_hash",
                "metadata",
                "updated_at",
            ],
            false,
        )
        .map_err(|error| VectorizerError::Db(error.to_string()))?;
    let sql = format!(
        "INSERT INTO core_embeddings (id, entity_type, entity_id, embedding_model, dim, content_hash, metadata, created_at, updated_at) VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}) {conflict}",
        dialect.placeholder(1),
        dialect.placeholder(2),
        dialect.placeholder(3),
        dialect.placeholder(4),
        dialect.placeholder(5),
        dialect.placeholder(6),
        dialect.placeholder(7),
        dialect.placeholder(8),
        dialect.placeholder(9),
    );
    let metadata_json = serde_json::to_string(metadata).unwrap_or_else(|_| "{}".to_string());
    let dim_i64 = i64::try_from(dim).unwrap_or(i64::MAX);
    match pool {
        DbPool::Sqlite(p) => {
            sqlx::query(&sql)
                .bind(id)
                .bind(entity_type)
                .bind(entity_id)
                .bind(model)
                .bind(dim_i64)
                .bind(content_hash)
                .bind(metadata_json)
                .bind(now)
                .bind(now)
                .execute(p)
                .await?;
        }
        DbPool::Postgres(p) => {
            sqlx::query(&sql)
                .bind(id)
                .bind(entity_type)
                .bind(entity_id)
                .bind(model)
                .bind(dim_i64)
                .bind(content_hash)
                .bind(metadata_json)
                .bind(now)
                .bind(now)
                .execute(p)
                .await?;
        }
        DbPool::MySql(p) => {
            sqlx::query(&sql)
                .bind(id)
                .bind(entity_type)
                .bind(entity_id)
                .bind(model)
                .bind(dim_i64)
                .bind(content_hash)
                .bind(metadata_json)
                .bind(now)
                .bind(now)
                .execute(p)
                .await?;
        }
    }
    Ok(())
}

async fn delete_all_embeddings(pool: &DbPool) -> Result<(), VectorizerError> {
    match pool {
        DbPool::Sqlite(p) => {
            sqlx::query("DELETE FROM core_embeddings")
                .execute(p)
                .await?;
        }
        DbPool::Postgres(p) => {
            sqlx::query("DELETE FROM core_embeddings")
                .execute(p)
                .await?;
        }
        DbPool::MySql(p) => {
            sqlx::query("DELETE FROM core_embeddings")
                .execute(p)
                .await?;
        }
    }
    Ok(())
}

async fn select_pending_messages(
    pool: &DbPool,
    limit: usize,
) -> Result<Vec<PendingMessage>, VectorizerError> {
    let dialect = pool.dialect();
    let limit_ph = dialect.placeholder(1);
    let sql = format!(
        "SELECT m.event_id, COALESCE(m.text_body, ''), m.chat_id, m.project_id, m.sender_id, m.origin_server_ts \
         FROM messages m LEFT JOIN core_embeddings e ON e.id = m.event_id \
         WHERE m.is_deleted = FALSE AND m.text_body IS NOT NULL AND m.text_body <> '' AND e.id IS NULL \
         ORDER BY m.origin_server_ts, m.event_id LIMIT {limit_ph}"
    );
    let limit_i64 = i64::try_from(limit.min(i64::MAX as usize)).unwrap_or(i64::MAX);
    type Row = (String, String, String, Option<String>, Option<String>, i64);
    let rows: Vec<Row> = match pool {
        DbPool::Sqlite(p) => sqlx::query_as(&sql).bind(limit_i64).fetch_all(p).await?,
        DbPool::Postgres(p) => sqlx::query_as(&sql).bind(limit_i64).fetch_all(p).await?,
        DbPool::MySql(p) => sqlx::query_as(&sql).bind(limit_i64).fetch_all(p).await?,
    };
    Ok(rows
        .into_iter()
        .map(
            |(event_id, text, chat_id, project_id, sender_id, origin_server_ts)| PendingMessage {
                event_id,
                text,
                chat_id,
                project_id,
                sender_id,
                origin_server_ts,
            },
        )
        .collect())
}
