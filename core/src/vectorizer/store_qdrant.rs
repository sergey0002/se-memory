//! External Qdrant `VectorStore` backend (task 23, optional
//! `vectorizer-qdrant` sub-feature).
//!
//! This backend is compiled only when `vectorizer-qdrant` is enabled; it uses
//! `qdrant-client` and never appears in the default/`vectorizer` build graph.
//! Qdrant point IDs must be UUIDs, so arbitrary text IDs (ULID event IDs) are
//! mapped deterministically to a UUID derived from sha256(id); the original
//! id is kept in the point payload and restored in [`VectorHit::id`].

use std::sync::Arc;

use async_trait::async_trait;
use qdrant_client::qdrant::{
    CountPointsBuilder, CreateCollectionBuilder, DeletePointsBuilder, Distance, PointStruct,
    PointsIdsList, QueryPointsBuilder, ScrollPointsBuilder, UpsertPointsBuilder,
    VectorParamsBuilder,
};
use qdrant_client::{Payload, Qdrant};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use super::{
    VectorFilter, VectorHit, VectorStore, VectorizerError, model_from_meta, validate_vector,
};

#[derive(Clone)]
pub struct QdrantVectorStore {
    client: Arc<Qdrant>,
    collection: String,
    url: String,
}

impl std::fmt::Debug for QdrantVectorStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QdrantVectorStore")
            .field("collection", &self.collection)
            .finish_non_exhaustive()
    }
}

impl QdrantVectorStore {
    pub fn new(url: &str, collection: &str) -> Result<Self, VectorizerError> {
        let url = url.trim();
        if url.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "vectorizer.qdrant_url must not be empty".into(),
            ));
        }
        let collection = collection.trim();
        if collection.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "vectorizer.qdrant_collection must not be empty".into(),
            ));
        }
        let client = Qdrant::from_url(url).build().map_err(|error| {
            VectorizerError::BackendUnavailable(format!("qdrant client: {error}"))
        })?;
        Ok(Self {
            client: Arc::new(client),
            collection: collection.to_string(),
            url: url.to_string(),
        })
    }

    pub fn collection(&self) -> &str {
        &self.collection
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    async fn ensure_collection(&self, dim: usize) -> Result<(), VectorizerError> {
        let exists = self
            .client
            .collection_exists(&self.collection)
            .await
            .map_err(qdrant_error)?;
        if !exists {
            self.client
                .create_collection(
                    CreateCollectionBuilder::new(&self.collection)
                        .vectors_config(VectorParamsBuilder::new(dim as u64, Distance::Cosine)),
                )
                .await
                .map_err(qdrant_error)?;
        }
        Ok(())
    }

    async fn ensure_model(&self, requested: &str) -> Result<(), VectorizerError> {
        let exists = self
            .client
            .collection_exists(&self.collection)
            .await
            .map_err(qdrant_error)?;
        if !exists {
            return Ok(());
        }
        let response = self
            .client
            .scroll(
                ScrollPointsBuilder::new(&self.collection)
                    .limit(1)
                    .with_payload(true),
            )
            .await
            .map_err(qdrant_error)?;
        if let Some(point) = response.result.first() {
            let payload = Payload::from(point.payload.clone());
            let value: Value = payload.into();
            if let Some(found) = value.get("embedding_model").and_then(Value::as_str)
                && found != requested
            {
                return Err(VectorizerError::ModelMismatch {
                    index: self.collection.clone(),
                    expected: requested.to_string(),
                    found: found.to_string(),
                });
            }
        }
        Ok(())
    }
}

fn qdrant_error(error: qdrant_client::QdrantError) -> VectorizerError {
    // Error text is client-generated; avoid including configured credentials
    // (Qdrant URL is not embedded in errors by the client).
    VectorizerError::Store(format!("qdrant error: {error}"))
}

fn point_uuid(id: &str) -> String {
    let digest = Sha256::digest(id.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // RFC 4122 version 4 / variant bits so Qdrant accepts it as a UUID.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

#[async_trait]
impl VectorStore for QdrantVectorStore {
    async fn upsert(&self, id: &str, emb: &[f32], meta: Value) -> Result<(), VectorizerError> {
        validate_vector(emb)?;
        let model = model_from_meta(&meta)?;
        self.ensure_collection(emb.len()).await?;
        self.ensure_model(model).await?;
        let mut payload_map: Map<String, Value> = match meta {
            Value::Object(map) => map,
            _ => Map::new(),
        };
        payload_map.insert("id".into(), Value::String(id.to_string()));
        let payload = Payload::try_from(Value::Object(payload_map))
            .map_err(|error| VectorizerError::InvalidConfig(format!("qdrant payload: {error}")))?;
        let point = PointStruct::new(point_uuid(id), emb.to_vec(), payload);
        self.client
            .upsert_points(UpsertPointsBuilder::new(&self.collection, vec![point]).wait(true))
            .await
            .map_err(qdrant_error)?;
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
        let exists = self
            .client
            .collection_exists(&self.collection)
            .await
            .map_err(qdrant_error)?;
        if !exists {
            return Ok(Vec::new());
        }
        if let Some(requested) = &filter.embedding_model {
            self.ensure_model(requested).await?;
        }
        let filtered =
            filter.chat_id.is_some() || filter.project_id.is_some() || filter.entity_type.is_some();
        let total = usize::try_from(self.count().await?).unwrap_or(usize::MAX);
        if total == 0 {
            return Ok(Vec::new());
        }
        let mut candidates = if filtered {
            k.saturating_mul(8).max(64)
        } else {
            k
        }
        .clamp(1, total);
        loop {
            let response = self
                .client
                .query(
                    QueryPointsBuilder::new(&self.collection)
                        .query(emb.to_vec())
                        .limit(candidates as u64)
                        .with_payload(true),
                )
                .await
                .map_err(qdrant_error)?;
            let mut hits = Vec::new();
            for point in response.result {
                let payload = Payload::from(point.payload);
                let meta: Value = payload.into();
                if !filter.matches(&meta) {
                    continue;
                }
                let id = meta
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| point.id.map(|id| format!("{id:?}")))
                    .unwrap_or_default();
                hits.push(VectorHit {
                    id,
                    score: point.score as f64,
                    meta,
                });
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
        let exists = self
            .client
            .collection_exists(&self.collection)
            .await
            .map_err(qdrant_error)?;
        if !exists {
            return Ok(false);
        }
        let ids = PointsIdsList {
            ids: vec![point_uuid(id).into()],
        };
        self.client
            .delete_points(
                DeletePointsBuilder::new(&self.collection)
                    .points(ids)
                    .wait(true),
            )
            .await
            .map_err(qdrant_error)?;
        Ok(true)
    }

    async fn clear(&self) -> Result<(), VectorizerError> {
        let exists = self
            .client
            .collection_exists(&self.collection)
            .await
            .map_err(qdrant_error)?;
        if exists {
            self.client
                .delete_collection(&self.collection)
                .await
                .map_err(qdrant_error)?;
        }
        Ok(())
    }

    async fn count(&self) -> Result<u64, VectorizerError> {
        let exists = self
            .client
            .collection_exists(&self.collection)
            .await
            .map_err(qdrant_error)?;
        if !exists {
            return Ok(0);
        }
        let response = self
            .client
            .count(CountPointsBuilder::new(&self.collection).exact(true))
            .await
            .map_err(qdrant_error)?;
        Ok(response.result.map(|result| result.count).unwrap_or(0))
    }
}

#[cfg(test)]
mod tests {
    use super::point_uuid;

    #[test]
    fn point_uuid_is_deterministic_valid_uuid_shape() {
        let a = point_uuid("msg-1");
        let b = point_uuid("msg-1");
        let c = point_uuid("msg-2");
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_eq!(a.len(), 36);
        assert_eq!(a.as_bytes()[8], b'-');
        assert_eq!(a.as_bytes()[13], b'-');
        assert_eq!(a.as_bytes()[18], b'-');
        assert_eq!(a.as_bytes()[23], b'-');
    }
}
