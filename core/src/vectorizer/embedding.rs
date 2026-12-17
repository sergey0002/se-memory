//! OpenAI-compatible embeddings provider and content hashing for the vector
//! cache/deup (task 23).
//!
//! Uses the same endpoint configuration as `ai.rs`: `ai.base_url` +
//! `ai.api_key_env`, with the embedding model from
//! `vectorizer.embedding_model`. No ML runtime is linked; embeddings are
//! always fetched over HTTP (`POST {base_url}/embeddings`).

use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::config::{AppConfig, EnvLookup, resolve_secret};

use super::{EmbeddingProvider, VectorizerError, validate_vector};

const RESPONSE_EXCERPT_LIMIT: usize = 512;
const RESPONSE_EXCERPT_CHARS: usize = 200;
const REDACTED: &str = "[REDACTED]";

/// Content hash for cache/dedup: `sha256(text + "\0" + model)` hex.
/// The model is part of the hash and also part of the cache primary key, so
/// vectors from different models can never alias each other.
pub fn embedding_content_hash(text: &str, model: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    hasher.update([0u8]);
    hasher.update(model.as_bytes());
    hex::encode(hasher.finalize())
}

/// HTTP provider for an OpenAI-compatible `/embeddings` endpoint.
pub struct OpenAiEmbeddingProvider {
    base_url: String,
    model: String,
    api_key: Option<String>,
    timeout: Duration,
    http: reqwest::Client,
}

impl std::fmt::Debug for OpenAiEmbeddingProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenAiEmbeddingProvider")
            .field("base_url", &self.base_url)
            .field("model", &self.model)
            .field("api_key", &self.api_key.as_ref().map(|_| REDACTED))
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl OpenAiEmbeddingProvider {
    /// Build a provider directly (useful for tests with a mock endpoint).
    pub fn new(
        base_url: impl Into<String>,
        model: impl Into<String>,
        api_key: Option<String>,
        timeout: Duration,
    ) -> Result<Self, VectorizerError> {
        let base_url = base_url.into().trim().trim_end_matches('/').to_string();
        if base_url.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "ai.base_url must not be empty".into(),
            ));
        }
        let rest = base_url
            .strip_prefix("http://")
            .or_else(|| base_url.strip_prefix("https://"));
        if rest.is_none_or(|rest| rest.is_empty() || rest.chars().any(char::is_whitespace)) {
            return Err(VectorizerError::InvalidConfig(
                "ai.base_url must be an http:// or https:// URL".into(),
            ));
        }
        let model = model.into().trim().to_string();
        if model.is_empty() {
            return Err(VectorizerError::InvalidConfig(
                "vectorizer.embedding_model must not be empty".into(),
            ));
        }
        if timeout.is_zero() {
            return Err(VectorizerError::InvalidConfig(
                "vectorizer.request_timeout_s must be greater than zero".into(),
            ));
        }
        let api_key = api_key
            .map(|key| key.trim().to_string())
            .filter(|key| !key.is_empty());
        // With the `jira` feature reqwest is compiled with `rustls-no-provider`
        // (shared dependency feature unification), so the ring provider must be
        // installed before building ANY reqwest client, including embeddings
        // when ai.enabled=false or no AI key is configured.
        #[cfg(feature = "jira")]
        crate::jira::install_rustls_provider();
        let http = reqwest::Client::builder().build().map_err(|error| {
            VectorizerError::InvalidConfig(format!("build HTTP client: {error}"))
        })?;
        Ok(Self {
            base_url,
            model,
            api_key,
            timeout,
            http,
        })
    }

    /// Build from the application config: `ai.base_url`, `ai.api_key_env`
    /// (optional key; unauthenticated local endpoints are allowed) and
    /// `vectorizer.embedding_model` / `vectorizer.request_timeout_s`.
    pub fn from_app_config(
        config: &AppConfig,
        lookup: EnvLookup<'_>,
    ) -> Result<Self, VectorizerError> {
        let api_key = config
            .ai
            .api_key_env
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .and_then(|name| resolve_secret(name, lookup));
        Self::new(
            config.ai.base_url.clone(),
            config.vectorizer.embedding_model.clone(),
            api_key,
            Duration::from_secs(config.vectorizer.request_timeout_s),
        )
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    async fn send_once(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, VectorizerError> {
        let url = format!("{}/embeddings", self.base_url);
        let body = json!({
            "model": self.model,
            "input": texts,
        });
        let mut request = self.http.post(&url).json(&body);
        if let Some(api_key) = &self.api_key {
            request = request.bearer_auth(api_key);
        }
        let response = request
            .send()
            .await
            .map_err(|error| self.map_transport(error))?;
        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            let excerpt = self.read_sanitized_excerpt(response).await;
            return Err(VectorizerError::HttpStatus { status, excerpt });
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|error| self.map_transport(error))?;
        self.parse_response(&bytes, texts.len())
    }

    fn map_transport(&self, error: reqwest::Error) -> VectorizerError {
        if error.is_timeout() {
            VectorizerError::Timeout {
                timeout_ms: u64::try_from(self.timeout.as_millis()).unwrap_or(u64::MAX),
            }
        } else {
            VectorizerError::Request(self.sanitize(&error.to_string()))
        }
    }

    async fn read_sanitized_excerpt(&self, mut response: reqwest::Response) -> String {
        let mut bytes = Vec::new();
        while bytes.len() < RESPONSE_EXCERPT_LIMIT {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    let remaining = RESPONSE_EXCERPT_LIMIT - bytes.len();
                    let take = remaining.min(chunk.len());
                    bytes.extend_from_slice(&chunk[..take]);
                    if take < chunk.len() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(_) => break,
            }
        }
        sanitize_excerpt(
            &String::from_utf8_lossy(&bytes),
            self.api_key.as_deref().unwrap_or(""),
        )
    }

    fn sanitize(&self, text: &str) -> String {
        sanitize_excerpt(text, self.api_key.as_deref().unwrap_or(""))
    }

    fn parse_response(
        &self,
        bytes: &[u8],
        expected_count: usize,
    ) -> Result<Vec<Vec<f32>>, VectorizerError> {
        let envelope: Value = serde_json::from_slice(bytes).map_err(|error| {
            VectorizerError::InvalidResponse(format!("response is not valid JSON: {error}"))
        })?;
        let data = envelope
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| VectorizerError::InvalidResponse("missing array field `data`".into()))?;
        if data.len() != expected_count {
            return Err(VectorizerError::InvalidResponse(format!(
                "expected {expected_count} embeddings, got {}",
                data.len()
            )));
        }
        // OpenAI-compatible endpoints may include an `index`; honor it when
        // present, otherwise preserve array order.
        let mut indexed: Vec<(usize, Vec<f32>)> = Vec::with_capacity(data.len());
        let mut seen = vec![false; expected_count];
        let mut dim: Option<usize> = None;
        for (position, item) in data.iter().enumerate() {
            let index = match item.get("index").and_then(Value::as_u64) {
                Some(index) => usize::try_from(index).map_err(|_| {
                    VectorizerError::InvalidResponse("embedding index out of range".into())
                })?,
                None => position,
            };
            if index >= expected_count || seen[index] {
                return Err(VectorizerError::InvalidResponse(
                    "embedding data contains duplicate or out-of-range index".into(),
                ));
            }
            seen[index] = true;
            let raw = item
                .get("embedding")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    VectorizerError::InvalidResponse(format!(
                        "embedding data[{position}] missing array `embedding`"
                    ))
                })?;
            let mut emb = Vec::with_capacity(raw.len());
            for value in raw {
                let number = value.as_f64().ok_or_else(|| {
                    VectorizerError::InvalidResponse(
                        "embedding contains non-numeric element".into(),
                    )
                })?;
                if !number.is_finite() {
                    return Err(VectorizerError::InvalidResponse(
                        "embedding contains non-finite element".into(),
                    ));
                }
                emb.push(number as f32);
            }
            validate_vector(&emb)?;
            match dim {
                Some(expected) if expected != emb.len() => {
                    return Err(VectorizerError::InvalidResponse(format!(
                        "inconsistent embedding dimensions: {expected} vs {}",
                        emb.len()
                    )));
                }
                None => dim = Some(emb.len()),
                _ => {}
            }
            indexed.push((index, emb));
        }
        indexed.sort_by_key(|(index, _)| *index);
        Ok(indexed.into_iter().map(|(_, emb)| emb).collect())
    }
}

fn sanitize_excerpt(text: &str, api_key: &str) -> String {
    let redacted = if api_key.is_empty() {
        text.to_string()
    } else {
        text.replace(api_key, REDACTED)
    };
    let cleaned = redacted.replace(['\r', '\n'], " ");
    let mut excerpt: String = cleaned.chars().take(RESPONSE_EXCERPT_CHARS).collect();
    if cleaned.chars().count() > RESPONSE_EXCERPT_CHARS {
        excerpt.push('…');
    }
    excerpt.trim().to_string()
}

#[async_trait]
impl EmbeddingProvider for OpenAiEmbeddingProvider {
    fn model(&self) -> &str {
        &self.model
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, VectorizerError> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        match tokio::time::timeout(self.timeout, self.send_once(texts)).await {
            Ok(result) => result,
            Err(_) => Err(VectorizerError::Timeout {
                timeout_ms: u64::try_from(self.timeout.as_millis()).unwrap_or(u64::MAX),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_hash_depends_on_text_and_model() {
        let a = embedding_content_hash("hello", "m1");
        let b = embedding_content_hash("hello", "m1");
        let c = embedding_content_hash("hello", "m2");
        let d = embedding_content_hash("hello2", "m1");
        assert_eq!(a.len(), 64);
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_ne!(a, d);
    }

    #[test]
    fn provider_validation_rejects_bad_url_model_timeout() {
        assert!(
            OpenAiEmbeddingProvider::new("ftp://x", "m", None, Duration::from_secs(1)).is_err()
        );
        assert!(
            OpenAiEmbeddingProvider::new("http://x", " ", None, Duration::from_secs(1)).is_err()
        );
        assert!(OpenAiEmbeddingProvider::new("http://x", "m", None, Duration::ZERO).is_err());
        assert!(
            OpenAiEmbeddingProvider::new("http://x", "m", None, Duration::from_secs(1)).is_ok()
        );
    }

    #[test]
    fn parse_response_reorders_by_index_and_validates() {
        let provider =
            OpenAiEmbeddingProvider::new("http://x", "m", None, Duration::from_secs(1)).unwrap();
        let raw =
            br#"{"data":[{"index":1,"embedding":[0.0,1.0]},{"index":0,"embedding":[1.0,0.0]}]}"#;
        let parsed = provider.parse_response(raw, 2).unwrap();
        assert_eq!(parsed, vec![vec![1.0, 0.0], vec![0.0, 1.0]]);
        let bad = br#"{"data":[{"embedding":[1.0]}]}"#;
        assert!(provider.parse_response(bad, 2).is_err());
        let nan = br#"{"data":[{"embedding":["x"]}]}"#;
        assert!(provider.parse_response(nan, 1).is_err());
    }

    #[test]
    fn sanitize_excerpt_redacts_key_and_truncates() {
        let text = format!("error sk-secret-key {}", "x".repeat(300));
        let clean = sanitize_excerpt(&text, "sk-secret-key");
        assert!(!clean.contains("sk-secret-key"));
        assert!(clean.contains(REDACTED));
        assert!(clean.chars().count() <= RESPONSE_EXCERPT_CHARS + 1);
    }
}
