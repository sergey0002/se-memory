-- Vectorizer metadata/index bookkeeping (task 23). Portable SQLite/PostgreSQL/
-- MySQL DDL; vectors are stored portably as JSON arrays in the cache table for
-- dedup by (text, embedding_model). The active index tables live in the
-- backend-specific vector store:
--   SQLite  -> vec0 virtual table core_vec_embeddings (sqlite-vec extension),
--   Postgres-> runtime-created table core_vec_embeddings with pgvector `vector`,
--   external-> Qdrant collection (optional vectorizer-qdrant sub-feature).
-- These common tables are harmless when the vectorizer module is disabled.

CREATE TABLE core_embedding_cache (
    content_hash VARCHAR(64) NOT NULL,
    embedding_model VARCHAR(255) NOT NULL,
    dim INTEGER NOT NULL,
    vector TEXT NOT NULL,
    created_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (content_hash, embedding_model)
);
CREATE INDEX idx_embedding_cache_model ON core_embedding_cache(embedding_model);

CREATE TABLE core_embeddings (
    id VARCHAR(255) PRIMARY KEY,
    entity_type VARCHAR(32) NOT NULL DEFAULT 'message',
    entity_id VARCHAR(255) NOT NULL,
    embedding_model VARCHAR(255) NOT NULL,
    dim INTEGER NOT NULL,
    content_hash VARCHAR(64) NOT NULL,
    metadata TEXT,
    status VARCHAR(32) NOT NULL DEFAULT 'indexed',
    error TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL
);
CREATE INDEX idx_embeddings_model ON core_embeddings(embedding_model);
CREATE INDEX idx_embeddings_entity ON core_embeddings(entity_type, entity_id);

CREATE TABLE core_vector_index_meta (
    index_name VARCHAR(191) PRIMARY KEY,
    embedding_model VARCHAR(255) NOT NULL,
    dim INTEGER NOT NULL,
    updated_at VARCHAR(64) NOT NULL
);
