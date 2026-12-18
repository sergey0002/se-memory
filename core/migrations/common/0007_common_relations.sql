-- Portable polymorphic graph relations (task 24, spec §6.1/§13.1).
-- SQL is the source of truth for the graph module; any external graph backend
-- (Ladybug/Kùzu-class) would only be a projection (see state/semantic-graph.md).
-- Endpoints are polymorphic (type + id) and therefore intentionally have no
-- foreign keys. Key lengths keep the 6-column UNIQUE index below MySQL's
-- 3072-byte InnoDB limit with utf8mb4 (191+32+191+32+191+64 = 701 chars).
CREATE TABLE relations (
    relation_id VARCHAR(255) PRIMARY KEY,
    project_id VARCHAR(191) NOT NULL,
    source_type VARCHAR(32) NOT NULL,
    source_id VARCHAR(191) NOT NULL,
    target_type VARCHAR(32) NOT NULL,
    target_id VARCHAR(191) NOT NULL,
    relation_type VARCHAR(64) NOT NULL,
    -- DOUBLE PRECISION maps to PostgreSQL FLOAT8 (sqlx f64), MySQL DOUBLE and
    -- SQLite REAL affinity; plain REAL is FLOAT4 in PostgreSQL and fails f64 decode.
    weight DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    evidence_event_id VARCHAR(255),
    metadata TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL,
    UNIQUE (project_id, source_type, source_id, target_type, target_id, relation_type)
);
CREATE INDEX idx_relations_src ON relations(project_id, source_type, source_id, relation_type);
CREATE INDEX idx_relations_tgt ON relations(project_id, target_type, target_id, relation_type);
CREATE INDEX idx_relations_evidence ON relations(evidence_event_id);
