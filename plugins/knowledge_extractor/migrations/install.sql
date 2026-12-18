CREATE TABLE knowledge_extractor_domains (
    domain_id VARCHAR(191) PRIMARY KEY,
    project_id VARCHAR(191) NOT NULL,
    name VARCHAR(255) NOT NULL,
    domain_key VARCHAR(255) NOT NULL,
    parent_id VARCHAR(191),
    description TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL,
    UNIQUE (project_id, domain_key),
    FOREIGN KEY (parent_id) REFERENCES knowledge_extractor_domains(domain_id)
);
CREATE INDEX knowledge_extractor_domains_project_idx ON knowledge_extractor_domains(project_id);
CREATE INDEX knowledge_extractor_domains_parent_idx ON knowledge_extractor_domains(parent_id);

CREATE TABLE knowledge_extractor_facts (
    fact_id VARCHAR(191) PRIMARY KEY,
    project_id VARCHAR(191) NOT NULL,
    chat_id VARCHAR(191),
    event_id VARCHAR(191) NOT NULL,
    kind VARCHAR(32) NOT NULL DEFAULT 'fact',
    fact_text TEXT NOT NULL,
    summary TEXT,
    confidence DOUBLE PRECISION,
    author_id VARCHAR(191),
    source_indices TEXT,
    event_ts BIGINT,
    model VARCHAR(255),
    prompt_hash VARCHAR(128),
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL
);
CREATE INDEX knowledge_extractor_facts_project_idx ON knowledge_extractor_facts(project_id, created_at);
CREATE INDEX knowledge_extractor_facts_event_idx ON knowledge_extractor_facts(event_id);
CREATE INDEX knowledge_extractor_facts_author_idx ON knowledge_extractor_facts(author_id);

CREATE TABLE knowledge_extractor_fact_domains (
    fact_id VARCHAR(191) NOT NULL,
    domain_id VARCHAR(191) NOT NULL,
    project_id VARCHAR(191) NOT NULL,
    created_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (fact_id, domain_id),
    FOREIGN KEY (fact_id) REFERENCES knowledge_extractor_facts(fact_id),
    FOREIGN KEY (domain_id) REFERENCES knowledge_extractor_domains(domain_id)
);
CREATE INDEX knowledge_extractor_fact_domains_domain_idx ON knowledge_extractor_fact_domains(domain_id);
CREATE INDEX knowledge_extractor_fact_domains_project_idx ON knowledge_extractor_fact_domains(project_id);

CREATE TABLE knowledge_extractor_relations (
    relation_id VARCHAR(191) PRIMARY KEY,
    project_id VARCHAR(191) NOT NULL,
    source_type VARCHAR(32) NOT NULL,
    source_id VARCHAR(191) NOT NULL,
    target_type VARCHAR(32) NOT NULL,
    target_id VARCHAR(191) NOT NULL,
    relation_type VARCHAR(64) NOT NULL,
    weight DOUBLE PRECISION,
    evidence_event_id VARCHAR(255) NOT NULL,
    metadata TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL,
    UNIQUE (project_id, source_type, source_id, target_type, target_id, relation_type)
);
CREATE INDEX knowledge_extractor_relations_src_idx ON knowledge_extractor_relations(project_id, source_type, source_id);
CREATE INDEX knowledge_extractor_relations_tgt_idx ON knowledge_extractor_relations(project_id, target_type, target_id);
CREATE INDEX knowledge_extractor_relations_evidence_idx ON knowledge_extractor_relations(evidence_event_id);
