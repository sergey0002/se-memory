-- Session Memory layer (task 18, "Бесконечные сессии" §3.1 and the
-- extended session-memory schema). Portable SQLite/PostgreSQL/MySQL DDL:
-- VARCHAR keys for MySQL index limits, TEXT for JSON/opaque payloads,
-- tabular FK declarations, ISO-8601 timestamps in VARCHAR(64).

ALTER TABLE messages ADD COLUMN token_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE messages ADD COLUMN salience REAL;
ALTER TABLE messages ADD COLUMN normalized_body TEXT;

CREATE TABLE agent_sessions (
    session_id VARCHAR(255) PRIMARY KEY,
    chat_id VARCHAR(255) NOT NULL,
    project_id VARCHAR(255),
    parent_session_id VARCHAR(255),
    external_session_id VARCHAR(255) NOT NULL,
    harness VARCHAR(64) NOT NULL,
    agent_kind VARCHAR(32) NOT NULL DEFAULT 'main',
    cwd TEXT,
    repo TEXT,
    branch VARCHAR(255),
    model VARCHAR(255),
    context_limit_tokens INTEGER,
    compact_threshold_tokens INTEGER,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    started_at VARCHAR(64) NOT NULL,
    ended_at VARCHAR(64),
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL,
    UNIQUE (chat_id),
    UNIQUE (harness, external_session_id),
    FOREIGN KEY (chat_id) REFERENCES chats(chat_id),
    FOREIGN KEY (project_id) REFERENCES projects(project_id),
    FOREIGN KEY (parent_session_id) REFERENCES agent_sessions(session_id)
);
CREATE INDEX idx_agent_sessions_project ON agent_sessions(project_id);
CREATE INDEX idx_agent_sessions_parent ON agent_sessions(parent_session_id);
CREATE INDEX idx_agent_sessions_harness ON agent_sessions(harness);

CREATE TABLE session_bindings (
    binding_id VARCHAR(255) PRIMARY KEY,
    session_id VARCHAR(255) NOT NULL,
    token_hash VARCHAR(64) NOT NULL,
    transport VARCHAR(32) NOT NULL,
    mcp_session_id VARCHAR(255),
    client_name VARCHAR(255),
    room_id VARCHAR(255),
    thread_root_event_id VARCHAR(255),
    created_at VARCHAR(64) NOT NULL,
    last_seen_at VARCHAR(64),
    revoked_at VARCHAR(64),
    FOREIGN KEY (session_id) REFERENCES agent_sessions(session_id)
);
CREATE UNIQUE INDEX idx_session_bindings_token ON session_bindings(token_hash);
CREATE INDEX idx_session_bindings_session ON session_bindings(session_id);
CREATE INDEX idx_session_bindings_room ON session_bindings(room_id, thread_root_event_id);

CREATE TABLE compaction_events (
    compaction_id VARCHAR(255) PRIMARY KEY,
    session_id VARCHAR(255) NOT NULL,
    trigger_kind VARCHAR(32) NOT NULL,
    from_event_id VARCHAR(255),
    to_event_id VARCHAR(255),
    summary_text TEXT NOT NULL,
    summary_tokens INTEGER,
    pre_tokens INTEGER,
    post_tokens INTEGER,
    model VARCHAR(255),
    prompt_hash VARCHAR(64),
    created_at VARCHAR(64) NOT NULL,
    FOREIGN KEY (session_id) REFERENCES agent_sessions(session_id)
);
CREATE INDEX idx_compaction_session ON compaction_events(session_id, created_at);

CREATE TABLE session_state (
    session_id VARCHAR(255) PRIMARY KEY,
    brief_md TEXT NOT NULL,
    current_task TEXT,
    decisions TEXT,
    constraints TEXT,
    open_questions TEXT,
    files_touched TEXT,
    version INTEGER NOT NULL DEFAULT 0,
    updated_at VARCHAR(64) NOT NULL,
    FOREIGN KEY (session_id) REFERENCES agent_sessions(session_id)
);

CREATE TABLE session_notes (
    note_id VARCHAR(255) PRIMARY KEY,
    session_id VARCHAR(255) NOT NULL,
    kind VARCHAR(32) NOT NULL,
    body TEXT NOT NULL,
    pinned BOOLEAN NOT NULL DEFAULT FALSE,
    evidence TEXT,
    supersedes VARCHAR(255),
    created_at VARCHAR(64) NOT NULL,
    created_by VARCHAR(32) NOT NULL,
    FOREIGN KEY (session_id) REFERENCES agent_sessions(session_id)
);
CREATE INDEX idx_session_notes_session ON session_notes(session_id, pinned, created_at);

CREATE TABLE session_checkpoints (
    checkpoint_id VARCHAR(255) PRIMARY KEY,
    session_id VARCHAR(255) NOT NULL,
    parent_checkpoint_id VARCHAR(255),
    trigger_kind VARCHAR(32) NOT NULL,
    covered_to_event_id VARCHAR(255),
    state_json TEXT NOT NULL,
    token_estimate INTEGER,
    created_at VARCHAR(64) NOT NULL,
    FOREIGN KEY (session_id) REFERENCES agent_sessions(session_id)
);
CREATE INDEX idx_checkpoints_session ON session_checkpoints(session_id, created_at);

CREATE TABLE summary_nodes (
    summary_id VARCHAR(255) PRIMARY KEY,
    scope_type VARCHAR(32) NOT NULL,
    scope_id VARCHAR(255) NOT NULL,
    level INTEGER NOT NULL,
    from_event_id VARCHAR(255),
    to_event_id VARCHAR(255),
    body TEXT NOT NULL,
    token_count INTEGER NOT NULL,
    model VARCHAR(255),
    prompt_hash VARCHAR(64),
    created_at VARCHAR(64) NOT NULL
);
CREATE INDEX idx_summary_scope ON summary_nodes(scope_type, scope_id, level);

CREATE TABLE session_leases (
    lease_id VARCHAR(255) PRIMARY KEY,
    project_id VARCHAR(255) NOT NULL,
    resource VARCHAR(255) NOT NULL,
    session_id VARCHAR(255) NOT NULL,
    expires_at VARCHAR(64) NOT NULL,
    created_at VARCHAR(64) NOT NULL,
    FOREIGN KEY (project_id) REFERENCES projects(project_id),
    FOREIGN KEY (session_id) REFERENCES agent_sessions(session_id)
);
CREATE INDEX idx_session_leases_project ON session_leases(project_id, resource, expires_at);

-- Persistent JSONL tailer cursors (audit A5): core-owned, independent of the
-- optional kv module. `source_id + path` identifies one watched transcript.
CREATE TABLE core_file_cursors (
    source_id VARCHAR(191) NOT NULL,
    path VARCHAR(512) NOT NULL,
    device BIGINT,
    inode BIGINT,
    byte_offset BIGINT NOT NULL DEFAULT 0,
    last_uuid VARCHAR(255),
    updated_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (source_id, path)
);
