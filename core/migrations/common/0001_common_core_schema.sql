-- Portable core schema. VARCHAR keys are used instead of TEXT so MySQL can
-- index them; all key sizes also stay within InnoDB's utf8mb4 index limit.
CREATE TABLE projects (
    project_id VARCHAR(255) PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    metadata TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL
);

CREATE TABLE files (
    sha256 VARCHAR(64) PRIMARY KEY,
    disk_path TEXT NOT NULL,
    thumb_path TEXT,
    mime_type VARCHAR(255) NOT NULL,
    size_bytes BIGINT NOT NULL,
    width INTEGER,
    height INTEGER,
    duration_ms INTEGER,
    created_at VARCHAR(64) NOT NULL
);

CREATE TABLE sources (
    source_id VARCHAR(255) PRIMARY KEY,
    source_type VARCHAR(64) NOT NULL,
    external_id VARCHAR(255),
    display_name TEXT,
    avatar_sha256 VARCHAR(64),
    config TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL,
    UNIQUE (source_type, external_id),
    FOREIGN KEY (avatar_sha256) REFERENCES files(sha256)
);

CREATE TABLE chats (
    chat_id VARCHAR(255) PRIMARY KEY,
    source_id VARCHAR(255) NOT NULL,
    external_id VARCHAR(255),
    chat_type VARCHAR(32) NOT NULL,
    title TEXT,
    topic TEXT,
    avatar_sha256 VARCHAR(64),
    is_archived BOOLEAN NOT NULL DEFAULT FALSE,
    last_activity_ts BIGINT,
    backfill_cursor TEXT,
    metadata TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL,
    UNIQUE (source_id, external_id),
    FOREIGN KEY (source_id) REFERENCES sources(source_id),
    FOREIGN KEY (avatar_sha256) REFERENCES files(sha256)
);
CREATE INDEX idx_chats_source ON chats(source_id);
CREATE INDEX idx_chats_activity ON chats(last_activity_ts);

CREATE TABLE participants (
    participant_id VARCHAR(255) PRIMARY KEY,
    source_id VARCHAR(255) NOT NULL,
    external_id VARCHAR(255),
    display_name TEXT,
    username VARCHAR(255),
    avatar_sha256 VARCHAR(64),
    is_bot BOOLEAN NOT NULL DEFAULT FALSE,
    metadata TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL,
    UNIQUE (source_id, external_id),
    FOREIGN KEY (source_id) REFERENCES sources(source_id),
    FOREIGN KEY (avatar_sha256) REFERENCES files(sha256)
);

CREATE TABLE chat_participants (
    chat_id VARCHAR(255) NOT NULL,
    participant_id VARCHAR(255) NOT NULL,
    role VARCHAR(32),
    joined_at VARCHAR(64),
    left_at VARCHAR(64),
    PRIMARY KEY (chat_id, participant_id),
    FOREIGN KEY (chat_id) REFERENCES chats(chat_id),
    FOREIGN KEY (participant_id) REFERENCES participants(participant_id)
);

CREATE TABLE project_chats (
    project_id VARCHAR(255) NOT NULL,
    chat_id VARCHAR(255) NOT NULL,
    role VARCHAR(32) NOT NULL DEFAULT 'primary',
    assigned_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (project_id, chat_id),
    FOREIGN KEY (project_id) REFERENCES projects(project_id),
    FOREIGN KEY (chat_id) REFERENCES chats(chat_id)
);
CREATE INDEX idx_pc_chat ON project_chats(chat_id);

CREATE TABLE project_sources (
    project_id VARCHAR(255) NOT NULL,
    source_id VARCHAR(255) NOT NULL,
    assigned_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (project_id, source_id),
    FOREIGN KEY (project_id) REFERENCES projects(project_id),
    FOREIGN KEY (source_id) REFERENCES sources(source_id)
);

CREATE TABLE project_participants (
    project_id VARCHAR(255) NOT NULL,
    participant_id VARCHAR(255) NOT NULL,
    role VARCHAR(32) NOT NULL DEFAULT 'member',
    joined_at VARCHAR(64) NOT NULL,
    left_at VARCHAR(64),
    PRIMARY KEY (project_id, participant_id),
    FOREIGN KEY (project_id) REFERENCES projects(project_id),
    FOREIGN KEY (participant_id) REFERENCES participants(participant_id)
);

CREATE TABLE events (
    event_id VARCHAR(255) PRIMARY KEY,
    chat_id VARCHAR(255) NOT NULL,
    sender_id VARCHAR(255),
    event_type VARCHAR(255) NOT NULL,
    origin_server_ts BIGINT NOT NULL,
    received_at VARCHAR(64) NOT NULL,
    provenance VARCHAR(32) NOT NULL,
    json TEXT NOT NULL,
    FOREIGN KEY (chat_id) REFERENCES chats(chat_id),
    FOREIGN KEY (sender_id) REFERENCES participants(participant_id)
);
CREATE INDEX idx_events_chat_ts ON events(chat_id, origin_server_ts);
CREATE INDEX idx_events_type ON events(event_type);

-- Keep this as an ordinary rowid table: SQLite's external-content FTS5 needs
-- rowid for synchronization (audit M4). chat_id's FK is intentional (M3).
CREATE TABLE messages (
    event_id VARCHAR(255) PRIMARY KEY,
    chat_id VARCHAR(255) NOT NULL,
    sender_id VARCHAR(255),
    origin_server_ts BIGINT NOT NULL,
    msg_type VARCHAR(32) NOT NULL,
    text_body TEXT,
    reply_to_event_id VARCHAR(255),
    thread_root_id VARCHAR(255),
    is_edited BOOLEAN NOT NULL DEFAULT FALSE,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    edit_ts BIGINT,
    provenance VARCHAR(32) NOT NULL,
    project_id VARCHAR(255),
    metadata TEXT,
    FOREIGN KEY (event_id) REFERENCES events(event_id),
    FOREIGN KEY (chat_id) REFERENCES chats(chat_id)
);
CREATE INDEX idx_messages_chat_ts ON messages(chat_id, origin_server_ts);
CREATE INDEX idx_messages_sender ON messages(sender_id);
CREATE INDEX idx_messages_project ON messages(project_id, origin_server_ts);
CREATE INDEX idx_messages_reply ON messages(reply_to_event_id);

CREATE TABLE attachments (
    attachment_id VARCHAR(255) PRIMARY KEY,
    event_id VARCHAR(255) NOT NULL,
    sha256 VARCHAR(64) NOT NULL,
    filename TEXT,
    role VARCHAR(32) NOT NULL DEFAULT 'file',
    FOREIGN KEY (event_id) REFERENCES events(event_id),
    FOREIGN KEY (sha256) REFERENCES files(sha256)
);
CREATE INDEX idx_attachments_event ON attachments(event_id);
CREATE INDEX idx_attachments_sha ON attachments(sha256);

CREATE TABLE reactions (
    event_id VARCHAR(255) NOT NULL,
    participant_id VARCHAR(255) NOT NULL,
    emoji VARCHAR(64) NOT NULL,
    created_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (event_id, participant_id, emoji),
    FOREIGN KEY (event_id) REFERENCES events(event_id),
    FOREIGN KEY (participant_id) REFERENCES participants(participant_id)
);

CREATE TABLE mentions (
    event_id VARCHAR(255) NOT NULL,
    participant_id VARCHAR(255) NOT NULL,
    PRIMARY KEY (event_id, participant_id),
    FOREIGN KEY (event_id) REFERENCES events(event_id),
    FOREIGN KEY (participant_id) REFERENCES participants(participant_id)
);

CREATE TABLE core_transactions (
    txn_id VARCHAR(255) NOT NULL,
    source_id VARCHAR(255) NOT NULL,
    received_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (source_id, txn_id)
);

CREATE TABLE core_plugins (
    name VARCHAR(191) PRIMARY KEY,
    version VARCHAR(64) NOT NULL,
    schema_version INTEGER NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    config_hash VARCHAR(64),
    installed_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL
);

CREATE TABLE core_plugin_migrations (
    plugin VARCHAR(191) NOT NULL,
    version INTEGER NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    applied_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (plugin, version)
);

CREATE TABLE core_ai_tasks (
    task_id VARCHAR(255) PRIMARY KEY,
    plugin VARCHAR(191) NOT NULL,
    preprocessor VARCHAR(191) NOT NULL,
    hook VARCHAR(191),
    chat_id VARCHAR(255),
    project_id VARCHAR(255),
    payload TEXT NOT NULL,
    prompt_hash VARCHAR(64) NOT NULL,
    priority INTEGER NOT NULL DEFAULT 50,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at VARCHAR(64),
    error TEXT,
    created_at VARCHAR(64) NOT NULL,
    finished_at VARCHAR(64)
);
CREATE INDEX idx_ai_tasks_dispatch ON core_ai_tasks(status, priority, next_attempt_at);

-- Active dedup only: completed/failed tasks with the same hash remain valid.
CREATE TABLE core_ai_active_dedup (
    prompt_hash VARCHAR(64) PRIMARY KEY,
    task_id VARCHAR(255) NOT NULL,
    FOREIGN KEY (task_id) REFERENCES core_ai_tasks(task_id)
);

CREATE TABLE core_ai_cache (
    prompt_hash VARCHAR(64) PRIMARY KEY,
    model VARCHAR(255) NOT NULL,
    response TEXT NOT NULL,
    created_at VARCHAR(64) NOT NULL
);

CREATE TABLE core_backfill_jobs (
    job_id VARCHAR(255) PRIMARY KEY,
    source_id VARCHAR(255) NOT NULL,
    chat_id VARCHAR(255),
    from_ts BIGINT,
    to_ts BIGINT,
    job_cursor TEXT,
    status VARCHAR(32) NOT NULL DEFAULT 'queued',
    stats TEXT,
    created_at VARCHAR(64) NOT NULL,
    updated_at VARCHAR(64) NOT NULL
);

CREATE TABLE core_hook_failures (
    id VARCHAR(255) PRIMARY KEY,
    hook VARCHAR(191) NOT NULL,
    plugin VARCHAR(191) NOT NULL,
    event_id VARCHAR(255),
    error TEXT NOT NULL,
    rolled_back BOOLEAN NOT NULL,
    created_at VARCHAR(64) NOT NULL
);

CREATE TABLE core_appservices (
    token_hash VARCHAR(64) PRIMARY KEY,
    source_id VARCHAR(255) NOT NULL,
    appservice_id VARCHAR(255) NOT NULL,
    connector VARCHAR(191) NOT NULL,
    sender_localpart VARCHAR(255) NOT NULL,
    namespaces TEXT NOT NULL,
    registered_at VARCHAR(64) NOT NULL,
    FOREIGN KEY (source_id) REFERENCES sources(source_id)
);
CREATE INDEX idx_core_appservices_source ON core_appservices(source_id);

-- 701 indexed characters = 2804 bytes at utf8mb4, below InnoDB's 3072-byte
-- index-key ceiling. The bounds match Matrix identifiers/event transaction IDs.
CREATE TABLE core_send_txns (
    token_hash VARCHAR(64) NOT NULL,
    user_id VARCHAR(191) NOT NULL,
    room_id VARCHAR(191) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    txn_id VARCHAR(191) NOT NULL,
    event_id VARCHAR(255),
    PRIMARY KEY (token_hash, user_id, room_id, event_type, txn_id)
);

CREATE TABLE core_media_map (
    mxc VARCHAR(255) PRIMARY KEY,
    sha256 VARCHAR(64) NOT NULL,
    FOREIGN KEY (sha256) REFERENCES files(sha256)
);
