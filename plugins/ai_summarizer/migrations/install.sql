CREATE TABLE ai_summarizer_summaries (
    chat_id VARCHAR(255) NOT NULL,
    window_start BIGINT NOT NULL,
    project_id VARCHAR(255),
    summary TEXT NOT NULL,
    message_count INTEGER NOT NULL,
    topics TEXT NOT NULL,
    model VARCHAR(255),
    created_at VARCHAR(64) NOT NULL,
    PRIMARY KEY (chat_id, window_start)
);
CREATE INDEX ai_summarizer_summaries_project_idx ON ai_summarizer_summaries(project_id);
CREATE INDEX ai_summarizer_summaries_window_idx ON ai_summarizer_summaries(window_start);

CREATE TABLE ai_summarizer_chat_state (
    chat_id VARCHAR(255) PRIMARY KEY,
    project_id VARCHAR(255),
    last_message_ts BIGINT,
    last_summarized_ts BIGINT,
    messages_pending INTEGER NOT NULL DEFAULT 0,
    updated_at VARCHAR(64) NOT NULL
);
CREATE INDEX ai_summarizer_chat_state_project_idx ON ai_summarizer_chat_state(project_id);
