ALTER TABLE messages
    ADD COLUMN text_search tsvector
    GENERATED ALWAYS AS (
        to_tsvector('russian', coalesce(text_body, ''))
        || to_tsvector('english', coalesce(text_body, ''))
    ) STORED;

CREATE INDEX idx_messages_text_search ON messages USING GIN (text_search);
