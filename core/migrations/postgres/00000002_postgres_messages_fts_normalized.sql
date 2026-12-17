-- Task 19: PostgreSQL generated tsvector indexes COALESCE(normalized_body,
-- text_body), so tool-noise normalization controls full-text search while the
-- original full text remains in events.json / messages.text_body.

DROP INDEX IF EXISTS idx_messages_text_search;
ALTER TABLE messages DROP COLUMN IF EXISTS text_search;
ALTER TABLE messages
    ADD COLUMN text_search tsvector
    GENERATED ALWAYS AS (
        to_tsvector('russian', coalesce(nullif(normalized_body, ''), text_body, ''))
        || to_tsvector('english', coalesce(nullif(normalized_body, ''), text_body, ''))
    ) STORED;
CREATE INDEX idx_messages_text_search ON messages USING GIN (text_search);
