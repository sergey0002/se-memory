-- Task 19: FTS for message projections indexes normalized_body when present
-- (tool-noise normalization), otherwise text_body. The SQLite FTS5 table is
-- rebuilt because the original external-content definition indexed only
-- text_body. Triggers pass the same COALESCE expression on insert/update/delete
-- so index maintenance stays consistent for all three dialects.

DROP TRIGGER IF EXISTS messages_fts_insert;
DROP TRIGGER IF EXISTS messages_fts_update;
DROP TRIGGER IF EXISTS messages_fts_delete;
DROP TABLE IF EXISTS messages_fts;

CREATE VIRTUAL TABLE messages_fts USING fts5(
    normalized_body,
    content='messages',
    content_rowid='rowid'
);

INSERT INTO messages_fts(rowid, normalized_body)
    SELECT rowid, COALESCE(NULLIF(normalized_body, ''), text_body) FROM messages;

CREATE TRIGGER messages_fts_insert AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, normalized_body)
        VALUES (new.rowid, COALESCE(NULLIF(new.normalized_body, ''), new.text_body));
END;

CREATE TRIGGER messages_fts_update AFTER UPDATE OF text_body, normalized_body ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, normalized_body)
        VALUES ('delete', old.rowid, COALESCE(NULLIF(old.normalized_body, ''), old.text_body));
    INSERT INTO messages_fts(rowid, normalized_body)
        VALUES (new.rowid, COALESCE(NULLIF(new.normalized_body, ''), new.text_body));
END;

CREATE TRIGGER messages_fts_delete AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, normalized_body)
        VALUES ('delete', old.rowid, COALESCE(NULLIF(old.normalized_body, ''), old.text_body));
END;
