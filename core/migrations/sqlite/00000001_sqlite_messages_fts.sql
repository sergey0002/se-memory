CREATE VIRTUAL TABLE messages_fts USING fts5(
    text_body,
    content='messages',
    content_rowid='rowid'
);

CREATE TRIGGER messages_fts_insert AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, text_body) VALUES (new.rowid, new.text_body);
END;

CREATE TRIGGER messages_fts_update AFTER UPDATE OF text_body ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text_body)
        VALUES ('delete', old.rowid, old.text_body);
    INSERT INTO messages_fts(rowid, text_body) VALUES (new.rowid, new.text_body);
END;

CREATE TRIGGER messages_fts_delete AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text_body)
        VALUES ('delete', old.rowid, old.text_body);
END;
