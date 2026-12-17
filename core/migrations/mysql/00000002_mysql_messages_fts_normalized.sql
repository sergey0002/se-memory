-- Task 19: MySQL FULLTEXT index for normalized message projections. The old
-- index on text_body stays for non-session/legacy rows; queries choose
-- normalized_body when it is non-empty and text_body otherwise (see
-- core/src/repo.rs search_fts).

ALTER TABLE messages ADD FULLTEXT INDEX idx_messages_normalized_body (normalized_body);
