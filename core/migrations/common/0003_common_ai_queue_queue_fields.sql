-- Task 13: persistent queue/dispatch fields on core_ai_tasks.
-- Existing tables from 0001 are extended instead of recreated so deployed
-- databases migrate in place across SQLite, PostgreSQL and MySQL.
ALTER TABLE core_ai_tasks ADD COLUMN updated_at VARCHAR(64);
ALTER TABLE core_ai_tasks ADD COLUMN claimed_at VARCHAR(64);
ALTER TABLE core_ai_tasks ADD COLUMN claim_token VARCHAR(255);
ALTER TABLE core_ai_tasks ADD COLUMN batch_key VARCHAR(255);
ALTER TABLE core_ai_tasks ADD COLUMN model VARCHAR(255);
ALTER TABLE core_ai_tasks ADD COLUMN result_schema VARCHAR(191);
ALTER TABLE core_ai_tasks ADD COLUMN mode VARCHAR(32);
ALTER TABLE core_ai_tasks ADD COLUMN window_start BIGINT;
CREATE INDEX idx_ai_tasks_batch ON core_ai_tasks(batch_key, status);
