-- Task 13 review fixes: portable unique keys for persistent batch windows and
-- cron schedule windows. NULL values are allowed multiple times in UNIQUE
-- indexes on SQLite, PostgreSQL and MySQL, so only active/open keys are set.
ALTER TABLE core_ai_tasks ADD COLUMN active_batch_key VARCHAR(255);
ALTER TABLE core_ai_tasks ADD COLUMN cron_key VARCHAR(255);
CREATE UNIQUE INDEX idx_ai_tasks_active_batch ON core_ai_tasks(active_batch_key);
CREATE UNIQUE INDEX idx_ai_tasks_cron_key ON core_ai_tasks(cron_key);
