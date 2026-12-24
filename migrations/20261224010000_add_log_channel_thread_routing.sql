-- Route group logs and report cards into forum topics of the log supergroup.
-- Zero keeps the previous behaviour (General topic).
ALTER TABLE log_channels ADD COLUMN IF NOT EXISTS log_thread_id bigint NOT NULL DEFAULT 0;
ALTER TABLE log_channels ADD COLUMN IF NOT EXISTS report_thread_id bigint NOT NULL DEFAULT 0;
