-- Schedules: the task each run submits, the cron expression, and how far it has run.
-- Written in the same transaction as the tasks its runs submit.
CREATE TABLE IF NOT EXISTS lightkeel_schedules (
    name TEXT PRIMARY KEY,
    schedule JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
