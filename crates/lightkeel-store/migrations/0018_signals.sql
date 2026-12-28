-- Signals of an execution: its inbox (signals sent to it, and the ids of those delivered)
-- and the signal it waits for (see lightkeel_core::TaskSignals). Null without. Tasks with a
-- plan keep their inbox in lightkeel_task_graphs.record.
ALTER TABLE lightkeel_tasks ADD COLUMN IF NOT EXISTS signals JSONB;
