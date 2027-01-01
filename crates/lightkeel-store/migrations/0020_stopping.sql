-- After a timeout: the attempt that has to stop before the retry starts (see
-- lightkeel_core::Stopping). Null otherwise.
ALTER TABLE lightkeel_tasks ADD COLUMN IF NOT EXISTS stopping JSONB;
