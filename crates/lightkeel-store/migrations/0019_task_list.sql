-- Labels of a task (see lightkeel_core::Labels); null without. Tasks with a plan keep theirs
-- in lightkeel_task_graphs.record.
ALTER TABLE lightkeel_tasks ADD COLUMN IF NOT EXISTS labels JSONB;

-- Every task and task with a plan, as GET /v1/tasks lists it (lightkeel_core::TaskSummary).
-- Written when the task is created, and again with its final state when the task is removed
-- (see lightkeel_core::Change::ListTask); in between, reads take the state from the task's
-- own row, so running a task writes nothing here. Kept until the task finished longer ago
-- than TASK_LIST_RETENTION_SECS. Block executions are not listed.
--
-- Only columns that never change are indexed, and pages keep room to spare, so the final
-- update is HOT: it rewrites the row in place and touches no index. A state filter reads
-- rows in time order instead.
CREATE TABLE IF NOT EXISTS lightkeel_task_list (
    id UUID NOT NULL,
    queue TEXT NOT NULL,
    state TEXT NOT NULL,
    graph BOOLEAN NOT NULL,
    labels JSONB,
    idempotency_key TEXT,
    attempt INT NOT NULL,
    max_attempts INT NOT NULL,
    priority SMALLINT NOT NULL,
    created_at_ms BIGINT NOT NULL,
    finished_at_ms BIGINT,
    error TEXT,
    -- In time order, so a new task adds to the end of the index rather than anywhere in it.
    PRIMARY KEY (created_at_ms, id)
) WITH (fillfactor = 90);

-- Lists are newest first: (created_at_ms, id) descending, within a queue (this index) or
-- not (the primary key).
CREATE INDEX IF NOT EXISTS lightkeel_task_list_queue
    ON lightkeel_task_list (queue, created_at_ms, id);
CREATE INDEX IF NOT EXISTS lightkeel_task_list_labels
    ON lightkeel_task_list USING GIN (labels jsonb_path_ops) WHERE labels IS NOT NULL;
CREATE INDEX IF NOT EXISTS lightkeel_task_list_key
    ON lightkeel_task_list (queue, idempotency_key text_pattern_ops)
    WHERE idempotency_key IS NOT NULL;

-- Tasks stored before this migration are listed too.
INSERT INTO lightkeel_task_list (id, queue, state, graph, idempotency_key, attempt, max_attempts,
    priority, created_at_ms, finished_at_ms, error)
SELECT id, queue, state, false, idempotency_key, attempt, max_attempts, priority, created_at_ms,
    finished_at_ms, error
FROM lightkeel_tasks WHERE parent_id IS NULL
ON CONFLICT (created_at_ms, id) DO NOTHING;
INSERT INTO lightkeel_task_list (id, queue, state, graph, idempotency_key, attempt, max_attempts,
    priority, created_at_ms, finished_at_ms, error)
SELECT id, queue, state, true, idempotency_key, 0,
    coalesce((record->>'max_attempts')::int, 0), priority, created_at_ms, finished_at_ms,
    record->>'error'
FROM lightkeel_task_graphs
ON CONFLICT (created_at_ms, id) DO NOTHING;
