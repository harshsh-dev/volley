-- The project is now Lightkeel: its tables, indexes and sequences take the "lightkeel_" prefix in
-- place of "volley_". Named one by one, as in 0015, so that tables of other software in the same
-- database keep their names.

ALTER TABLE IF EXISTS volley_tasks RENAME TO lightkeel_tasks;
ALTER TABLE IF EXISTS volley_task_graphs RENAME TO lightkeel_task_graphs;
ALTER TABLE IF EXISTS volley_queues RENAME TO lightkeel_queues;
ALTER TABLE IF EXISTS volley_owner RENAME TO lightkeel_owner;
ALTER TABLE IF EXISTS volley_idempotency RENAME TO lightkeel_idempotency;
ALTER TABLE IF EXISTS volley_dead_letters RENAME TO lightkeel_dead_letters;
ALTER TABLE IF EXISTS volley_replays RENAME TO lightkeel_replays;
ALTER TABLE IF EXISTS volley_audit RENAME TO lightkeel_audit;
ALTER TABLE IF EXISTS volley_resources RENAME TO lightkeel_resources;
ALTER INDEX IF EXISTS volley_tasks_pkey RENAME TO lightkeel_tasks_pkey;
ALTER INDEX IF EXISTS volley_task_graphs_pkey RENAME TO lightkeel_task_graphs_pkey;
ALTER INDEX IF EXISTS volley_queues_pkey RENAME TO lightkeel_queues_pkey;
ALTER INDEX IF EXISTS volley_owner_pkey RENAME TO lightkeel_owner_pkey;
ALTER INDEX IF EXISTS volley_idempotency_pkey RENAME TO lightkeel_idempotency_pkey;
ALTER INDEX IF EXISTS volley_dead_letters_pkey RENAME TO lightkeel_dead_letters_pkey;
ALTER INDEX IF EXISTS volley_replays_pkey RENAME TO lightkeel_replays_pkey;
ALTER INDEX IF EXISTS volley_audit_pkey RENAME TO lightkeel_audit_pkey;
ALTER INDEX IF EXISTS volley_resources_pkey RENAME TO lightkeel_resources_pkey;
ALTER INDEX IF EXISTS volley_audit_entry RENAME TO lightkeel_audit_entry;
ALTER INDEX IF EXISTS volley_audit_queue RENAME TO lightkeel_audit_queue;
ALTER INDEX IF EXISTS volley_dead_letters_age RENAME TO lightkeel_dead_letters_age;
ALTER INDEX IF EXISTS volley_dead_letters_queue RENAME TO lightkeel_dead_letters_queue;
ALTER INDEX IF EXISTS volley_idempotency_expires RENAME TO lightkeel_idempotency_expires;
ALTER INDEX IF EXISTS volley_replays_age RENAME TO lightkeel_replays_age;
ALTER INDEX IF EXISTS volley_task_graphs_idempotency RENAME TO lightkeel_task_graphs_idempotency;
ALTER INDEX IF EXISTS volley_task_graphs_paged RENAME TO lightkeel_task_graphs_paged;
ALTER INDEX IF EXISTS volley_task_graphs_resident_waiting RENAME TO lightkeel_task_graphs_resident_waiting;
ALTER INDEX IF EXISTS volley_task_graphs_unstarted_key RENAME TO lightkeel_task_graphs_unstarted_key;
ALTER INDEX IF EXISTS volley_tasks_active RENAME TO lightkeel_tasks_active;
ALTER INDEX IF EXISTS volley_tasks_idempotency RENAME TO lightkeel_tasks_idempotency;
ALTER INDEX IF EXISTS volley_tasks_paged RENAME TO lightkeel_tasks_paged;
ALTER INDEX IF EXISTS volley_tasks_parent RENAME TO lightkeel_tasks_parent;
ALTER INDEX IF EXISTS volley_tasks_resident_waiting RENAME TO lightkeel_tasks_resident_waiting;
ALTER INDEX IF EXISTS volley_tasks_unstarted_key RENAME TO lightkeel_tasks_unstarted_key;
ALTER SEQUENCE IF EXISTS volley_audit_id_seq RENAME TO lightkeel_audit_id_seq;
ALTER TABLE lightkeel_owner RENAME CONSTRAINT volley_owner_only_row_check TO lightkeel_owner_only_row_check;
