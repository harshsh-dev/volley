-- The project is now Volley: its tables, indexes and sequences drop the old "wo_" prefix.
-- Named one by one, so that tables of other software in the same database keep their names.
-- `resources` comes from 0013 and may not exist yet.

ALTER TABLE IF EXISTS wo_tasks RENAME TO volley_tasks;
ALTER TABLE IF EXISTS wo_task_graphs RENAME TO volley_task_graphs;
ALTER TABLE IF EXISTS wo_queues RENAME TO volley_queues;
ALTER TABLE IF EXISTS wo_owner RENAME TO volley_owner;
ALTER TABLE IF EXISTS wo_idempotency RENAME TO volley_idempotency;
ALTER TABLE IF EXISTS wo_dead_letters RENAME TO volley_dead_letters;
ALTER TABLE IF EXISTS wo_replays RENAME TO volley_replays;
ALTER TABLE IF EXISTS wo_audit RENAME TO volley_audit;
ALTER TABLE IF EXISTS wo_resources RENAME TO volley_resources;

ALTER INDEX IF EXISTS wo_tasks_pkey RENAME TO volley_tasks_pkey;
ALTER INDEX IF EXISTS wo_task_graphs_pkey RENAME TO volley_task_graphs_pkey;
ALTER INDEX IF EXISTS wo_queues_pkey RENAME TO volley_queues_pkey;
ALTER INDEX IF EXISTS wo_owner_pkey RENAME TO volley_owner_pkey;
ALTER INDEX IF EXISTS wo_idempotency_pkey RENAME TO volley_idempotency_pkey;
ALTER INDEX IF EXISTS wo_dead_letters_pkey RENAME TO volley_dead_letters_pkey;
ALTER INDEX IF EXISTS wo_replays_pkey RENAME TO volley_replays_pkey;
ALTER INDEX IF EXISTS wo_audit_pkey RENAME TO volley_audit_pkey;
ALTER INDEX IF EXISTS wo_resources_pkey RENAME TO volley_resources_pkey;
ALTER INDEX IF EXISTS wo_audit_entry RENAME TO volley_audit_entry;
ALTER INDEX IF EXISTS wo_audit_queue RENAME TO volley_audit_queue;
ALTER INDEX IF EXISTS wo_dead_letters_age RENAME TO volley_dead_letters_age;
ALTER INDEX IF EXISTS wo_dead_letters_queue RENAME TO volley_dead_letters_queue;
ALTER INDEX IF EXISTS wo_idempotency_expires RENAME TO volley_idempotency_expires;
ALTER INDEX IF EXISTS wo_replays_age RENAME TO volley_replays_age;
ALTER INDEX IF EXISTS wo_task_graphs_idempotency RENAME TO volley_task_graphs_idempotency;
ALTER INDEX IF EXISTS wo_task_graphs_paged RENAME TO volley_task_graphs_paged;
ALTER INDEX IF EXISTS wo_task_graphs_resident_waiting RENAME TO volley_task_graphs_resident_waiting;
ALTER INDEX IF EXISTS wo_task_graphs_unstarted_key RENAME TO volley_task_graphs_unstarted_key;
ALTER INDEX IF EXISTS wo_tasks_active RENAME TO volley_tasks_active;
ALTER INDEX IF EXISTS wo_tasks_idempotency RENAME TO volley_tasks_idempotency;
ALTER INDEX IF EXISTS wo_tasks_paged RENAME TO volley_tasks_paged;
ALTER INDEX IF EXISTS wo_tasks_parent RENAME TO volley_tasks_parent;
ALTER INDEX IF EXISTS wo_tasks_resident_waiting RENAME TO volley_tasks_resident_waiting;
ALTER INDEX IF EXISTS wo_tasks_unstarted_key RENAME TO volley_tasks_unstarted_key;

ALTER SEQUENCE IF EXISTS wo_audit_id_seq RENAME TO volley_audit_id_seq;
ALTER TABLE volley_owner RENAME CONSTRAINT wo_owner_only_row_check TO volley_owner_only_row_check;
