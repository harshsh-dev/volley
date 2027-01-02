-- Unknown outcomes: verified, or decided with reconcile.
-- The call whose unknown outcome a task waits for (lightkeel_core::EffectWait). Null otherwise.
ALTER TABLE lightkeel_tasks ADD COLUMN IF NOT EXISTS awaiting_effect JSONB;
-- The verifier's task that looks an unknown outcome up, and whether none will, so that it
-- needs reconciliation.
ALTER TABLE lightkeel_effects ADD COLUMN IF NOT EXISTS verify_task_id UUID;
ALTER TABLE lightkeel_effects
    ADD COLUMN IF NOT EXISTS needs_reconciliation BOOLEAN NOT NULL DEFAULT false;
