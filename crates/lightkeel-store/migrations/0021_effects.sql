-- The side-effect ledger: one row per call to an outside system, by the business occurrence
-- it is for (see lightkeel_core::effect). Written through the group commit like everything
-- else; `sent_unknown` rows have no expiry, they are kept until decided.
CREATE TABLE IF NOT EXISTS lightkeel_effects (
    resource      TEXT NOT NULL,
    key           TEXT NOT NULL,
    state         TEXT NOT NULL,
    task_id       UUID NOT NULL,
    attempt       INT NOT NULL,
    lease_token   BIGINT NOT NULL,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    sending_at_ms BIGINT,
    decided_at_ms BIGINT,
    outcome       JSONB,
    expires_at_ms BIGINT,
    PRIMARY KEY (resource, key)
) WITH (fillfactor = 80);

CREATE INDEX IF NOT EXISTS lightkeel_effects_unknown
    ON lightkeel_effects (resource, sending_at_ms) WHERE state = 'sent_unknown';
