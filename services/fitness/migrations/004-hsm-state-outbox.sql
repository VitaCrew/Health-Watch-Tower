-- Durable owner-to-HSM state changes for Fitness record corrections/deletions.
CREATE TABLE IF NOT EXISTS fitness.hsm_state_outbox (
    event_id text PRIMARY KEY,
    owner_id text NOT NULL,
    subject_id text NOT NULL,
    record_id text NOT NULL,
    record_kind text NOT NULL CHECK (record_kind IN ('workout_set')),
    revision bigint NOT NULL CHECK (revision > 0),
    deleted boolean NOT NULL,
    fact jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(fact) IN ('object','null')),
    occurred_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_owner text,
    lease_until timestamptz,
    applied_at timestamptz,
    last_failure_code text
);
CREATE INDEX IF NOT EXISTS fitness_hsm_state_outbox_ready_idx
    ON fitness.hsm_state_outbox (created_at)
    WHERE applied_at IS NULL;

ALTER TABLE fitness.hsm_state_outbox
    ADD COLUMN IF NOT EXISTS fact jsonb NOT NULL DEFAULT '{}'::jsonb;
