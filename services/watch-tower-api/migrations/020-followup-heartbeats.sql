CREATE TABLE IF NOT EXISTS watch_tower.workflow_delivery_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    heartbeat_timeout interval NOT NULL DEFAULT interval '5 minutes'
        CHECK (heartbeat_timeout BETWEEN interval '1 minute' AND interval '1 hour'),
    updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO watch_tower.workflow_delivery_policy(singleton) VALUES(true)
ON CONFLICT(singleton) DO NOTHING;

ALTER TABLE watch_tower.followup_request
    ADD COLUMN IF NOT EXISTS workflow_heartbeat_deadline_at timestamptz,
    ADD COLUMN IF NOT EXISTS workflow_heartbeat_alerted_at timestamptz;

CREATE INDEX IF NOT EXISTS followup_workflow_heartbeat_idx
    ON watch_tower.followup_request(workflow_heartbeat_deadline_at)
    WHERE dispatch_state='dispatched' AND workflow_finished_at IS NULL;
