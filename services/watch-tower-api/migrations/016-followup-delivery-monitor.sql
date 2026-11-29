ALTER TABLE watch_tower.followup_request
    ADD COLUMN IF NOT EXISTS workflow_deadline_at timestamptz,
    ADD COLUMN IF NOT EXISTS workflow_deadline_alerted_at timestamptz;

CREATE INDEX IF NOT EXISTS followup_deadline_monitor_idx
    ON watch_tower.followup_request(workflow_deadline_at)
    WHERE dispatch_state='dispatched' AND workflow_finished_at IS NULL
      AND workflow_deadline_at IS NOT NULL;

INSERT INTO watch_tower.schema_migration(version)
VALUES (16) ON CONFLICT DO NOTHING;
