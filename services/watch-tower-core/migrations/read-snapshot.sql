CREATE TABLE watch_tower.read_snapshot (
    id text PRIMARY KEY,
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    scope bytea NOT NULL CHECK (octet_length(scope)=32),
    row_keys jsonb NOT NULL CHECK (jsonb_array_length(row_keys) BETWEEN 1 AND 2000),
    expires_at timestamptz NOT NULL DEFAULT (clock_timestamp()+interval '5 minutes')
);

CREATE INDEX read_snapshot_subject ON watch_tower.read_snapshot(subject_id);
