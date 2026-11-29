CREATE TABLE IF NOT EXISTS watch_tower.record_retention_hold (
    subject_id text NOT NULL,
    record_id text NOT NULL,
    authority_reference text NOT NULL,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz,
    released_at timestamptz,
    PRIMARY KEY(subject_id,record_id,authority_reference),
    CHECK (length(trim(authority_reference)) > 0),
    CHECK (length(trim(created_by)) > 0)
);
