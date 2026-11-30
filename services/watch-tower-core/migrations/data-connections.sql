CREATE TABLE watch_tower.data_connection (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL,
    source_id text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('external', 'managed')),
    issuer text NOT NULL,
    issuer_client_id text NOT NULL,
    issuer_subject text NOT NULL,
    write_grant_id text NOT NULL,
    scope jsonb NOT NULL,
    code_hash bytea UNIQUE,
    expires_at timestamptz NOT NULL,
    claimed_at timestamptz,
    revoked_at timestamptz,
    PRIMARY KEY (subject_id, domain_id, source_id)
);
