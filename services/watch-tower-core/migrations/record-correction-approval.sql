ALTER TABLE watch_tower.timetable_record_type
    ADD COLUMN IF NOT EXISTS correction_requires_approval boolean NOT NULL DEFAULT false;

CREATE TABLE IF NOT EXISTS watch_tower.record_correction_proposal (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text NOT NULL,
    record_type text NOT NULL,
    request_key text NOT NULL,
    proposed_by text NOT NULL,
    issuer text NOT NULL,
    client_id text NOT NULL,
    identity_subject text NOT NULL,
    write_grant_id text NOT NULL,
    request jsonb NOT NULL,
    preview jsonb NOT NULL,
    status text NOT NULL DEFAULT 'pendingApproval'
        CHECK (status IN ('pendingApproval','applied','rejected','stale')),
    created_at timestamptz NOT NULL DEFAULT now(),
    decided_at timestamptz,
    decided_by text,
    decided_client_id text,
    applied_revision bigint,
    UNIQUE (subject_id,domain_id,issuer,client_id,identity_subject,request_key),
    FOREIGN KEY (subject_id,domain_id,record_id)
        REFERENCES watch_tower.record(subject_id,domain_id,id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS record_correction_proposal_scope
    ON watch_tower.record_correction_proposal(subject_id,domain_id,created_at DESC);
