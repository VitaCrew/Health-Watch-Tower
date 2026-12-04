
CREATE TABLE watch_tower.record_source_alias (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text NOT NULL,
    registered_source_id text NOT NULL,
    identity_hash text PRIMARY KEY,
    approved_by text NOT NULL,
    evidence text NOT NULL,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(subject_id,domain_id,record_id) REFERENCES watch_tower.record(subject_id,domain_id,id) ON DELETE CASCADE
);
CREATE INDEX record_source_alias_record ON watch_tower.record_source_alias(subject_id,domain_id,record_id);

CREATE VIEW watch_tower.record_source_bindings AS
SELECT subject_id,domain_id,record_id,identity_hash,client_submitted,registered_source_id
FROM watch_tower.record_source_erasure_identity
UNION ALL
SELECT subject_id,domain_id,record_id,identity_hash,true,registered_source_id FROM watch_tower.record_source_alias;

CREATE OR REPLACE FUNCTION watch_tower.find_record_for_erasure_hash(p_hash text)
RETURNS TABLE(subject_id text, domain_id text, id text) LANGUAGE sql STABLE STRICT AS $$
    SELECT r.subject_id,r.domain_id,r.id FROM watch_tower.record r
    WHERE watch_tower.record_scope_hash(r.subject_id,r.domain_id,r.id)=p_hash
    UNION
    SELECT a.subject_id,a.domain_id,a.record_id FROM watch_tower.record_source_bindings a
    WHERE a.identity_hash=p_hash
$$;

CREATE FUNCTION watch_tower.erase_record_source_aliases() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO watch_tower.record_erasure_tombstone(record_hash,subject_hash)
    SELECT a.identity_hash,NEW.subject_hash FROM watch_tower.record_source_alias a
     WHERE watch_tower.record_scope_hash(a.subject_id,a.domain_id,a.record_id)=NEW.record_hash
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END
$$;
CREATE TRIGGER erase_record_source_aliases AFTER INSERT ON watch_tower.record_erasure_tombstone
FOR EACH ROW EXECUTE FUNCTION watch_tower.erase_record_source_aliases();

CREATE TABLE watch_tower.source_record_change_receipt (
    subject_id text NOT NULL, domain_id text NOT NULL, source_id text NOT NULL, change_id text NOT NULL,
    record_id text NOT NULL, fingerprint text NOT NULL, result jsonb NOT NULL,
    PRIMARY KEY(subject_id,domain_id,source_id,change_id),
    FOREIGN KEY(subject_id,domain_id,record_id) REFERENCES watch_tower.record(subject_id,domain_id,id) ON DELETE CASCADE
);

CREATE TABLE watch_tower.event_quality_policy (
    domain_id text NOT NULL, kind text NOT NULL, schema_version integer NOT NULL,
    version text NOT NULL, expression text NOT NULL, severity text NOT NULL CHECK (severity IN ('warning','hold')),
    PRIMARY KEY(domain_id,kind,schema_version),
    FOREIGN KEY(domain_id,kind,schema_version) REFERENCES watch_tower.ingest_type(domain_id,kind,schema_version)
);
CREATE TABLE watch_tower.event_quality_decision (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL, kind text NOT NULL, source_id text NOT NULL, event_key text NOT NULL,
    policy_version text NOT NULL, state text NOT NULL CHECK(state IN ('warning','held','approved','rejected')),
    event jsonb, occurred_at timestamptz NOT NULL, expires_at timestamptz NOT NULL,
    reviewed_by text, reviewed_at timestamptz,
    PRIMARY KEY(subject_id,domain_id,kind,source_id,event_key)
);
CREATE INDEX event_quality_expiry ON watch_tower.event_quality_decision(expires_at);

CREATE TABLE watch_tower.source_value_map (
    domain_id text NOT NULL, record_type text NOT NULL, source_id text NOT NULL, version text NOT NULL,
    target_field text NOT NULL, entries jsonb NOT NULL,
    PRIMARY KEY(domain_id,record_type,source_id,version),
    FOREIGN KEY(domain_id,record_type) REFERENCES watch_tower.timetable_record_type(domain_id,id)
);
CREATE TABLE watch_tower.record_source_mapping_receipt (
    subject_id text NOT NULL, domain_id text NOT NULL, record_id text NOT NULL, revision bigint NOT NULL,
    source_id text NOT NULL, map_version text NOT NULL, source_code text NOT NULL, relation text NOT NULL,
    PRIMARY KEY(subject_id,domain_id,record_id,revision),
    FOREIGN KEY(subject_id,domain_id,record_id) REFERENCES watch_tower.record(subject_id,domain_id,id) ON DELETE CASCADE
);

CREATE TABLE watch_tower.followup_execution_grant (
    token_hash bytea PRIMARY KEY, subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL, request_key text NOT NULL, worker_id text NOT NULL,
    executor_actor text NOT NULL, executor_client text NOT NULL, action text NOT NULL,
    requested_by text NOT NULL, requested_client text NOT NULL, write_grant text NOT NULL,
    last_checked_at timestamptz, issued_at timestamptz NOT NULL DEFAULT clock_timestamp(), expires_at timestamptz NOT NULL
);
CREATE INDEX followup_execution_grant_expiry ON watch_tower.followup_execution_grant(expires_at);
