
CREATE TABLE watch_tower.source_sync_run (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    source_id text NOT NULL,
    run_id text NOT NULL,
    kind text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    completed_pages integer,
    PRIMARY KEY (subject_id,domain_id,source_id,run_id),
    FOREIGN KEY (subject_id,domain_id,source_id)
        REFERENCES watch_tower.ingest_source(subject_id,domain_id,source_id) ON DELETE CASCADE,
    CHECK (window_end > window_start)
);
CREATE INDEX source_sync_run_expiry ON watch_tower.source_sync_run(expires_at);

CREATE TABLE watch_tower.domain_data_release (
    domain_id text NOT NULL,
    version text NOT NULL,
    digest text NOT NULL,
    manifest jsonb NOT NULL,
    activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    active boolean NOT NULL DEFAULT true,
    PRIMARY KEY(domain_id,version)
);
CREATE UNIQUE INDEX domain_data_release_active ON watch_tower.domain_data_release(domain_id) WHERE active;

ALTER TABLE watch_tower.timetable_record_type ADD COLUMN field_edit_policy jsonb;
ALTER TABLE watch_tower.series_profile ADD COLUMN measure_policy jsonb;

CREATE TABLE watch_tower.rule_comparison_partition (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    comparison_scope text NOT NULL,
    day_utc date NOT NULL,
    input_digest text NOT NULL,
    result jsonb NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY(subject_id,comparison_scope,day_utc)
);
CREATE INDEX rule_comparison_expiry ON watch_tower.rule_comparison_partition(expires_at);

CREATE TABLE watch_tower.data_sharing_policy (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL,
    client_id text NOT NULL,
    policy jsonb NOT NULL,
    PRIMARY KEY(subject_id,domain_id,client_id)
);
CREATE TABLE watch_tower.external_copy (
    subject_id text,
    domain_id text NOT NULL,
    record_id text,
    record_hash text NOT NULL,
    grant_id text,
    recipient text NOT NULL,
    copy_id text NOT NULL,
    revoked_at timestamptz,
    delivered_at timestamptz,
    confirmed_at timestamptz,
    PRIMARY KEY(recipient,copy_id)
);
CREATE INDEX external_copy_record ON watch_tower.external_copy(subject_id,domain_id,record_id);
CREATE INDEX external_copy_pending ON watch_tower.external_copy(recipient,revoked_at) WHERE confirmed_at IS NULL;

CREATE FUNCTION watch_tower.revoke_external_record_copies() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' OR NEW.deleted_at IS NOT NULL OR NEW.erasure_requested_at IS NOT NULL THEN
        UPDATE watch_tower.external_copy SET revoked_at=clock_timestamp(),subject_id=NULL,record_id=NULL
        WHERE (subject_id,domain_id,record_id)=(OLD.subject_id,OLD.domain_id,OLD.id) AND revoked_at IS NULL;
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER revoke_external_record_copies
    AFTER DELETE OR UPDATE OF deleted_at,erasure_requested_at ON watch_tower.record
    FOR EACH ROW EXECUTE FUNCTION watch_tower.revoke_external_record_copies();

CREATE INDEX external_copy_grant ON watch_tower.external_copy(grant_id) WHERE revoked_at IS NULL;
CREATE FUNCTION watch_tower.revoke_external_grant_copies() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' OR NOT watch_tower.consent_is_active(NEW) THEN
        UPDATE watch_tower.external_copy SET revoked_at=clock_timestamp(),subject_id=NULL,record_id=NULL,grant_id=NULL
        WHERE grant_id=OLD.grant_id AND revoked_at IS NULL;
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER revoke_external_grant_copies
    AFTER DELETE OR UPDATE OF revoked_at,expires_at ON watch_tower.consent_grant
    FOR EACH ROW EXECUTE FUNCTION watch_tower.revoke_external_grant_copies();

CREATE TABLE watch_tower.source_sync_page (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    source_id text NOT NULL,
    run_id text NOT NULL,
    page_no integer NOT NULL CHECK (page_no BETWEEN 1 AND 1000),
    event_keys text[] NOT NULL CHECK (cardinality(event_keys) BETWEEN 1 AND 500),
    PRIMARY KEY (subject_id,domain_id,source_id,run_id,page_no),
    FOREIGN KEY (subject_id,domain_id,source_id,run_id)
        REFERENCES watch_tower.source_sync_run ON DELETE CASCADE
);
