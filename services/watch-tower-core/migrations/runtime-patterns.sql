ALTER TABLE watch_tower.ingest_source
    ADD COLUMN next_token_hash bytea UNIQUE,
    ADD COLUMN rotation_expires_at timestamptz,
    ADD COLUMN completed_rotation_hash bytea,
    ADD CHECK (num_nonnulls(next_token_hash,rotation_expires_at) IN (0,2));

ALTER TABLE watch_tower.ingest_event_key
    ADD COLUMN rotation_token_hash bytea,
    ADD COLUMN reserved_at timestamptz;
ALTER TABLE watch_tower.ingest_event_key ALTER COLUMN reserved_at SET DEFAULT clock_timestamp();
CREATE INDEX ingest_event_key_reconciliation ON watch_tower.ingest_event_key
    (subject_id,domain_id,occurred_at,kind,source_id,event_key);
CREATE INDEX rule_evaluation_reconciliation ON watch_tower.rule_evaluation_queue
    (subject_id,domain_id,created_at,id) WHERE status IN ('claimed','pending');
CREATE INDEX ingest_event_rotation_confirmed ON watch_tower.ingest_event_key
    (subject_id,domain_id,source_id,rotation_token_hash) WHERE persisted AND rotation_token_hash IS NOT NULL;

CREATE TABLE watch_tower.source_rotation_receipt (
    subject_id text NOT NULL, domain_id text NOT NULL, source_id text NOT NULL,
    token_hash bytea NOT NULL,
    PRIMARY KEY(subject_id,domain_id,source_id,token_hash),
    FOREIGN KEY(subject_id,domain_id,source_id) REFERENCES watch_tower.ingest_source(subject_id,domain_id,source_id) ON DELETE CASCADE
);

CREATE FUNCTION watch_tower.source_token_matches(s watch_tower.ingest_source, p_hash bytea)
RETURNS boolean LANGUAGE sql VOLATILE AS $$
    SELECT s.token_hash=p_hash OR coalesce(s.next_token_hash=p_hash AND s.rotation_expires_at>clock_timestamp(),false)
$$;

CREATE TABLE watch_tower.series_empty_window (
    subject_id text NOT NULL, domain_id text NOT NULL, kind text NOT NULL, source_id text NOT NULL,
    window_start timestamptz NOT NULL, window_end timestamptz NOT NULL,
    CHECK(window_start<window_end),
    PRIMARY KEY(subject_id,domain_id,kind,source_id,window_start,window_end),
    FOREIGN KEY(subject_id,domain_id,source_id) REFERENCES watch_tower.ingest_source(subject_id,domain_id,source_id) ON DELETE CASCADE
);

ALTER TABLE watch_tower.timetable_plan ADD COLUMN occurrence_skipped boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION watch_tower.lock_ingest_source(p_hash bytea)
RETURNS SETOF watch_tower.ingest_source LANGUAGE plpgsql AS $$
DECLARE
    s watch_tower.ingest_source;
    owner_id text;
BEGIN
    SELECT src.subject_id INTO owner_id FROM watch_tower.ingest_source src
    WHERE (src.token_hash=p_hash OR (src.next_token_hash=p_hash AND src.rotation_expires_at>clock_timestamp())) AND src.enabled;
    IF NOT FOUND THEN RETURN; END IF;
    PERFORM FROM watch_tower.subject u WHERE u.id=owner_id AND u.lifecycle_state='active' FOR SHARE;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT src.* INTO s FROM watch_tower.ingest_source src
    WHERE (src.token_hash=p_hash OR (src.next_token_hash=p_hash AND src.rotation_expires_at>clock_timestamp())) AND src.subject_id=owner_id AND src.enabled FOR SHARE;
    IF NOT FOUND THEN RETURN; END IF;
    IF s.write_grant_id IS NOT NULL THEN
        PERFORM FROM watch_tower.consent_grant c
        WHERE c.grant_id=(SELECT selected.grant_id FROM watch_tower.select_domain_consent(
              s.subject_id,s.issuer_client_id,s.domain_id,'records.write') selected)
          AND c.grant_id=s.write_grant_id AND watch_tower.consent_is_active(c)
        FOR SHARE;
        IF NOT FOUND THEN RETURN; END IF;
        PERFORM FROM watch_tower.identity_link i
        WHERE (i.issuer,i.client_id,i.external_subject,i.subject_id)=
              (s.issuer,s.issuer_client_id,s.issuer_subject,s.subject_id)
          AND i.revoked_at IS NULL FOR SHARE;
        IF NOT FOUND THEN RETURN; END IF;
    END IF;
    RETURN NEXT s;
END $$;
