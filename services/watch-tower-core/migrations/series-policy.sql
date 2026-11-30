ALTER TABLE watch_tower.series_profile ADD COLUMN requires_record boolean NOT NULL DEFAULT false;
ALTER TABLE watch_tower.series_sample ADD COLUMN parent_record_id text;
ALTER TABLE watch_tower.series_batch ADD COLUMN parent_record_id text;
ALTER TABLE watch_tower.series_batch ADD COLUMN snapshot_revision bigint;
ALTER TABLE watch_tower.series_batch DROP CONSTRAINT series_batch_sample_count_check;
ALTER TABLE watch_tower.series_batch ADD CONSTRAINT series_batch_sample_count_check
    CHECK (sample_count > 0 OR (sample_count = 0 AND snapshot_revision IS NOT NULL));
ALTER TABLE watch_tower.series_batch ADD CONSTRAINT series_batch_snapshot_revision_check
    CHECK (snapshot_revision IS NULL OR (snapshot_revision > 0 AND parent_record_id IS NOT NULL));
ALTER TABLE watch_tower.series_sample ADD FOREIGN KEY (subject_id,domain_id,parent_record_id)
    REFERENCES watch_tower.record(subject_id,domain_id,id) ON DELETE CASCADE;
ALTER TABLE watch_tower.series_batch ADD FOREIGN KEY (subject_id,domain_id,parent_record_id)
    REFERENCES watch_tower.record(subject_id,domain_id,id) ON DELETE CASCADE;
CREATE INDEX series_sample_parent_record ON watch_tower.series_sample(subject_id,domain_id,parent_record_id)
    WHERE parent_record_id IS NOT NULL;
CREATE INDEX series_batch_parent_record ON watch_tower.series_batch(subject_id,domain_id,parent_record_id)
    WHERE parent_record_id IS NOT NULL;

-- A sample at the cutoff remains readable until it is strictly older.
CREATE FUNCTION watch_tower.series_retention_cutoff(interval,timestamptz DEFAULT now())
RETURNS timestamptz LANGUAGE sql STABLE STRICT AS $$ SELECT $2-$1 $$;

CREATE OR REPLACE FUNCTION watch_tower.series_source_access_allowed(p_subject text, p_domain text, p_kind text, p_source text, p_provenance jsonb) RETURNS boolean
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE
    policy regprocedure;
    external_adapter text;
BEGIN
    SELECT write_adapter INTO external_adapter
      FROM watch_tower.series_profile WHERE (domain_id,kind)=(p_domain,p_kind);
    IF NOT FOUND THEN RETURN false; END IF;
    IF external_adapter IS NULL THEN
        IF p_provenance IS NULL THEN RETURN true; END IF;
        RETURN p_provenance=jsonb_build_object('authority','registered_source')
            AND EXISTS (
                SELECT FROM watch_tower.ingest_source s
                WHERE (subject_id,domain_id,source_id)=(p_subject,p_domain,p_source)
                  AND watch_tower.ingest_source_active(s) AND p_kind=ANY(allowed_series_kinds)
            );
    END IF;
    IF p_provenance IS NULL THEN RETURN false; END IF;
    SELECT read_check INTO policy FROM watch_tower.series_source_policy
    WHERE (domain_id,kind)=(p_domain,p_kind);
    IF NOT FOUND THEN RETURN false; END IF;
    RETURN watch_tower.invoke_source_access_check(
        policy,p_subject,p_domain,p_source,jsonb_build_object('kind',p_kind,'provenance',p_provenance),true
    );
END $$;

CREATE OR REPLACE FUNCTION watch_tower.series_source_write_allowed(p_subject text, p_domain text, p_kind text, p_source text, p_provenance jsonb) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    handler regprocedure;
    binding watch_tower.source_connection;
BEGIN
    IF p_provenance=jsonb_build_object('authority','registered_source') THEN
        PERFORM FROM watch_tower.ingest_source s
        JOIN watch_tower.series_profile p ON (p.domain_id,p.kind)=(s.domain_id,p_kind)
        WHERE (s.subject_id,s.domain_id,s.source_id)=(p_subject,p_domain,p_source)
          AND watch_tower.ingest_source_active(s) AND p_kind=ANY(s.allowed_series_kinds) AND p.write_adapter IS NULL
        FOR SHARE OF s;
        IF NOT FOUND THEN
            RAISE check_violation USING MESSAGE='series source grant is inactive';
        END IF;
        RETURN true;
    END IF;
    binding := watch_tower.series_source_binding(p_subject,p_domain,p_kind,p_provenance);
    IF binding IS NOT NULL THEN
        -- Permission changes update this binding row. Recheck after locking.
        PERFORM FROM watch_tower.source_connection c
        WHERE (c.subject_id,c.connection_type,c.connection_key)=
              (binding.subject_id,binding.connection_type,binding.connection_key) FOR SHARE;
        IF NOT FOUND THEN
            RAISE foreign_key_violation USING MESSAGE='series source connection is not registered';
        END IF;
    END IF;
    IF NOT watch_tower.series_source_access_allowed(p_subject,p_domain,p_kind,p_source,p_provenance) THEN
        RAISE check_violation USING MESSAGE='series source access is not active';
    END IF;
    IF p_provenance IS NULL THEN RETURN true; END IF;
    SELECT write_check INTO handler FROM watch_tower.series_source_policy
    WHERE (domain_id,kind)=(p_domain,p_kind);
    IF handler IS NULL THEN RETURN true; END IF;
    RETURN watch_tower.invoke_source_access_check(
        handler,p_subject,p_domain,p_source,jsonb_build_object('kind',p_kind,'provenance',p_provenance),false
    );
END $$;

CREATE FUNCTION watch_tower.lock_retained_series_parent(p_subject text, p_domain text, p_id text)
RETURNS TABLE(id text,revision bigint) LANGUAGE plpgsql AS $$
BEGIN
    -- Read eligibility after locking the parent so a concurrent erasure or
    -- revision cannot leave the caller using the earlier record snapshot.
    PERFORM FROM watch_tower.record r
     WHERE (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,p_id) FOR SHARE OF r;
    IF NOT FOUND THEN RETURN; END IF;
    RETURN QUERY
        SELECT active.id,active.revision FROM watch_tower.retained_record active
         WHERE (active.subject_id,active.domain_id,active.id)=(p_subject,p_domain,p_id);
END $$;

CREATE FUNCTION watch_tower.write_series_samples(p_subject text, p_domain text, p_kind text, p_source text, p_samples jsonb, p_provenance jsonb, p_parent text) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
DECLARE
    changed bigint;
    profile watch_tower.series_profile;
    binding watch_tower.source_connection;
BEGIN
    PERFORM 1 FROM watch_tower.subject WHERE id=p_subject AND lifecycle_state='active' FOR SHARE;
    IF NOT FOUND THEN
        RAISE check_violation USING MESSAGE='subject is unavailable';
    END IF;
    IF p_parent IS NOT NULL THEN
        PERFORM FROM watch_tower.lock_retained_series_parent(p_subject,p_domain,p_parent);
        IF NOT FOUND THEN
            RAISE check_violation USING MESSAGE='parent record is unavailable';
        END IF;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(
        jsonb_build_array('sample-series',p_subject,p_domain,p_kind,p_source)::text,0));
    SELECT * INTO STRICT profile FROM watch_tower.series_profile
     WHERE (domain_id,kind)=(p_domain,p_kind) FOR SHARE;
    IF profile.requires_record AND p_parent IS NULL THEN
        RAISE check_violation USING MESSAGE='series requires a parent record';
    END IF;
    IF profile.write_adapter IS NULL AND p_provenance IS NOT NULL
        AND p_provenance<>jsonb_build_object('authority','registered_source') THEN
        RAISE check_violation USING MESSAGE='invalid registered series provenance';
    END IF;
    IF profile.write_adapter IS NOT NULL AND
        (p_parent IS NOT NULL OR p_provenance IS NULL OR p_provenance=jsonb_build_object('authority','registered_source')) THEN
        RAISE check_violation USING MESSAGE='series requires its registered source adapter';
    END IF;
    IF EXISTS (
        SELECT FROM jsonb_to_recordset(p_samples) AS s(occurred_at timestamptz)
        WHERE s.occurred_at<watch_tower.series_retention_cutoff(profile.retention) OR s.occurred_at>now()+interval '5 minutes'
    ) THEN
        RAISE check_violation USING MESSAGE='sample timestamps are outside the ingestion window';
    END IF;
    IF NOT watch_tower.series_source_write_allowed(p_subject,p_domain,p_kind,p_source,p_provenance) THEN
        RETURN 0;
    END IF;
    IF profile.write_adapter IS NOT NULL THEN
        binding := watch_tower.series_source_binding(p_subject,p_domain,p_kind,p_provenance);
        IF binding IS NOT NULL THEN
            IF EXISTS (
                SELECT FROM watch_tower.series_sample old
                WHERE (old.subject_id,old.domain_id,old.kind,old.source_id)=(p_subject,p_domain,p_kind,p_source)
                  AND old.connection_type IS NOT NULL
                  AND (old.connection_type,old.connection_key) IS DISTINCT FROM
                      (binding.connection_type,binding.connection_key)
            ) THEN
                RAISE check_violation USING MESSAGE='series source is owned by another connection';
            END IF;
        END IF;
        DELETE FROM watch_tower.series_sample old
         WHERE (old.subject_id,old.domain_id,old.kind,old.source_id)=(p_subject,p_domain,p_kind,p_source)
           AND NOT EXISTS (
               SELECT FROM jsonb_to_recordset(p_samples) AS s(occurred_at timestamptz,sample_key text)
                WHERE (s.occurred_at,s.sample_key)=(old.occurred_at,old.sample_key));
    END IF;
    INSERT INTO watch_tower.series_sample AS target
        (subject_id,domain_id,kind,source_id,occurred_at,sample_key,value,provenance,parent_record_id)
    SELECT p_subject,p_domain,p_kind,p_source,s.occurred_at,s.sample_key,s.value,p_provenance,p_parent
      FROM jsonb_to_recordset(p_samples) AS s(occurred_at timestamptz,sample_key text,value jsonb)
    ON CONFLICT(subject_id,domain_id,kind,source_id,occurred_at,sample_key) DO UPDATE
        SET value=excluded.value,provenance=excluded.provenance
        WHERE profile.write_adapter IS NOT NULL AND target.value IS DISTINCT FROM excluded.value;
    GET DIAGNOSTICS changed=ROW_COUNT;
    RETURN changed;
END $$;

CREATE OR REPLACE FUNCTION watch_tower.write_series_samples(p_subject text, p_domain text, p_kind text, p_source text, p_samples jsonb, p_provenance jsonb) RETURNS bigint
    LANGUAGE sql AS $$
    SELECT watch_tower.write_series_samples(p_subject,p_domain,p_kind,p_source,p_samples,p_provenance,NULL);
$$;

CREATE OR REPLACE VIEW watch_tower.series_read AS
SELECT s.subject_id,s.domain_id,s.kind,s.source_id,s.occurred_at,s.sample_key,s.value,s.provenance,s.parent_record_id
FROM watch_tower.series_sample s JOIN watch_tower.series_profile p USING(domain_id,kind)
WHERE s.occurred_at >= watch_tower.series_retention_cutoff(p.retention)
  AND (s.parent_record_id IS NULL OR EXISTS (
      SELECT FROM watch_tower.retained_record r
      WHERE (r.subject_id,r.domain_id,r.id)=(s.subject_id,s.domain_id,s.parent_record_id)
  ))
  AND watch_tower.series_source_access_allowed(s.subject_id,s.domain_id,s.kind,s.source_id,s.provenance);
