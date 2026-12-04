CREATE VIEW watch_tower.data_source_status AS
SELECT coalesce(c.subject_id,s.subject_id) AS subject_id,
       coalesce(c.domain_id,s.domain_id) AS domain_id,
       coalesce(c.source_id,s.source_id) AS source_id,
       c.mode,
       CASE WHEN c.revoked_at IS NOT NULL THEN 'revoked'
            WHEN c.code_hash IS NOT NULL OR (c.source_id IS NOT NULL AND c.claimed_at IS NULL)
                THEN CASE WHEN c.expires_at<=now() THEN 'expired' ELSE 'pending' END
            WHEN s.source_id IS NOT NULL AND watch_tower.ingest_source_active(s)
                AND (c.source_id IS NULL OR c.write_grant_id=s.write_grant_id) THEN 'active'
            ELSE 'inactive' END AS status,
       CASE WHEN c.code_hash IS NOT NULL OR s.source_id IS NULL
            THEN ARRAY(SELECT jsonb_array_elements_text(c.scope->'allowed_kinds')) ELSE s.allowed_kinds END AS events,
       CASE WHEN c.code_hash IS NOT NULL OR s.source_id IS NULL
            THEN ARRAY(SELECT jsonb_array_elements_text(c.scope->'allowed_series_kinds')) ELSE s.allowed_series_kinds END AS series,
       CASE WHEN c.code_hash IS NOT NULL OR s.source_id IS NULL
            THEN ARRAY(SELECT jsonb_array_elements_text(c.scope->'allowed_record_types')) ELSE s.allowed_record_types END AS records
FROM watch_tower.data_connection c FULL JOIN watch_tower.ingest_source s USING(subject_id,domain_id,source_id);

CREATE TABLE watch_tower.ingest_source_failure (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    source_id text NOT NULL,
    storage text NOT NULL CHECK (storage IN ('event','record','series')),
    type_id text NOT NULL,
    failed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    http_status integer NOT NULL,
    reason_code text NOT NULL,
    impact text NOT NULL CHECK (impact IN ('request','direct','batch_aborted')),
    PRIMARY KEY (subject_id,domain_id,source_id,storage,type_id),
    FOREIGN KEY (subject_id,domain_id,source_id)
        REFERENCES watch_tower.ingest_source(subject_id,domain_id,source_id) ON DELETE CASCADE
);

ALTER TABLE watch_tower.series_sample ADD COLUMN recorded_at timestamptz;
ALTER TABLE watch_tower.series_sample ALTER COLUMN recorded_at SET DEFAULT clock_timestamp();

CREATE FUNCTION watch_tower.touch_series_sample_storage_time() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.recorded_at := clock_timestamp();
    RETURN NEW;
END;
$$;

CREATE TRIGGER touch_series_sample_storage_time
BEFORE UPDATE OF value ON watch_tower.series_sample
FOR EACH ROW WHEN (OLD.value IS DISTINCT FROM NEW.value)
EXECUTE FUNCTION watch_tower.touch_series_sample_storage_time();

CREATE OR REPLACE VIEW watch_tower.series_read AS
SELECT s.subject_id,s.domain_id,s.kind,s.source_id,s.occurred_at,s.sample_key,s.value,s.provenance,s.parent_record_id,s.recorded_at
FROM watch_tower.series_sample s JOIN watch_tower.series_profile p USING(domain_id,kind)
WHERE s.occurred_at >= watch_tower.retention_cutoff(p.retention)
  AND (s.parent_record_id IS NULL OR EXISTS (
      SELECT FROM watch_tower.retained_record r
      WHERE (r.subject_id,r.domain_id,r.id)=(s.subject_id,s.domain_id,s.parent_record_id)
  ))
  AND watch_tower.series_source_access_allowed(s.subject_id,s.domain_id,s.kind,s.source_id,s.provenance);
