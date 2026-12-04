CREATE VIEW watch_tower.active_data_subject AS
SELECT id FROM watch_tower.subject WHERE lifecycle_state='active';

CREATE OR REPLACE VIEW watch_tower.readable_record AS
SELECT r.*
FROM watch_tower.record r
JOIN watch_tower.active_data_subject u ON u.id=r.subject_id
WHERE r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
  AND watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,r.payload);

CREATE OR REPLACE VIEW watch_tower.retained_record AS
SELECT r.*
FROM watch_tower.readable_record r
JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
WHERE watch_tower.retention_allows(r.occurred_at,t.retention);

CREATE OR REPLACE VIEW watch_tower.retained_ingest_event AS
SELECT e.*
FROM watch_tower.ingest_event e
JOIN watch_tower.active_data_subject u ON u.id=e.subject_id
JOIN watch_tower.ingest_type t ON (t.domain_id,t.kind,t.schema_version)=(e.domain_id,e.kind,e.schema_version)
WHERE watch_tower.retention_allows(e.occurred_at,t.retention);

CREATE OR REPLACE VIEW watch_tower.series_read AS
SELECT s.subject_id,s.domain_id,s.kind,s.source_id,s.occurred_at,s.sample_key,s.value,s.provenance,s.parent_record_id,s.recorded_at
FROM watch_tower.series_sample s
JOIN watch_tower.active_data_subject u ON u.id=s.subject_id
JOIN watch_tower.series_profile p ON (p.domain_id,p.kind)=(s.domain_id,s.kind)
WHERE watch_tower.retention_allows(s.occurred_at,p.retention)
  AND (s.parent_record_id IS NULL OR EXISTS (
      SELECT FROM watch_tower.retained_record r
      WHERE (r.subject_id,r.domain_id,r.id)=(s.subject_id,s.domain_id,s.parent_record_id)
  ))
  AND watch_tower.series_source_access_allowed(s.subject_id,s.domain_id,s.kind,s.source_id,s.provenance);
