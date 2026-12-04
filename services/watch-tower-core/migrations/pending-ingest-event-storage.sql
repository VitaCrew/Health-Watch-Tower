CREATE VIEW watch_tower.pending_ingest_event_storage AS
SELECT k.subject_id,k.domain_id,k.source_id,k.kind,k.occurred_at
FROM watch_tower.ingest_event_key k
JOIN watch_tower.ingest_type t USING (domain_id,kind,schema_version)
WHERE NOT k.persisted AND k.queued_at IS NOT NULL AND k.storage_failed_at IS NULL
  AND t.enabled AND watch_tower.retention_allows(k.occurred_at,t.retention)
  AND NOT EXISTS (
      SELECT FROM watch_tower.event_quality_decision q
      WHERE (q.subject_id,q.domain_id,q.kind,q.source_id,q.event_key)=
            (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key)
        AND q.state IN ('held','rejected')
  );
