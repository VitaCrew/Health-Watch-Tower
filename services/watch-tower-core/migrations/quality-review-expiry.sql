ALTER TABLE watch_tower.ingest_event_key ADD COLUMN quality_review_expired_at timestamptz;

CREATE OR REPLACE VIEW watch_tower.retained_event_receipt_status AS
SELECT k.subject_id,k.domain_id,k.source_id,k.kind,k.event_key,k.schema_version,k.occurred_at,
       k.trace_id,k.reserved_at,k.queued_at,k.storage_failed_at,e.received_at AS stored_at,
       CASE WHEN (q.state IS NULL AND k.quality_review_expired_at IS NOT NULL)
               OR (q.state IN ('held','rejected','approved') AND q.expires_at<=now() AND NOT k.persisted)
            THEN 'expired' ELSE q.state END AS quality_state,q.expires_at AS quality_expires_at,t.enabled AS contract_enabled,
       coalesce(k.queued_at,k.reserved_at)<now()-interval '5 minutes' AS overdue,
       CASE
           WHEN k.persisted AND e.event_key IS NOT NULL THEN 'stored'
           WHEN k.persisted THEN 'confirmed_row_missing'
           WHEN e.event_key IS NOT NULL THEN 'durable_row_unconfirmed'
           WHEN (q.state IS NULL AND k.quality_review_expired_at IS NOT NULL)
               OR (q.state IN ('held','rejected','approved') AND q.expires_at<=now()) THEN 'quality_expired'
           WHEN q.state IN ('held','rejected') THEN 'quality_'||q.state
           WHEN k.storage_failed_at IS NOT NULL THEN 'storage_failed'
           WHEN k.queued_at IS NOT NULL THEN 'awaiting_storage'
           ELSE 'publication_unconfirmed'
       END AS status,k.authenticated_source
FROM watch_tower.ingest_event_key k
JOIN watch_tower.ingest_type t USING (domain_id,kind,schema_version)
LEFT JOIN watch_tower.ingest_event e
  ON (e.subject_id,e.domain_id,e.source_id,e.kind,e.event_key,e.occurred_at,e.schema_version)=
     (k.subject_id,k.domain_id,k.source_id,k.kind,k.event_key,k.occurred_at,k.schema_version)
LEFT JOIN watch_tower.event_quality_decision q
  ON (q.subject_id,q.domain_id,q.source_id,q.kind,q.event_key)=
     (k.subject_id,k.domain_id,k.source_id,k.kind,k.event_key)
WHERE watch_tower.retention_allows(k.occurred_at,t.retention);
