CREATE OR REPLACE VIEW watch_tower.retained_event_receipt_status AS
SELECT k.subject_id,k.domain_id,k.source_id,k.kind,k.event_key,k.schema_version,k.occurred_at,
       k.trace_id,k.reserved_at,k.queued_at,k.storage_failed_at,e.received_at AS stored_at,
       q.state AS quality_state,q.expires_at AS quality_expires_at,t.enabled AS contract_enabled,
       coalesce(k.queued_at,k.reserved_at)<now()-interval '5 minutes' AS overdue,
       CASE
           WHEN k.persisted AND e.event_key IS NOT NULL THEN 'stored'
           WHEN k.persisted THEN 'confirmed_row_missing'
           WHEN e.event_key IS NOT NULL THEN 'durable_row_unconfirmed'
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

CREATE FUNCTION watch_tower.source_event_storage_ready(
    p_subject text,p_domain text,p_source text,p_kind text,
    p_start timestamptz,p_end timestamptz,p_keys text[],p_full_window boolean
) RETURNS boolean LANGUAGE sql STABLE AS $$
    WITH receipts AS NOT MATERIALIZED (
        SELECT r.event_key,r.status
        FROM watch_tower.retained_event_receipt_status r
        WHERE (r.subject_id,r.domain_id,r.source_id,r.kind)=(p_subject,p_domain,p_source,p_kind)
          AND r.authenticated_source AND r.occurred_at>=p_start AND r.occurred_at<p_end
    )
    SELECT EXISTS (SELECT FROM watch_tower.ingest_type t
                    WHERE (t.domain_id,t.kind)=(p_domain,p_kind) AND t.enabled)
      AND NOT EXISTS (SELECT FROM watch_tower.ingest_type t
                      WHERE (t.domain_id,t.kind)=(p_domain,p_kind)
                        AND NOT watch_tower.retention_allows(p_start,t.retention))
      AND NOT EXISTS (
          SELECT FROM unnest(p_keys) AS expected(key)
          WHERE NOT EXISTS (
              SELECT FROM receipts r WHERE r.event_key=expected.key AND r.status='stored'))
      AND (NOT p_full_window OR NOT EXISTS (SELECT FROM receipts WHERE status<>'stored'));
$$;

CREATE OR REPLACE FUNCTION watch_tower.event_coverage_complete(
    p_subject text, p_domain text, p_source text, p_kind text,
    p_start date, p_end date, p_timezone text
) RETURNS boolean LANGUAGE sql STABLE AS $$
WITH request AS (
            SELECT p_start::date::timestamp AT TIME ZONE p_timezone AS begins,
                   p_end::date::timestamp AT TIME ZONE p_timezone AS ends
         ) SELECT EXISTS (
            SELECT FROM watch_tower.ingest_source s
            WHERE (s.subject_id,s.domain_id,s.source_id)=(p_subject,p_domain,p_source)
              AND p_kind=ANY(s.allowed_kinds) AND watch_tower.ingest_source_active(s))
         AND watch_tower.source_event_storage_ready(
             p_subject,p_domain,p_source,p_kind,r.begins,r.ends,ARRAY[]::text[],true)
         AND coalesce((
            SELECT range_agg(tstzrange(w.window_start,w.window_end,'[)')) @> tstzrange(r.begins,r.ends,'[)')
            FROM watch_tower.source_sync_window w
            WHERE (w.subject_id,w.domain_id,w.source_id,w.kind)=(p_subject,p_domain,p_source,p_kind)
              AND w.window_end>r.begins AND w.window_start<r.ends
         ),false) FROM request r
$$;
