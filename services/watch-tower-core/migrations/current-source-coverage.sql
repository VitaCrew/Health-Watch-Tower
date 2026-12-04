CREATE VIEW watch_tower.current_source_event_coverage AS
SELECT w.*
FROM watch_tower.source_sync_window w
JOIN watch_tower.ingest_source s
  ON (s.subject_id,s.domain_id,s.source_id)=(w.subject_id,w.domain_id,w.source_id)
WHERE w.kind=ANY(s.allowed_kinds) AND watch_tower.ingest_source_active(s)
  AND watch_tower.source_event_storage_ready(
      w.subject_id,w.domain_id,w.source_id,w.kind,w.window_start,w.window_end,ARRAY[]::text[],true);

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
            FROM watch_tower.current_source_event_coverage w
            WHERE (w.subject_id,w.domain_id,w.source_id,w.kind)=(p_subject,p_domain,p_source,p_kind)
              AND w.window_end>r.begins AND w.window_start<r.ends
         ),false) FROM request r
$$;
