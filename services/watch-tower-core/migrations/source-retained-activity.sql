CREATE FUNCTION watch_tower.source_retained_activity(
    p_subject text, p_domain text, p_source text, p_storage text, p_type text
) RETURNS TABLE(observed_at timestamptz, stored_at timestamptz)
LANGUAGE sql STABLE STRICT AS $$
    SELECT max(activity.observed_at), max(activity.stored_at)
    FROM (
        SELECT max(e.occurred_at) AS observed_at, max(e.received_at) AS stored_at
        FROM watch_tower.retained_ingest_event e
        WHERE p_storage='event'
          AND (e.subject_id,e.domain_id,e.source_id,e.kind)=(p_subject,p_domain,p_source,p_type)
        UNION ALL
        SELECT max(s.occurred_at), max(s.recorded_at)
        FROM watch_tower.series_read s
        WHERE p_storage='series'
          AND (s.subject_id,s.domain_id,s.source_id,s.kind)=(p_subject,p_domain,p_source,p_type)
        UNION ALL
        SELECT max(r.occurred_at), max(r.updated_at)
        FROM watch_tower.record_source_erasure_identity i
        JOIN watch_tower.retained_record r
          ON (r.subject_id,r.domain_id,r.id)=(i.subject_id,i.domain_id,i.record_id)
        WHERE p_storage='record'
          AND (i.subject_id,i.domain_id,i.registered_source_id,r.record_type)=(p_subject,p_domain,p_source,p_type)
    ) activity;
$$;
