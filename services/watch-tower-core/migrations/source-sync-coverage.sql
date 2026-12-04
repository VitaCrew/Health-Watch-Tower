ALTER TABLE watch_tower.recurring_action ADD COLUMN IF NOT EXISTS coverage_source_id text;
ALTER TABLE watch_tower.goal_period_evaluation ADD COLUMN IF NOT EXISTS data_complete boolean NOT NULL DEFAULT true;
ALTER TABLE watch_tower.ingest_event_key ADD COLUMN IF NOT EXISTS authenticated_source boolean NOT NULL DEFAULT false;

CREATE TABLE IF NOT EXISTS watch_tower.source_sync_window (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    source_id text NOT NULL,
    kind text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    PRIMARY KEY (subject_id,domain_id,source_id,kind,window_start,window_end),
    FOREIGN KEY (subject_id,domain_id,source_id)
        REFERENCES watch_tower.ingest_source(subject_id,domain_id,source_id) ON DELETE CASCADE,
    CHECK (window_end > window_start)
);

CREATE FUNCTION watch_tower.event_coverage_complete(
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
         AND EXISTS (
            SELECT FROM watch_tower.ingest_type t
            WHERE (t.domain_id,t.kind)=(p_domain,p_kind) AND t.enabled)
         AND NOT EXISTS (
            SELECT FROM watch_tower.ingest_type t
            WHERE (t.domain_id,t.kind)=(p_domain,p_kind)
              AND (SELECT begins FROM request)<watch_tower.retention_cutoff(t.retention))
         AND NOT EXISTS (
            SELECT FROM watch_tower.ingest_event_key k CROSS JOIN request r
            WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=(p_subject,p_domain,p_source,p_kind)
              AND k.occurred_at>=r.begins AND k.occurred_at<r.ends AND k.authenticated_source AND NOT k.persisted)
         AND coalesce((
            SELECT range_agg(tstzrange(w.window_start,w.window_end,'[)')) @> tstzrange(r.begins,r.ends,'[)')
            FROM watch_tower.source_sync_window w
            WHERE (w.subject_id,w.domain_id,w.source_id,w.kind)=(p_subject,p_domain,p_source,p_kind)
              AND w.window_end>r.begins AND w.window_start<r.ends
         ),false) FROM request r
$$;

CREATE OR REPLACE FUNCTION watch_tower.goal_followup_consent_active(
    p_subject text, p_domain text, p_id text, p_revision bigint
) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM watch_tower.goal_period_evaluation e
        JOIN watch_tower.recurring_action h
          ON (h.subject_id,h.domain_id,h.id)=(e.subject_id,e.domain_id,e.habit_id)
        JOIN watch_tower.timetable_goal_rule rule
          ON (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
        JOIN LATERAL watch_tower.domain_grant(e.subject_id,e.consent_client_id,e.domain_id,'records.write') w
          ON w.active AND CASE WHEN e.consent_write_grant IS NULL THEN w.version=e.consent_version
                               ELSE w.grant_id=e.consent_write_grant END
        JOIN LATERAL watch_tower.domain_grant(e.subject_id,e.consent_client_id,e.domain_id,'records.read') r
          ON r.active AND (e.consent_read_grant IS NULL OR r.grant_id=e.consent_read_grant)
        CROSS JOIN LATERAL watch_tower.goal_period_bounds(e.period_start,h.starts_on,h.cadence,h.timezone) period
        WHERE (e.subject_id,e.domain_id,e.id,e.revision)=(p_subject,p_domain,p_id,p_revision)
          AND e.missed AND e.data_complete AND h.deleted_at IS NULL
          AND (h.coverage_source_id IS NULL OR watch_tower.event_coverage_complete(
             e.subject_id,e.domain_id,h.coverage_source_id,rule.ingest_kind,
             period.start_date,period.end_date,h.timezone))
    );
$$;
