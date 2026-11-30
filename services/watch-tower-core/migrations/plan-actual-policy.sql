-- The same response window applies to a record, event, or linked item.
CREATE OR REPLACE FUNCTION watch_tower.plan_actual_time_matches(p_payload jsonb,p_occurred timestamptz)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT coalesce(watch_tower.plan_response_window(p_payload) @> p_occurred,true);
$$;

-- Claims use this predicate under the occupancy row lock. Preflight uses
-- the same predicate without claiming a slot.
CREATE OR REPLACE FUNCTION watch_tower.plan_actual_kind_matches(
    p_kind text,p_records int,p_events int,p_details int
) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT (p_kind='detail' AND p_details>0)
        OR ((p_records=0 OR p_kind='record')
        AND (p_events=0 OR p_kind='event')
        AND (p_details=0 OR p_kind='detail'));
$$;

-- Expiration frees a slot without waiting for retention deletion. A temporary
-- source access restriction does not release ownership of the plan.
CREATE FUNCTION watch_tower.expired_plan_actuals(p_subject text,p_domain text,p_plan text)
RETURNS TABLE(kind text,id text) LANGUAGE sql STABLE AS $$
    SELECT 'record',r.id
      FROM watch_tower.record r JOIN watch_tower.timetable_record_type t
        ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
     WHERE (r.subject_id,r.domain_id,r.timetable_plan_id)=(p_subject,p_domain,p_plan)
       AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL AND NOT r.plan_actual_released
       AND NOT watch_tower.record_retention_allows(r.occurred_at,t.retention)
    UNION ALL
    SELECT 'event',link.event_key
      FROM watch_tower.timetable_plan_event_actual link
      JOIN watch_tower.ingest_event_key e USING(subject_id,domain_id,kind,source_id,event_key)
      JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
     WHERE (link.subject_id,link.domain_id,link.plan_id)=(p_subject,p_domain,p_plan)
       AND NOT watch_tower.record_retention_allows(e.occurred_at,t.retention)
    UNION ALL
    SELECT 'detail',link.item_id
      FROM watch_tower.timetable_plan_item_actual link
      JOIN watch_tower.timetable_record_item i ON (i.subject_id,i.domain_id,i.id)=(link.subject_id,link.domain_id,link.item_id)
      JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=(i.subject_id,i.domain_id,i.record_id)
      JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
     WHERE (link.subject_id,link.domain_id,link.plan_id)=(p_subject,p_domain,p_plan)
       AND NOT watch_tower.record_retention_allows(r.occurred_at,t.retention);
$$;

CREATE FUNCTION watch_tower.release_expired_plan_actuals(p_subject text,p_domain text,p_plan text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    expired record;
BEGIN
    PERFORM FROM watch_tower.timetable_plan p
     WHERE (p.subject_id,p.domain_id,p.id)=(p_subject,p_domain,p_plan) FOR UPDATE;
    FOR expired IN SELECT * FROM watch_tower.expired_plan_actuals(p_subject,p_domain,p_plan) LOOP
        CASE expired.kind
            WHEN 'record' THEN
                UPDATE watch_tower.record r SET plan_actual_released=true
                  FROM watch_tower.timetable_record_type t
                 WHERE (r.subject_id,r.domain_id,r.id,r.timetable_plan_id)=(p_subject,p_domain,expired.id,p_plan)
                   AND (t.domain_id,t.id)=(r.domain_id,r.record_type)
                   AND NOT watch_tower.record_retention_allows(r.occurred_at,t.retention);
            WHEN 'event' THEN
                DELETE FROM watch_tower.timetable_plan_event_actual
                 WHERE (subject_id,domain_id,plan_id,event_key)=(p_subject,p_domain,p_plan,expired.id);
            WHEN 'detail' THEN
                DELETE FROM watch_tower.timetable_plan_item_actual
                 WHERE (subject_id,domain_id,plan_id,item_id)=(p_subject,p_domain,p_plan,expired.id);
        END CASE;
    END LOOP;
END $$;

CREATE OR REPLACE FUNCTION watch_tower.plan_actual_available(
    p_subject text,p_domain text,p_plan text,p_kind text,p_allow_same_kind boolean
) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT coalesce((
        SELECT watch_tower.plan_actual_kind_matches(p_kind,n.records,n.events,n.details)
          AND (p_allow_same_kind OR CASE p_kind WHEN 'record' THEN n.records
                WHEN 'event' THEN n.events ELSE n.details END=0)
        FROM watch_tower.timetable_plan_actual_occupancy o
        CROSS JOIN LATERAL (
            SELECT o.record_count-count(*) FILTER (WHERE kind='record')::int AS records,
                   o.event_count-count(*) FILTER (WHERE kind='event')::int AS events,
                   o.detail_count-count(*) FILTER (WHERE kind='detail')::int AS details
              FROM watch_tower.expired_plan_actuals(p_subject,p_domain,p_plan)
        ) n
        WHERE (o.subject_id,o.domain_id,o.plan_id)=(p_subject,p_domain,p_plan)
    ),true);
$$;

CREATE OR REPLACE FUNCTION watch_tower.check_plan_actual_time(p_subject text, p_domain text, p_plan text, p_type text, p_occurred timestamp with time zone) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
DECLARE
    linked_plan record;
BEGIN
    SELECT revision,payload INTO linked_plan FROM watch_tower.timetable_plan
    WHERE (subject_id,domain_id,id,record_type)=(p_subject,p_domain,p_plan,p_type)
      AND deleted_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN RAISE check_violation USING MESSAGE='matching active Timetable plan is required'; END IF;
    IF NOT watch_tower.plan_actual_time_matches(linked_plan.payload,p_occurred) THEN
        RAISE check_violation USING MESSAGE='record is outside the plan response window';
    END IF;
    RETURN linked_plan.revision;
END $$;

CREATE OR REPLACE FUNCTION watch_tower.claim_plan_actual(p_subject text, p_domain text, p_plan text, p_kind text) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO watch_tower.timetable_plan_actual_occupancy AS occupied
        (subject_id,domain_id,plan_id,record_count,event_count,detail_count)
    VALUES (p_subject,p_domain,p_plan,(p_kind='record')::integer,
            (p_kind='event')::integer,(p_kind='detail')::integer)
    ON CONFLICT (subject_id,domain_id,plan_id) DO UPDATE SET
        record_count=occupied.record_count+excluded.record_count,
        event_count=occupied.event_count+excluded.event_count,
        detail_count=occupied.detail_count+excluded.detail_count
    WHERE watch_tower.plan_actual_kind_matches(
        p_kind,occupied.record_count,occupied.event_count,occupied.detail_count);
    IF NOT FOUND THEN
        RAISE check_violation USING MESSAGE='plan already has a different kind of actual';
    END IF;
END $$;


CREATE OR REPLACE FUNCTION watch_tower.plan_item_matches(p watch_tower.timetable_plan, r watch_tower.record, i watch_tower.timetable_record_item, policy jsonb, target_position integer) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT policy IS NOT NULL
      AND p.deleted_at IS NULL AND i.deleted_at IS NULL
      AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL AND r.record_type=p.record_type
      AND (i.subject_id,i.domain_id,i.record_id)=(r.subject_id,r.domain_id,r.id)
      AND (p.subject_id,p.domain_id)=(r.subject_id,r.domain_id)
      AND target_position BETWEEN 1 AND 30 AND jsonb_typeof(target.definition)='object'
      AND i.item_type=coalesce(policy->>'item_type','detail')
      AND NOT EXISTS (
          SELECT FROM jsonb_array_elements_text(policy->'match_fields') field(name)
          WHERE (i.payload->field.name=target.definition->field.name) IS DISTINCT FROM true
      )
      AND CASE WHEN policy->>'positive_quantity_field' IS NULL THEN true
               WHEN jsonb_typeof(i.payload->(policy->>'positive_quantity_field'))='number'
               THEN (i.payload->>(policy->>'positive_quantity_field'))::numeric>0 ELSE false END
      AND watch_tower.plan_actual_time_matches(p.payload,r.occurred_at)
    FROM (SELECT p.payload->'targets'->(target_position-1) AS definition) target;
$$;

CREATE OR REPLACE FUNCTION watch_tower.validate_event_plan_actual(
    p_subject text,p_domain text,p_kind text,p_source text,p_key text,p_plan text,p_occurred timestamptz
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    record_kind text;
    same_event boolean;
BEGIN
    IF p_plan IS NULL OR p_plan !~ '[^[:space:]]' OR octet_length(p_plan)>160 THEN
        RAISE check_violation USING MESSAGE='invalid plan_id';
    END IF;
    SELECT p.record_type INTO record_kind
    FROM watch_tower.timetable_plan p
    WHERE (p.subject_id,p.domain_id,p.id)=(p_subject,p_domain,p_plan)
      AND p.deleted_at IS NULL
      AND (p.record_type=p_kind OR EXISTS (
          SELECT FROM watch_tower.timetable_goal_rule rule
          WHERE (rule.domain_id,rule.record_type,rule.ingest_kind)=(p_domain,p.record_type,p_kind)))
    FOR UPDATE OF p;
    IF NOT FOUND THEN
        RAISE check_violation USING MESSAGE='event plan does not match this subject, domain, or event kind';
    END IF;

    SELECT EXISTS (
        SELECT FROM watch_tower.timetable_plan_event_actual e
        WHERE (e.subject_id,e.domain_id,e.plan_id,e.kind,e.source_id,e.event_key)=
              (p_subject,p_domain,p_plan,p_kind,p_source,p_key)
    ) INTO same_event;
    IF NOT watch_tower.plan_actual_available(p_subject,p_domain,p_plan,'event',same_event) THEN
        RAISE check_violation USING MESSAGE='plan already has an actual record';
    END IF;
    IF NOT same_event OR NOT EXISTS (
        SELECT FROM watch_tower.timetable_plan_event_actual e
        WHERE (e.subject_id,e.domain_id,e.plan_id,e.occurred_at)=(p_subject,p_domain,p_plan,p_occurred)
    ) THEN
        PERFORM watch_tower.check_plan_actual_time(p_subject,p_domain,p_plan,record_kind,p_occurred);
    END IF;
    RETURN record_kind;
END $$;
