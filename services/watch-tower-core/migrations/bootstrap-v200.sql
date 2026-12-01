-- Empty-database baseline for Watch Tower 200.
-- Schema sections are ordered as PostgreSQL pre-data, seeds, and post-data.
-- Load in one transaction. Forward migrations still apply after this version.

SET LOCAL check_function_bodies = false;
SET LOCAL standard_conforming_strings = on;
SET LOCAL search_path = '';

--
--




--
-- Name: watch_tower; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA watch_tower;


--
-- Name: record; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record (
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    subject_id text NOT NULL,
    record_type text NOT NULL,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL,
    scheduled_at timestamp with time zone,
    started_at timestamp with time zone,
    ended_at timestamp with time zone,
    timezone text,
    source text DEFAULT 'manual'::text NOT NULL,
    source_record_id text,
    workflow_run_id text,
    idempotency_key text DEFAULT ('record:'::text || (gen_random_uuid())::text) NOT NULL,
    request_sha256 text,
    revision bigint DEFAULT 1 NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    deleted_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    erasure_requested_at timestamp with time zone,
    domain_id text NOT NULL,
    plan_revision bigint,
    timetable_plan_id text,
    plan_actual_released boolean NOT NULL DEFAULT false,
    CONSTRAINT record_payload_check CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT record_deleted_payload_check CHECK (deleted_at IS NULL OR payload = '{}'::jsonb),
    CONSTRAINT record_plan_revision_check CHECK (plan_revision IS NULL OR (timetable_plan_id IS NOT NULL AND plan_revision > 0)),
    CONSTRAINT record_revision_check CHECK (revision > 0)
);


--
-- Name: advance_record_items(text, text, text, text, boolean); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.advance_record_items(p_subject text, p_domain text, p_record text, p_type text, p_delete boolean) RETURNS void
    LANGUAGE sql
    AS $$
    UPDATE watch_tower.timetable_record_item
       SET revision=revision+1,deleted_at=CASE WHEN p_delete THEN now() ELSE NULL END
     WHERE (subject_id,domain_id,record_id,item_type)=(p_subject,p_domain,p_record,p_type)
       AND deleted_at IS NULL;
$$;


--
-- Name: append_record_revision(watch_tower.record, text, text, timestamp with time zone); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.append_record_revision(p_record watch_tower.record, p_actor text, p_operation text, p_changed_at timestamp with time zone DEFAULT now()) RETURNS void
    LANGUAGE sql
    AS $$
    INSERT INTO watch_tower.record_revision
        (subject_id,domain_id,record_id,revision,actor_id,operation,snapshot,changed_at)
    VALUES (p_record.subject_id,p_record.domain_id,p_record.id,p_record.revision,
            p_actor,p_operation,to_jsonb(p_record),p_changed_at);
$$;


--
-- Name: apply_record_change(text, text, text, bigint, timestamp with time zone, timestamp with time zone, timestamp with time zone, jsonb, boolean, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.apply_record_change(p_subject text, p_domain text, p_id text, p_revision bigint, p_occurred timestamp with time zone, p_started timestamp with time zone, p_ended timestamp with time zone, p_payload jsonb, p_deleted boolean, p_actor text) RETURNS TABLE(id text, revision bigint, occurred_at timestamp with time zone, payload jsonb, deleted_at timestamp with time zone, recorded_at timestamp with time zone)
    LANGUAGE plpgsql
    AS $$
DECLARE saved watch_tower.record;
BEGIN
    UPDATE watch_tower.record r
       SET occurred_at=coalesce(p_occurred,r.occurred_at),
           started_at=coalesce(p_started,r.started_at),
           ended_at=coalesce(p_ended,r.ended_at),
           payload=CASE WHEN p_deleted THEN '{}'::jsonb
                        ELSE coalesce(p_payload,r.payload) END,
           deleted_at=CASE WHEN p_deleted THEN now() END,
           revision=r.revision+1,
           updated_at=now()
     WHERE (r.subject_id,r.domain_id,r.id,r.revision)=(p_subject,p_domain,p_id,p_revision)
       AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
    RETURNING r.* INTO saved;
    IF NOT FOUND THEN RETURN; END IF;

    PERFORM watch_tower.append_record_revision(saved,p_actor,
        CASE WHEN p_deleted THEN 'deleted' ELSE 'corrected' END);
    RETURN QUERY SELECT saved.id,saved.revision,saved.occurred_at,saved.payload,
                        saved.deleted_at,saved.recorded_at;
END $$;


--
-- Name: attach_record_source_erasure_identity(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.attach_record_source_erasure_identity() RETURNS trigger
    LANGUAGE plpgsql
    AS $_$
DECLARE
    resolver regprocedure;
    identity_key text;
BEGIN
    FOR resolver IN
        SELECT p.erasure_identity FROM watch_tower.record_source_access_policy p
        WHERE p.domain_filter IN ('',NEW.domain_id) AND starts_with(NEW.id,p.record_id_prefix)
          AND p.erasure_identity IS NOT NULL
        ORDER BY p.domain_filter,p.record_id_prefix
    LOOP
        EXECUTE format('SELECT %s($1)',watch_tower.record_source_hook_name(resolver,'text'::regtype))
            INTO identity_key USING NEW;
        IF identity_key IS NOT NULL THEN
            PERFORM watch_tower.register_record_source_identity(NEW.subject_id,NEW.domain_id,NEW.id,identity_key);
        END IF;
    END LOOP;
    RETURN NULL;
END $_$;


--
-- Name: bind_series_source_connection(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.bind_series_source_connection() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE binding watch_tower.source_connection;
BEGIN
    IF NOT watch_tower.series_source_write_allowed(
        NEW.subject_id,NEW.domain_id,NEW.kind,NEW.source_id,NEW.provenance
    ) THEN RETURN NULL; END IF;

    binding := watch_tower.series_source_binding(NEW.subject_id,NEW.domain_id,NEW.kind,NEW.provenance);
    NEW.connection_type := binding.connection_type;
    NEW.connection_key := binding.connection_key;
    RETURN NEW;
END $$;


CREATE FUNCTION watch_tower.followup_cancellation_pending(
    p_requested timestamptz, p_acknowledged timestamptz, p_outcome text
) RETURNS boolean
    LANGUAGE sql IMMUTABLE
    AS $$
    SELECT p_requested IS NOT NULL AND
           (p_acknowledged IS NULL OR coalesce(p_outcome='compensation_required',false));
$$;

-- All data types use the same database clock and inclusive retention cutoff.
CREATE FUNCTION watch_tower.retention_cutoff(p_retention interval, p_reference timestamptz DEFAULT now())
RETURNS timestamptz LANGUAGE sql STABLE STRICT AS $$ SELECT p_reference-p_retention $$;

CREATE FUNCTION watch_tower.retention_allows(p_occurred timestamptz, p_retention interval, p_reference timestamptz DEFAULT now())
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT p_occurred>=watch_tower.retention_cutoff(p_retention,p_reference);
$$;

CREATE FUNCTION watch_tower.ingestion_time_allows(
    p_first timestamptz, p_last timestamptz, p_retention interval, p_reference timestamptz DEFAULT now()
) RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT watch_tower.retention_allows(p_first,p_retention,p_reference)
           AND p_last<=p_reference+interval '5 minutes';
$$;

CREATE FUNCTION watch_tower.record_revision_retained(
    p_current_at timestamptz,p_revision_at timestamptz,p_retention interval
) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT watch_tower.retention_allows(least(p_current_at,p_revision_at),p_retention);
$$;

CREATE FUNCTION watch_tower.goal_period_bounds(
    p_day date,p_starts_on date,p_cadence text,p_timezone text
) RETURNS TABLE(anchor date,start_date date,end_date date,closed boolean)
LANGUAGE sql STABLE STRICT AS $$
    SELECT first_day.anchor,greatest(first_day.anchor,p_starts_on),last_day.end_date,
           (last_day.end_date::timestamp AT TIME ZONE p_timezone)<=now()
    FROM (SELECT CASE WHEN p_cadence='weekly'
        THEN p_day-(extract(isodow FROM p_day)::integer-1) ELSE p_day END AS anchor) first_day
    CROSS JOIN LATERAL (SELECT first_day.anchor+CASE WHEN p_cadence='weekly' THEN 7 ELSE 1 END AS end_date) last_day
    WHERE last_day.end_date>p_starts_on;
$$;

CREATE FUNCTION watch_tower.record_overlap_candidate(
    a watch_tower.record,b watch_tower.record,p_deduplicate boolean,p_retention interval,p_enforce_retention boolean
) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT a.id<>b.id AND (a.subject_id,a.domain_id,a.record_type)=(b.subject_id,b.domain_id,b.record_type)
       AND p_deduplicate AND a.source_record_id IS NOT NULL AND b.source_record_id IS NOT NULL
       AND (NOT p_enforce_retention OR watch_tower.retention_allows(
           least(a.occurred_at,b.occurred_at),p_retention))
       AND (a.started_at,a.ended_at) IS DISTINCT FROM (b.started_at,b.ended_at)
       AND a.started_at<b.ended_at AND b.started_at<a.ended_at;
$$;

-- Apply the cancellation transition atomically against the current delivery state.
CREATE FUNCTION watch_tower.cancel_followup(
    p_id bigint, p_reason text, p_superseded_by bigint, p_include_finished boolean
) RETURNS boolean
    LANGUAGE sql
    AS $$
    WITH cancelled AS (
        UPDATE watch_tower.followup_request
           SET superseded_by_revision=p_superseded_by,
               cancellation_requested_at=coalesce(cancellation_requested_at,now()),
               cancellation_reason=p_reason,
               cancellation_acknowledged_at=CASE WHEN dispatch_state='pending'
                   THEN coalesce(cancellation_acknowledged_at,now()) ELSE cancellation_acknowledged_at END,
               cancellation_outcome=CASE WHEN dispatch_state='pending'
                   THEN coalesce(cancellation_outcome,'cancelled') ELSE cancellation_outcome END,
               dispatch_state='cancelled',lease_owner=NULL,lease_until=NULL
         WHERE id=p_id
           AND (dispatch_state IN ('pending','dispatching','dispatched')
                OR (p_include_finished AND dispatch_state='finished'))
        RETURNING id
    ) SELECT EXISTS(SELECT FROM cancelled);
$$;


--
-- Name: cancel_goal_followup(text, text, text, bigint, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.cancel_goal_followup(p_subject text, p_domain text, p_id text, p_revision bigint, p_reason text) RETURNS bigint
    LANGUAGE sql
    AS $$
    SELECT count(*) FILTER (WHERE watch_tower.cancel_followup(
        f.id,p_reason,CASE WHEN p_reason='record_corrected' THEN p_revision+1 END,false))
    FROM watch_tower.followup_request f
    WHERE f.subject_id=p_subject AND f.domain_id=p_domain AND f.record_id=p_id
      AND f.record_revision=p_revision AND f.reason_code='goal_missed';
$$;


--
-- Name: cancel_invalid_goal_followups(text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.cancel_invalid_goal_followups(p_subject text DEFAULT NULL::text, p_client text DEFAULT NULL::text) RETURNS bigint
    LANGUAGE sql
    AS $$
    SELECT count(*) FILTER (WHERE watch_tower.cancel_followup(f.id,invalid.reason,NULL,false))
    FROM watch_tower.goal_period_evaluation e
    JOIN watch_tower.followup_request f
      ON (f.subject_id,f.domain_id,f.record_id,f.record_revision)=(e.subject_id,e.domain_id,e.id,e.revision)
    CROSS JOIN LATERAL (SELECT watch_tower.followup_invalid_reason(f.idempotency_key) AS reason) invalid
    WHERE e.missed AND f.reason_code='goal_missed'
      AND (p_subject IS NULL OR e.subject_id=p_subject)
      AND (p_client IS NULL OR e.consent_client_id=p_client)
      AND f.dispatch_state IN ('pending','dispatching','dispatched')
      AND invalid.reason IS NOT NULL;
$$;


--
-- Name: cancel_invalid_state_followups(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.cancel_invalid_state_followups() RETURNS bigint
    LANGUAGE sql
    AS $$
    WITH invalid AS MATERIALIZED (
        SELECT request.id,request.superseded_by_revision,
               watch_tower.followup_invalid_reason(request.idempotency_key) AS reason
          FROM watch_tower.followup_request request
         WHERE request.dispatch_state IN ('pending','dispatching','dispatched','finished')
           AND ((watch_tower.record_source_is_connector_owned(request.domain_id,request.record_id) AND request.reason_code<>'goal_missed')
             OR request.rule_decision_id IS NOT NULL
             OR EXISTS (SELECT FROM watch_tower.state_rule_followup f
                         WHERE f.idempotency_key=request.idempotency_key)
             OR EXISTS (SELECT FROM watch_tower.record_followup f
                         WHERE f.idempotency_key=request.idempotency_key))
    )
    SELECT count(*) FILTER (WHERE watch_tower.cancel_followup(
        id,reason,superseded_by_revision,true))
    FROM invalid WHERE reason IS NOT NULL;
$$;


--
-- Name: change_plan(text, text, text, text, bigint, timestamp with time zone, jsonb, boolean, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.change_plan(p_subject text, p_domain text, p_kind text, p_id text, p_expected bigint, p_time timestamp with time zone, p_payload jsonb, p_delete boolean, p_actor text) RETURNS TABLE(id text, revision bigint)
    LANGUAGE plpgsql
    AS $$
DECLARE
    current_plan watch_tower.timetable_plan;
    changed watch_tower.timetable_plan;
    link_policy text;
BEGIN
    SELECT p.* INTO current_plan FROM watch_tower.timetable_plan p
    WHERE (p.subject_id,p.domain_id,p.id,p.revision)=(p_subject,p_domain,p_id,p_expected)
      AND (p_kind IS NULL OR p.record_type=p_kind) AND p.deleted_at IS NULL
    FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT t.plan_change_policy INTO STRICT link_policy FROM watch_tower.timetable_record_type t
    WHERE (t.domain_id,t.id)=(current_plan.domain_id,current_plan.record_type);

    PERFORM watch_tower.release_expired_plan_actuals(p_subject,p_domain,p_id);
    IF link_policy='require_unlinked' THEN
        IF EXISTS (SELECT FROM watch_tower.timetable_plan_actual_occupancy o
             WHERE (o.subject_id,o.domain_id,o.plan_id)=(p_subject,p_domain,p_id)
               AND (o.record_count>0 OR o.event_count>0 OR o.detail_count>0))
        THEN RETURN; END IF;
    ELSIF NOT p_delete AND (
        current_plan.planned_at IS DISTINCT FROM p_time
        OR current_plan.payload->'response_window' IS DISTINCT FROM p_payload->'response_window'
    ) AND EXISTS (SELECT FROM watch_tower.record r
         WHERE (r.subject_id,r.domain_id,r.timetable_plan_id)=(p_subject,p_domain,p_id)
           AND r.deleted_at IS NULL AND NOT r.plan_actual_released)
    THEN RETURN; END IF;

    -- The detail-link trigger may journal a prepared revision during the
    -- update. Give it the same actor used by the shared audit write below.
    PERFORM set_config('watch_tower.plan_actor',p_actor,true);
    UPDATE watch_tower.timetable_plan p
       SET planned_at=CASE WHEN p_delete THEN p.planned_at ELSE p_time END,
           payload=CASE WHEN p_delete THEN p.payload ELSE p_payload END,
           deleted_at=CASE WHEN p_delete THEN now() END,
           revision=p.revision+1
     WHERE (p.subject_id,p.domain_id,p.id)=(p_subject,p_domain,p_id)
     RETURNING p.* INTO changed;
    INSERT INTO watch_tower.timetable_plan_revision(subject_id,domain_id,plan_id,revision,actor_id,operation,snapshot)
    VALUES (changed.subject_id,changed.domain_id,changed.id,changed.revision,p_actor,
            CASE WHEN p_delete THEN 'deleted' ELSE 'corrected' END,to_jsonb(changed))
    ON CONFLICT ON CONSTRAINT timetable_plan_revision_pkey DO NOTHING;
    RETURN QUERY SELECT changed.id,changed.revision;
END $$;


--
-- Name: change_record_item(text, text, text, text, text, integer, jsonb, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.change_record_item(p_subject text, p_domain text, p_record text, p_item text, p_type text, p_revision integer, p_payload jsonb, p_actor text) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    saved watch_tower.record;
    item_revision int;
BEGIN
    PERFORM FROM watch_tower.record r
    WHERE (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,p_record)
      AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
    FOR UPDATE;
    IF NOT FOUND THEN RETURN NULL; END IF;

    UPDATE watch_tower.timetable_record_item AS i
    SET payload=coalesce(p_payload,i.payload),revision=i.revision+1,
        deleted_at=CASE WHEN p_payload IS NULL THEN now() ELSE NULL END
    WHERE (i.subject_id,i.domain_id,i.record_id,i.id,i.item_type)=
          (p_subject,p_domain,p_record,p_item,p_type)
      AND i.revision=p_revision AND i.deleted_at IS NULL
    RETURNING i.revision INTO item_revision;
    IF NOT FOUND THEN RETURN NULL; END IF;

    UPDATE watch_tower.record AS r SET revision=r.revision+1,updated_at=now()
    WHERE (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,p_record)
    RETURNING r.* INTO STRICT saved;
    PERFORM watch_tower.append_record_revision(saved,p_actor,
        CASE WHEN p_payload IS NULL THEN 'deleted' ELSE 'corrected' END);
    RETURN item_revision;
END $$;


--
-- Name: check_plan_actual_time(text, text, text, text, timestamp with time zone); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.check_plan_actual_time(p_subject text, p_domain text, p_plan text, p_type text, p_occurred timestamp with time zone) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
DECLARE
    linked_plan record;
    window_range tstzrange;
BEGIN
    SELECT revision,payload INTO linked_plan FROM watch_tower.timetable_plan
    WHERE (subject_id,domain_id,id,record_type)=(p_subject,p_domain,p_plan,p_type)
      AND deleted_at IS NULL FOR SHARE;
    IF NOT FOUND THEN RAISE check_violation USING MESSAGE='matching active Timetable plan is required'; END IF;
    window_range := watch_tower.plan_response_window(linked_plan.payload);
    IF window_range IS NOT NULL AND NOT (window_range @> p_occurred) THEN
        RAISE check_violation USING MESSAGE='record is outside the plan response window';
    END IF;
    RETURN linked_plan.revision;
END $$;


--
-- Name: claim_plan_actual(text, text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.claim_plan_actual(p_subject text, p_domain text, p_plan text, p_kind text) RETURNS void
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
    WHERE (p_kind='detail' AND occupied.detail_count>0)
       OR ((occupied.record_count=0 OR p_kind='record')
      AND (occupied.event_count=0 OR p_kind='event')
      AND (occupied.detail_count=0 OR p_kind='detail'));
    IF NOT FOUND THEN
        RAISE check_violation USING MESSAGE='plan already has a different kind of actual';
    END IF;
END $$;



--
-- Name: record_item_outbox; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_item_outbox (
    event_id text NOT NULL,
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text,
    item_id text NOT NULL,
    item_type text NOT NULL,
    owner_id text,
    revision bigint NOT NULL,
    deleted boolean NOT NULL,
    fact jsonb NOT NULL,
    payload_changed boolean,
    occurred_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    lease_owner text,
    lease_until timestamp with time zone,
    applied_at timestamp with time zone,
    last_failure_code text,
    CONSTRAINT record_item_outbox_attempts_check CHECK ((attempts >= 0)),
    CONSTRAINT record_item_outbox_fact_check CHECK ((jsonb_typeof(fact) = ANY (ARRAY['object'::text, 'null'::text]))),
    CONSTRAINT record_item_outbox_revision_check CHECK ((revision > 0))
);


--
-- Name: claim_record_item_changes(text, text, text, bigint); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.claim_record_item_changes(p_domain text, p_type text, p_worker text, p_limit bigint) RETURNS SETOF watch_tower.record_item_outbox
    LANGUAGE sql
    AS $$
    WITH picked AS (
        SELECT event_id FROM watch_tower.record_item_outbox
        WHERE (domain_id,item_type)=(p_domain,p_type) AND applied_at IS NULL AND next_attempt_at<=now()
          AND (lease_until IS NULL OR lease_until<now())
        ORDER BY created_at,event_id LIMIT greatest(1,least(p_limit,100)) FOR UPDATE SKIP LOCKED
    )
    UPDATE watch_tower.record_item_outbox o SET lease_owner=p_worker,
        lease_until=now()+interval '90 seconds',attempts=o.attempts+1
    FROM picked p WHERE o.event_id=p.event_id RETURNING o.*;
$$;


--
-- Name: confirm_plan_response; Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.confirm_plan_response(p_subject text, p_domain text, p_type text, p_plan text, p_id text, p_key text, p_time timestamp with time zone, p_payload jsonb, p_source text, p_actor text, p_generated_time_field text, p_source_record_id text DEFAULT NULL, p_plan_scoped_request boolean DEFAULT false) RETURNS TABLE(id text, revision bigint, occurred_at timestamp with time zone, payload jsonb, replayed boolean)
    LANGUAGE plpgsql
    AS $$
DECLARE
    scheduled timestamptz;
    next_id text := p_id;
    next_key text := p_key;
    response_window tstzrange;
    generated_fields text[] := array_remove(ARRAY[p_generated_time_field], NULL);
BEGIN
    SELECT p.planned_at,watch_tower.plan_response_window(p.payload)
      INTO scheduled,response_window
      FROM watch_tower.timetable_plan p
     WHERE (p.subject_id,p.domain_id,p.record_type,p.id)=(p_subject,p_domain,p_type,p_plan)
       AND p.deleted_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN RAISE check_violation USING MESSAGE='matching active Timetable plan is required'; END IF;
    IF p_time > statement_timestamp()+interval '30 seconds' THEN
        RAISE check_violation USING MESSAGE='plan response acceptance time is in the future';
    END IF;
    IF response_window IS NULL OR NOT response_window @> p_time THEN
        RAISE check_violation USING MESSAGE='record is outside the plan response window';
    END IF;
    PERFORM watch_tower.release_expired_plan_actuals(p_subject,p_domain,p_plan);
    RETURN QUERY
    SELECT r.id,h.revision,(h.snapshot->>'occurred_at')::timestamptz,h.snapshot->'payload',true
    FROM watch_tower.record r
    JOIN watch_tower.record_revision h
      ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(r.subject_id,r.domain_id,r.id,1)
    WHERE (r.subject_id,r.domain_id,r.record_type,r.timetable_plan_id)=
          (p_subject,p_domain,p_type,p_plan)
      AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL AND NOT r.plan_actual_released
      AND (h.snapshot->'payload') - generated_fields = p_payload - generated_fields
    FOR SHARE OF r;
    IF FOUND THEN RETURN; END IF;

    IF EXISTS(SELECT FROM watch_tower.record r
       WHERE (r.subject_id,r.domain_id,r.id,r.timetable_plan_id)=(p_subject,p_domain,p_id,p_plan)
         AND r.plan_actual_released) THEN
        next_id := gen_random_uuid()::text;
        IF p_plan_scoped_request THEN next_key := p_key || ':' || next_id; END IF;
    END IF;
    RETURN QUERY SELECT r.*,false FROM watch_tower.create_record(
        p_subject,p_domain,p_type,next_id,next_key,p_time,p_payload,p_plan,scheduled,p_source,p_actor,
        p_source_record_id => p_source_record_id
    ) r;
END $$;


--
-- Name: consent_grant; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.consent_grant (
    grant_id text NOT NULL,
    subject_id text NOT NULL,
    client_id text NOT NULL,
    scope text NOT NULL,
    version bigint NOT NULL,
    granted_by_identity text NOT NULL,
    granted_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone,
    revoked_at timestamp with time zone,
    CONSTRAINT consent_grant_version_check CHECK ((version > 0))
);


--
-- Name: consent_is_active(watch_tower.consent_grant); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.consent_is_active(p_grant watch_tower.consent_grant) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT p_grant.grant_id IS NOT NULL AND p_grant.revoked_at IS NULL
      AND (p_grant.expires_at IS NULL OR p_grant.expires_at>now());
$$;


--
-- Name: create_plan(text, text, text, text, timestamp with time zone, jsonb, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.create_plan(p_subject text, p_domain text, p_kind text, p_key text, p_time timestamp with time zone, p_payload jsonb, p_actor text) RETURNS TABLE(id text, revision bigint, status text)
    LANGUAGE plpgsql
    AS $$
DECLARE
    saved watch_tower.timetable_plan;
    initial jsonb;
    previous_actor text := coalesce(current_setting('watch_tower.plan_creation_actor',true),'');
BEGIN
    PERFORM set_config('watch_tower.plan_creation_actor',p_actor,true);
    INSERT INTO watch_tower.timetable_plan AS p (subject_id,domain_id,record_type,request_key,planned_at,payload)
    VALUES (p_subject,p_domain,p_kind,p_key,p_time,p_payload)
    ON CONFLICT (subject_id,domain_id,request_key) DO NOTHING RETURNING p.* INTO saved;
    PERFORM set_config('watch_tower.plan_creation_actor',previous_actor,true);
    IF saved.id IS NOT NULL THEN
        RETURN QUERY SELECT saved.id,saved.revision,'created'::text;
        RETURN;
    END IF;

    SELECT p.* INTO saved FROM watch_tower.timetable_plan p
    WHERE (p.subject_id,p.domain_id,p.request_key)=(p_subject,p_domain,p_key) FOR SHARE;
    IF NOT FOUND OR saved.record_type<>p_kind THEN RETURN; END IF;
    SELECT r.snapshot INTO initial FROM watch_tower.timetable_plan_revision r
    WHERE (r.subject_id,r.domain_id,r.plan_id,r.revision)=(saved.subject_id,saved.domain_id,saved.id,1);
    IF initial->'payload'=p_payload AND (initial->>'planned_at')::timestamptz=p_time THEN
        RETURN QUERY SELECT saved.id,1::bigint,'replayed'::text;
    END IF;
END $$;


--
-- Name: create_record; Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.create_record(p_subject text, p_domain text, p_type text, p_id text, p_key text, p_time timestamp with time zone, p_payload jsonb, p_plan text, p_scheduled timestamp with time zone, p_source text, p_actor text, p_start timestamptz DEFAULT NULL, p_end timestamptz DEFAULT NULL, p_source_record_id text DEFAULT NULL) RETURNS TABLE(id text, revision bigint, occurred_at timestamp with time zone, payload jsonb)
    LANGUAGE plpgsql
    AS $$
DECLARE saved watch_tower.record;
BEGIN
    INSERT INTO watch_tower.record AS r
        (subject_id,domain_id,record_type,id,idempotency_key,occurred_at,payload,
         timetable_plan_id,scheduled_at,source,started_at,ended_at,source_record_id)
    VALUES (p_subject,p_domain,p_type,coalesce(p_id,gen_random_uuid()::text),p_key,
            p_time,p_payload,p_plan,p_scheduled,p_source,p_start,p_end,p_source_record_id)
    ON CONFLICT DO NOTHING
    RETURNING r.* INTO saved;
    IF NOT FOUND THEN RETURN; END IF;

    PERFORM watch_tower.append_record_revision(saved,p_actor,'created');
    RETURN QUERY SELECT saved.id,saved.revision,saved.occurred_at,saved.payload;
END $$;


--
-- Name: deliver_record_journal(text, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.deliver_record_journal(p_consumer text, p_input jsonb) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE handler regprocedure;
BEGIN
    SELECT c.journal_handler INTO handler FROM watch_tower.record_lifecycle_consumer c
    WHERE c.id=p_consumer FOR SHARE;
    IF handler IS NULL THEN
        RAISE EXCEPTION 'no registered SQL journal handler for %',p_consumer;
    END IF;

    INSERT INTO watch_tower.record_journal_delivery
        (subject_id,domain_id,record_id,revision,operation,consumer)
    VALUES (p_input->>'subject_id',p_input->>'domain_id',p_input->>'record_id',
            (p_input->>'revision')::bigint,p_input->>'operation',p_consumer)
    ON CONFLICT DO NOTHING;
    IF FOUND THEN
        PERFORM watch_tower.invoke_record_lifecycle_consumer(handler,p_input,false);
    END IF;
END $$;


--
-- Name: dispose_record(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.dispose_record(p_subject text, p_domain text, p_record text) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM 1 FROM watch_tower.record r JOIN watch_tower.timetable_record_type t
      ON (t.id,t.domain_id)=(r.record_type,r.domain_id)
    WHERE (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,p_record)
      AND watch_tower.record_allows_local_disposal(r,t.disposal_policy,true)
    FOR UPDATE OF r;
    IF NOT FOUND OR watch_tower.record_has_retention_hold(p_subject,p_domain,p_record)
    THEN RETURN false; END IF;
    -- Inspect the locked record's current source and never wait while holding its row.
    IF NOT watch_tower.lock_record_disposal_source(p_subject,p_domain,p_record,false)
    THEN RETURN false; END IF;
    IF watch_tower.prepare_record_disposal(p_subject,p_domain,p_record)>0
    THEN RETURN false; END IF;

    DELETE FROM watch_tower.rule_evaluation_queue q
    WHERE (q.subject_id,q.domain_id,q.record_id)=(p_subject,p_domain,p_record);
    DELETE FROM watch_tower.rule_decision_result d
    WHERE (d.subject_id,d.domain_id,d.record_id)=(p_subject,p_domain,p_record);
    DELETE FROM watch_tower.record_followup r USING watch_tower.followup_request f
    WHERE r.idempotency_key=f.idempotency_key
      AND (f.subject_id,f.domain_id,f.record_id)=(p_subject,p_domain,p_record);
    DELETE FROM watch_tower.state_rule_followup f
    WHERE (f.subject_id,f.domain_id,f.input_key)=(p_subject,p_domain,p_record) AND f.input_kind='record';
    UPDATE watch_tower.followup_request f
       SET record_id='privacy-erased:'||gen_random_uuid()::text,assignees='[]'::jsonb,
           rule_decision_id=NULL,rule_id=NULL,rule_version=NULL,
           superseded_by_revision=f.record_revision+1,cancellation_reason='record_erased'
     WHERE (f.subject_id,f.domain_id,f.record_id)=(p_subject,p_domain,p_record);

    PERFORM watch_tower.erase_record_rule_history(p_subject,p_domain,p_record);
    DELETE FROM watch_tower.record r WHERE (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,p_record);
    RETURN FOUND;
END $$;


-- Resolve source routing from the last active revision before disposal cascades it.
CREATE FUNCTION watch_tower.record_disposal_payload(p_record watch_tower.record) RETURNS jsonb
    LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN p_record.deleted_at IS NULL THEN p_record.payload
        ELSE coalesce((
            SELECT revision.snapshot->'payload' FROM watch_tower.record_revision revision
             WHERE (revision.subject_id,revision.domain_id,revision.record_id)=
                   (p_record.subject_id,p_record.domain_id,p_record.id)
               AND revision.revision<p_record.revision AND revision.operation<>'deleted'
             ORDER BY revision.revision DESC LIMIT 1
        ),'{}'::jsonb)
    END;
$$;


--
-- Name: dispose_record_source(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.dispose_record_source() RETURNS trigger
    LANGUAGE plpgsql
    AS $_$
DECLARE handler regprocedure;
BEGIN
    IF TG_WHEN='BEFORE' THEN
        OLD.payload := watch_tower.record_disposal_payload(OLD);
    END IF;
    FOR handler IN
        SELECT p.dispose_source FROM watch_tower.record_source_access_policy p
        WHERE p.domain_filter IN ('',OLD.domain_id) AND starts_with(OLD.id,p.record_id_prefix)
          AND p.dispose_source IS NOT NULL
        ORDER BY p.domain_filter,p.record_id_prefix
    LOOP
        EXECUTE format('SELECT %s($1)',watch_tower.record_source_hook_name(handler,'void'::regtype))
            USING OLD;
    END LOOP;
    RETURN OLD;
END $_$;


--
-- Name: domain_grant(text, text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.domain_grant(p_subject text, p_client text, p_domain text, p_scope text) RETURNS TABLE(grant_id text, version bigint, active boolean)
    LANGUAGE sql STABLE
    AS $$
    SELECT c.grant_id,c.version,watch_tower.consent_is_active(c)
    FROM watch_tower.select_domain_consent(p_subject,p_client,p_domain,p_scope) c;
$$;


--
-- Name: enqueue_record_item_change(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.enqueue_record_item_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    item watch_tower.timetable_record_item;
    parent_time timestamptz;
    event_revision bigint;
    is_deleted boolean;
    changed_payload boolean;
BEGIN
    IF TG_OP='DELETE' THEN
        item := OLD;
        event_revision := OLD.revision::bigint+1;
        is_deleted := true;
    ELSE
        IF TG_OP='UPDATE' AND NEW.revision=OLD.revision THEN RETURN NULL; END IF;
        item := NEW;
        event_revision := NEW.revision;
        is_deleted := NEW.deleted_at IS NOT NULL;
        changed_payload := CASE WHEN TG_OP='UPDATE' THEN NEW.payload IS DISTINCT FROM OLD.payload ELSE false END;
    END IF;

    SELECT r.occurred_at INTO parent_time FROM watch_tower.record r
    WHERE (r.subject_id,r.domain_id,r.id)=(item.subject_id,item.domain_id,item.record_id);
    IF NOT FOUND THEN RETURN NULL; END IF;

    INSERT INTO watch_tower.record_item_outbox
        (event_id,subject_id,domain_id,record_id,item_id,item_type,revision,deleted,fact,payload_changed,occurred_at)
    VALUES ('record-item:'||encode(convert_to(item.subject_id,'UTF8'),'hex')||':'||
            encode(convert_to(item.domain_id,'UTF8'),'hex')||':'||
            encode(convert_to(item.id,'UTF8'),'hex')||':'||event_revision,
            item.subject_id,item.domain_id,item.record_id,item.id,item.item_type,event_revision,is_deleted,
            CASE WHEN is_deleted THEN 'null'::jsonb ELSE item.payload END,changed_payload,parent_time)
    ON CONFLICT (event_id) DO NOTHING;
    RETURN NULL;
END $$;


--
-- Name: enqueue_record_rule_input(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.enqueue_record_rule_input() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(watch_tower.rule_publication_lock(NEW.domain_id));

    INSERT INTO watch_tower.record_rule_queue(subject_id,domain_id,record_id,revision)
    VALUES (NEW.subject_id,NEW.domain_id,NEW.record_id,NEW.revision)
    ON CONFLICT DO NOTHING;

    UPDATE watch_tower.rule_evaluation_queue
       SET status='superseded',lease_until=NULL,completed_at=now()
     WHERE (subject_id,domain_id,record_id)=(NEW.subject_id,NEW.domain_id,NEW.record_id)
       AND record_revision<NEW.revision AND status IN ('pending','claimed');
    UPDATE watch_tower.rule_decision_result
       SET status='superseded'
     WHERE (subject_id,domain_id,record_id)=(NEW.subject_id,NEW.domain_id,NEW.record_id)
       AND record_revision<NEW.revision AND status='active';

    INSERT INTO watch_tower.rule_evaluation_queue
        (subject_id,domain_id,record_id,record_revision,rule_id,rule_version)
    SELECT NEW.subject_id,NEW.domain_id,NEW.record_id,NEW.revision,release.rule_id,release.version
      FROM watch_tower.rule_release release
      JOIN watch_tower.record record
        ON (record.subject_id,record.domain_id,record.id)=(NEW.subject_id,NEW.domain_id,NEW.record_id)
     WHERE release.domain_id=NEW.domain_id AND release.status='active'
       AND record.revision=NEW.revision AND record.record_type=ANY(release.record_types)
       AND record.deleted_at IS NULL AND record.erasure_requested_at IS NULL
    ON CONFLICT DO NOTHING;
    RETURN NEW;
END $$;


--
-- Name: erase_record_rule_history(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.state_input_invalidations(
    p_subject text,p_domain text,p_machine text,p_entity text,
    p_record text DEFAULT NULL,p_online boolean DEFAULT true
) RETURNS TABLE(input_kind text,kind text,source_id text,event_key text,reason text)
LANGUAGE sql STABLE AS $$
    WITH transitions AS MATERIALIZED (
        SELECT t.*,CASE
            WHEN t.origin_record_id=p_record OR watch_tower.state_transition_expired(t,p_online)
                THEN 'state_input_invalidated'
            WHEN p_online AND t.applied THEN watch_tower.state_record_input_invalid_reason(
                t.subject_id,t.domain_id,t.origin_record_id,t.event_key)
            END AS input_invalid_reason,
            row_number() OVER (ORDER BY t.processed_at,t.input_kind,t.kind,t.source_id,t.event_key) AS position
        FROM watch_tower.state_machine_transition t
        WHERE (t.subject_id,t.domain_id,t.machine_id,t.entity_id)=(p_subject,p_domain,p_machine,p_entity)
          AND t.source_invalidated_at IS NULL
    ), segments AS (
        SELECT t.*,count(*) FILTER (WHERE t.applied AND t.input_invalid_reason IS NULL AND NOT t.depends_on_previous_state)
          OVER (ORDER BY t.position) AS segment
        FROM transitions t
    ), cutoffs AS (
        SELECT DISTINCT ON (segment) segment,position,input_invalid_reason
        FROM segments WHERE input_invalid_reason IS NOT NULL ORDER BY segment,position
    ), dependency AS (
        SELECT e.*,EXISTS (
            SELECT FROM segments t WHERE t.segment=e.segment
              AND t.position>=e.position AND t.applied AND t.depends_on_previous_state
        ) AS dependent
        FROM cutoffs e
    )
    SELECT t.input_kind,t.kind,t.source_id,t.event_key,
           coalesce(t.input_invalid_reason,d.input_invalid_reason)
    FROM segments t LEFT JOIN dependency d USING(segment)
    WHERE t.input_invalid_reason IS NOT NULL
       OR (t.position>=d.position AND (d.dependent OR NOT t.applied));
$$;

CREATE FUNCTION watch_tower.cancel_state_transition_followups(
    p_subject text,p_domain text,p_machine text,p_version integer,p_input_kind text,
    p_kind text,p_source text,p_key text,p_reason text
) RETURNS void LANGUAGE sql AS $$
    SELECT watch_tower.cancel_followup(request.id,p_reason,request.superseded_by_revision,true)
    FROM watch_tower.state_rule_followup f JOIN watch_tower.followup_request request USING(idempotency_key)
    WHERE (f.subject_id,f.domain_id,f.machine_id,f.definition_version,f.input_kind,f.kind,f.source_id)=
          (p_subject,p_domain,p_machine,p_version,p_input_kind,p_kind,p_source)
      AND CASE WHEN p_input_kind='record' THEN f.input_key||':'||f.record_revision ELSE f.input_key END=p_key;
$$;

CREATE FUNCTION watch_tower.discard_state_inputs(p_subject text, p_domain text, p_record text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    entry record;
    removed record;
BEGIN
    FOR entry IN
        SELECT DISTINCT t.subject_id,t.domain_id,t.machine_id,t.entity_id
          FROM watch_tower.state_machine_transition t
         WHERE (p_subject IS NULL OR t.subject_id=p_subject)
           AND (p_domain IS NULL OR t.domain_id=p_domain)
           AND CASE WHEN p_record IS NULL THEN t.input_kind='event' AND watch_tower.state_transition_expired(t,false)
                    ELSE t.origin_record_id=p_record END
         ORDER BY t.subject_id,t.domain_id,t.machine_id,t.entity_id
    LOOP
        PERFORM pg_advisory_xact_lock(hashtextextended(jsonb_build_array(
            'state-instance',entry.subject_id,entry.domain_id,entry.machine_id,entry.entity_id)::text,0));
        FOR removed IN
            DELETE FROM watch_tower.state_machine_transition t
             WHERE (t.subject_id,t.domain_id,t.machine_id,t.entity_id)=
                   (entry.subject_id,entry.domain_id,entry.machine_id,entry.entity_id)
               AND (t.invalidation_reason='state_input_invalidated'
                    OR coalesce(t.origin_record_id=p_record,false)
                    OR (t.input_kind='event' AND watch_tower.state_transition_expired(t,false))
                    OR EXISTS (SELECT FROM watch_tower.state_input_invalidations(
                        entry.subject_id,entry.domain_id,entry.machine_id,entry.entity_id,p_record,false) i
                        WHERE (i.input_kind,i.kind,i.source_id,i.event_key)=(t.input_kind,t.kind,t.source_id,t.event_key)))
             RETURNING t.definition_version,t.input_kind,t.kind,t.source_id,t.event_key
        LOOP
            PERFORM watch_tower.cancel_state_transition_followups(
                entry.subject_id,entry.domain_id,entry.machine_id,removed.definition_version,removed.input_kind,
                removed.kind,removed.source_id,removed.event_key,'state_input_invalidated');
        END LOOP;
        PERFORM watch_tower.restore_state_machine_current(entry.subject_id,entry.domain_id,entry.machine_id,entry.entity_id);
    END LOOP;
END;
$$;

CREATE FUNCTION watch_tower.erase_record_rule_history(p_subject text, p_domain text, p_record text) RETURNS void
LANGUAGE sql AS $$ SELECT watch_tower.discard_state_inputs(p_subject,p_domain,p_record) $$;


--
-- Name: find_record_for_erasure_hash(text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.find_record_for_erasure_hash(p_hash text) RETURNS TABLE(subject_id text, domain_id text, id text)
    LANGUAGE sql STABLE STRICT
    AS $$
    SELECT r.subject_id,r.domain_id,r.id FROM watch_tower.record r
    WHERE watch_tower.record_scope_hash(r.subject_id,r.domain_id,r.id)=p_hash
    UNION
    SELECT a.subject_id,a.domain_id,a.record_id FROM watch_tower.record_source_erasure_identity a
    WHERE a.identity_hash=p_hash;
$$;


--
-- Name: finish_record_item_change(text, text, text, text, boolean, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.finish_record_item_change(p_domain text, p_type text, p_event_id text, p_worker text, p_applied boolean, p_failure_code text) RETURNS void
    LANGUAGE sql
    AS $$
    UPDATE watch_tower.record_item_outbox
    SET applied_at=CASE WHEN p_applied THEN now() ELSE NULL END,
        lease_owner=NULL,lease_until=NULL,
        next_attempt_at=CASE WHEN p_applied THEN next_attempt_at ELSE
            now()+least(interval '1 hour',interval '2 seconds'*power(2,least(attempts,10))) END,
        last_failure_code=CASE WHEN p_applied THEN NULL ELSE p_failure_code END
    WHERE (domain_id,item_type,event_id)=(p_domain,p_type,p_event_id)
      AND lease_owner=p_worker AND applied_at IS NULL;
$$;


--
-- Name: goal_followup_consent_active(text, text, text, bigint); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.goal_followup_consent_active(p_subject text, p_domain text, p_id text, p_revision bigint) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (
        SELECT FROM watch_tower.goal_period_evaluation e
        JOIN LATERAL watch_tower.domain_grant(e.subject_id,e.consent_client_id,e.domain_id,'records.write') w
          ON w.active AND CASE WHEN e.consent_write_grant IS NULL THEN w.version=e.consent_version
                               ELSE w.grant_id=e.consent_write_grant END
        JOIN LATERAL watch_tower.domain_grant(e.subject_id,e.consent_client_id,e.domain_id,'records.read') r
          ON r.active AND (e.consent_read_grant IS NULL OR r.grant_id=e.consent_read_grant)
        WHERE (e.subject_id,e.domain_id,e.id,e.revision)=(p_subject,p_domain,p_id,p_revision)
          AND e.missed
    );
$$;


--
-- Name: guard_erased_record_reuse(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.guard_erased_record_reuse() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    scoped text := watch_tower.record_scope_hash(NEW.subject_id,NEW.domain_id,NEW.id);
BEGIN
    IF TG_OP='UPDATE' AND NEW.erasure_requested_at IS NOT NULL
       AND (OLD.subject_id,OLD.domain_id,OLD.id)=(NEW.subject_id,NEW.domain_id,NEW.id)
       AND NEW.revision=OLD.revision AND NEW.payload=OLD.payload THEN
        RETURN NEW;
    END IF;
    PERFORM watch_tower.lock_record_erasure_hash(scoped);
    IF EXISTS (
        SELECT FROM watch_tower.record_erasure_tombstone WHERE record_hash=scoped
    ) THEN
        RAISE EXCEPTION 'erased record identity cannot be reused';
    END IF;
    RETURN NEW;
END $$;


--
-- Name: guard_erased_record_source(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.guard_erased_record_source() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM watch_tower.lock_record_erasure_hash(NEW.identity_hash);
    IF EXISTS (SELECT FROM watch_tower.record_erasure_tombstone WHERE record_hash=NEW.identity_hash)
    THEN RAISE check_violation USING MESSAGE='erased record source identity cannot be reused'; END IF;
    RETURN NEW;
END $$;


--
-- Name: guard_record_erasure_tombstone(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.guard_record_erasure_tombstone() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'personal record erasure tombstones are append only';
END $$;


--
-- Name: guard_rule_release_audit_mutation(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.guard_rule_release_audit_mutation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'rule release audit is append only';
END $$;


--
-- Name: guard_rule_release_mutation(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.guard_rule_release_mutation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'published rule releases are immutable';
    END IF;
    IF NEW.rule_id<>OLD.rule_id OR NEW.version<>OLD.version
       OR NEW.record_types<>OLD.record_types OR NEW.result_cel<>OLD.result_cel
       OR NEW.model_sha256<>OLD.model_sha256
       OR NEW.created_by<>OLD.created_by OR NEW.created_at<>OLD.created_at THEN
        RAISE EXCEPTION 'rule release content and provenance are immutable';
    END IF;
    IF NEW.status<>OLD.status AND NOT (
        (OLD.status='draft' AND NEW.status='active') OR
        (OLD.status='active' AND NEW.status='retired')
    ) THEN
        RAISE EXCEPTION 'invalid rule release state transition';
    END IF;
    IF OLD.status='draft' AND NEW.status='active' AND NEW.activated_at IS NULL THEN
        RAISE EXCEPTION 'activation timestamp is required';
    END IF;
    IF OLD.status<>'draft' AND NEW.activated_at IS DISTINCT FROM OLD.activated_at THEN
        RAISE EXCEPTION 'activation timestamp is immutable';
    END IF;
    RETURN NEW;
END $$;


--
-- Name: guard_rule_release_scope(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.guard_rule_release_scope() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF OLD.domain_id IS DISTINCT FROM NEW.domain_id THEN
        RAISE EXCEPTION 'rule release domain is immutable';
    END IF;
    RETURN NEW;
END $$;


--
-- Name: guard_rule_result_consumer(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.guard_rule_result_consumer() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF OLD.result_consumer IS DISTINCT FROM NEW.result_consumer THEN
        RAISE EXCEPTION 'rule result adapter is immutable';
    END IF;
    RETURN NEW;
END $$;


--
-- Name: identity_account_bindings(text, text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.identity_account_bindings(p_subject text, p_issuer text, p_client text, p_external_subject text) RETURNS jsonb
    LANGUAGE sql STABLE
    AS $$
    SELECT coalesce(jsonb_object_agg(b.binding_type,b.external_id),'{}'::jsonb)
    FROM watch_tower.external_subject_binding b
    WHERE b.subject_id=p_subject AND b.revoked_at IS NULL
      AND b.authority=watch_tower.identity_link_authority(p_issuer,p_client,p_external_subject);
$$;


--
-- Name: identity_link_authority(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.identity_link_authority(issuer text, client_id text, external_subject text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT encode(sha256(convert_to(jsonb_build_array(issuer,client_id,external_subject)::text,'UTF8')),'hex');
$$;


--
-- Name: followup_invalid_reason(text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.followup_invalid_reason(p_key text) RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT coalesce((
        SELECT 'consent_revoked' FROM watch_tower.followup_request request
        WHERE request.idempotency_key=p_key AND request.reason_code='goal_missed'
          AND NOT watch_tower.goal_followup_consent_active(
              request.subject_id,request.domain_id,request.record_id,request.record_revision)
    ),watch_tower.state_followup_invalid_reason(p_key),(
        SELECT CASE
            WHEN s.lifecycle_state IS DISTINCT FROM 'active' THEN 'record_erased'
            WHEN NOT coalesce(read_grant.active AND read_grant.grant_id=f.read_grant,false)
              OR NOT coalesce(write_grant.active AND write_grant.grant_id=f.write_grant,false)
              THEN 'consent_revoked'
            ELSE watch_tower.record_followup_invalid_reason(
                request.subject_id,request.domain_id,request.record_id,request.record_revision)
        END
        FROM watch_tower.record_followup f
        JOIN watch_tower.followup_request request USING(idempotency_key)
        LEFT JOIN watch_tower.subject s ON s.id=request.subject_id
        LEFT JOIN LATERAL watch_tower.domain_grant(request.subject_id,f.client_id,request.domain_id,'records.read')
            read_grant ON true
        LEFT JOIN LATERAL watch_tower.domain_grant(request.subject_id,f.client_id,request.domain_id,'records.write')
            write_grant ON true
        WHERE f.idempotency_key=p_key
    ),(
        SELECT CASE
            WHEN decision.decision_id IS NULL THEN 'record_erased'
            ELSE coalesce(watch_tower.record_followup_invalid_reason(
                decision.subject_id,decision.domain_id,decision.record_id,decision.record_revision),
                CASE WHEN decision.status='redacted' THEN 'record_erased'
                     WHEN decision.status='superseded' THEN 'rule_version_superseded' END)
        END
        FROM watch_tower.followup_request request
        LEFT JOIN watch_tower.rule_decision_result decision
            ON (decision.decision_id,decision.subject_id,decision.domain_id,decision.record_id,decision.record_revision)=
               (request.rule_decision_id,request.subject_id,request.domain_id,request.record_id,request.record_revision)
        WHERE request.idempotency_key=p_key AND request.rule_decision_id IS NOT NULL
    ),(
        SELECT watch_tower.record_followup_invalid_reason(
            request.subject_id,request.domain_id,request.record_id,request.record_revision)
        FROM watch_tower.followup_request request
        WHERE request.idempotency_key=p_key AND watch_tower.record_source_is_connector_owned(request.domain_id,request.record_id)
          AND request.rule_decision_id IS NULL AND request.reason_code<>'goal_missed'
    ));
$$;


--
-- Name: insert_record_item(text, text, text, text, integer, text, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.insert_record_item(p_subject text, p_domain text, p_record text, p_item text, p_position integer, p_type text, p_payload jsonb) RETURNS void
    LANGUAGE sql
    AS $$
    INSERT INTO watch_tower.timetable_record_item
        (subject_id,domain_id,record_id,id,position,item_type,payload)
    VALUES (p_subject,p_domain,p_record,p_item,p_position,p_type,p_payload);
$$;


--
-- Name: insert_record_with_provenance(text, text, text, text, timestamp with time zone, timestamp with time zone, timestamp with time zone, text, text, text, text, text, jsonb, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.insert_record_with_provenance(p_subject text, p_domain text, p_id text, p_type text, p_time timestamp with time zone, p_start timestamp with time zone, p_end timestamp with time zone, p_timezone text, p_source text, p_workflow text, p_key text, p_digest text, p_payload jsonb, p_actor text) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE saved watch_tower.record;
BEGIN
    INSERT INTO watch_tower.record AS r
        (id,subject_id,domain_id,record_type,occurred_at,started_at,ended_at,timezone,
         source,workflow_run_id,idempotency_key,request_sha256,payload)
    VALUES (p_id,p_subject,p_domain,p_type,p_time,p_start,p_end,p_timezone,p_source,
            p_workflow,p_key,p_digest,p_payload)
    ON CONFLICT (subject_id,domain_id,idempotency_key) DO NOTHING
    RETURNING r.* INTO saved;
    IF FOUND THEN
        PERFORM watch_tower.append_record_revision(saved,p_actor,'created');
    END IF;
    RETURN saved.id;
END $$;


--
-- Name: invoke_record_lifecycle_consumer(regprocedure, jsonb, boolean); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.invoke_record_lifecycle_consumer(p_handler regprocedure, p_input jsonb, p_read_only boolean) RETURNS jsonb
    LANGUAGE plpgsql
    AS $_$
DECLARE
    handler record;
    output jsonb;
BEGIN
    SELECT n.nspname,p.proname,p.prokind,p.prorettype,p.provolatile INTO handler
    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE p.oid=p_handler;
    IF NOT FOUND OR handler.prokind<>'f' OR handler.prorettype<>'jsonb'::regtype
       OR (p_read_only AND handler.provolatile NOT IN ('s','i'))
       OR p_handler IS DISTINCT FROM to_regprocedure(format('%I.%I(jsonb)',handler.nspname,handler.proname))
    THEN RAISE EXCEPTION 'invalid registered record lifecycle handler'; END IF;
    EXECUTE format('SELECT %I.%I($1)',handler.nspname,handler.proname) INTO output USING p_input;
    RETURN coalesce(output,'null'::jsonb);
END $_$;


--
-- Name: invoke_record_source_check(regprocedure, text, text, text, jsonb, boolean); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.invoke_record_source_check(p_check regprocedure, p_subject text, p_domain text, p_record text, p_payload jsonb, p_read_only boolean) RETURNS boolean
    LANGUAGE sql
    AS $$
    SELECT watch_tower.invoke_source_access_check(p_check,p_subject,p_domain,p_record,p_payload,p_read_only);
$$;


--
-- Name: invoke_rule_result_consumer(regprocedure, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.invoke_rule_result_consumer(p_handler regprocedure, p_decision jsonb) RETURNS bigint
    LANGUAGE plpgsql
    AS $_$
DECLARE
    handler record;
    reference bigint;
BEGIN
    SELECT n.nspname,p.proname,p.prokind,p.prorettype INTO handler
    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE p.oid=p_handler;
    IF NOT FOUND OR handler.prokind<>'f' OR handler.prorettype<>'bigint'::regtype
       OR p_handler IS DISTINCT FROM to_regprocedure(format('%I.%I(jsonb)',handler.nspname,handler.proname))
    THEN RAISE EXCEPTION 'invalid registered rule result consumer'; END IF;

    EXECUTE format('SELECT %I.%I($1)',handler.nspname,handler.proname)
        INTO reference USING p_decision;
    RETURN reference;
END $_$;


--
-- Name: invoke_source_access_check(regprocedure, text, text, text, jsonb, boolean); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.invoke_source_access_check(p_check regprocedure, p_subject text, p_domain text, p_record text, p_payload jsonb, p_read_only boolean) RETURNS boolean
    LANGUAGE plpgsql
    AS $_$
DECLARE
    handler record;
    allowed boolean;
BEGIN
    SELECT n.nspname,p.proname,p.prokind,p.prorettype,p.provolatile INTO handler
    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE p.oid=p_check;
    IF NOT FOUND OR handler.prokind<>'f' OR handler.prorettype<>'boolean'::regtype
       OR (p_read_only AND handler.provolatile NOT IN ('s','i'))
       OR p_check IS DISTINCT FROM to_regprocedure(format(
            '%I.%I(text,text,text,jsonb)',handler.nspname,handler.proname))
    THEN RAISE EXCEPTION 'invalid registered record source access check'; END IF;

    EXECUTE format('SELECT %I.%I($1,$2,$3,$4)',handler.nspname,handler.proname)
       INTO allowed USING p_subject,p_domain,p_record,p_payload;
    RETURN coalesce(allowed,false);
END $_$;


--
-- Name: journal_inserted_plan(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.journal_inserted_plan() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE profile watch_tower.plan_source_adapter;
BEGIN
    SELECT * INTO profile FROM watch_tower.plan_source_adapter WHERE id=NEW.source_adapter;
    PERFORM watch_tower.journal_plan_creation(NEW,
        coalesce(nullif(current_setting('watch_tower.plan_creation_actor',true),''),
                 CASE WHEN NEW.recurring_action_id IS NOT NULL THEN 'watch_tower:recurrence' END,
                 profile.creation_actor,'service:watch-tower'),
        CASE WHEN NEW.recurring_action_id IS NOT NULL THEN 'generated' ELSE 'created' END);
    RETURN NEW;
END $$;


--
-- Name: timetable_plan; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.timetable_plan (
    subject_id text NOT NULL,
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    request_key text NOT NULL,
    record_type text NOT NULL,
    planned_at timestamp with time zone NOT NULL,
    payload jsonb NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    deleted_at timestamp with time zone,
    domain_id text NOT NULL,
    recurring_action_id text,
    occurrence_date date,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    source_adapter text,
    source_key text,
    CONSTRAINT timetable_plan_payload_check CHECK ((jsonb_typeof(payload) = 'object'::text)),
    CONSTRAINT timetable_plan_source_pair CHECK (((source_key IS NULL) OR (source_adapter IS NOT NULL)))
);


--
-- Name: journal_plan_creation(watch_tower.timetable_plan, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.journal_plan_creation(p_plan watch_tower.timetable_plan, p_actor text, p_operation text) RETURNS void
    LANGUAGE sql
    AS $$
    INSERT INTO watch_tower.timetable_plan_revision(subject_id,domain_id,plan_id,revision,actor_id,operation,snapshot)
    VALUES (p_plan.subject_id,p_plan.domain_id,p_plan.id,p_plan.revision,p_actor,p_operation,to_jsonb(p_plan))
    ON CONFLICT ON CONSTRAINT timetable_plan_revision_pkey DO NOTHING;
$$;


--
-- Name: link_plan_item(text, text, text, text, text, bigint, integer); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.link_plan_item(p_subject text, p_domain text, p_record text, p_item text, p_plan text, p_revision bigint, p_target integer) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM FROM watch_tower.timetable_plan p
    WHERE (p.subject_id,p.domain_id,p.id,p.revision)=(p_subject,p_domain,p_plan,p_revision)
      AND p.deleted_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN RAISE check_violation USING MESSAGE='target plan revision is unavailable'; END IF;
    PERFORM watch_tower.release_expired_plan_actuals(p_subject,p_domain,p_plan);
    IF NOT EXISTS (
        SELECT
        FROM watch_tower.timetable_plan p
        JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(p.domain_id,p.record_type)
        JOIN watch_tower.timetable_record_item i
          ON (i.subject_id,i.domain_id,i.record_id,i.id)=(p_subject,p_domain,p_record,p_item)
        JOIN watch_tower.retained_record r ON (r.subject_id,r.domain_id,r.id)=(i.subject_id,i.domain_id,i.record_id)
        WHERE (p.subject_id,p.domain_id,p.id)=(p_subject,p_domain,p_plan)
          AND watch_tower.plan_item_matches(
              p,ROW(r.*)::watch_tower.record,i,t.plan_item_policy,p_target)
    ) THEN RAISE check_violation USING MESSAGE='record item does not complete the plan target'; END IF;

    INSERT INTO watch_tower.timetable_plan_item_actual(item_id,subject_id,domain_id,plan_id,plan_revision,target_position)
    VALUES (p_item,p_subject,p_domain,p_plan,p_revision,p_target) ON CONFLICT DO NOTHING;
    IF NOT FOUND AND NOT EXISTS (
        SELECT FROM watch_tower.timetable_plan_item_actual a
        WHERE (a.item_id,a.subject_id,a.domain_id,a.plan_id,a.plan_revision,a.target_position)=
              (p_item,p_subject,p_domain,p_plan,p_revision,p_target)
    ) THEN RAISE check_violation USING MESSAGE='plan target or record item is already linked'; END IF;
END $$;


--
-- Name: lock_expired_record_candidates(integer); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.lock_expired_record_candidates(p_limit integer) RETURNS TABLE(subject_id text, domain_id text, id text)
    LANGUAGE sql
    AS $$
    SELECT r.subject_id,r.domain_id,r.id
    FROM watch_tower.record r JOIN watch_tower.timetable_record_type t
      ON (t.id,t.domain_id)=(r.record_type,r.domain_id)
    WHERE NOT watch_tower.retention_allows(r.occurred_at,t.retention)
      AND r.erasure_requested_at IS NULL
      AND watch_tower.record_allows_local_disposal(r,t.disposal_policy,false)
      AND NOT watch_tower.record_has_retention_hold(r.subject_id,r.domain_id,r.id)
      AND NOT EXISTS (
          SELECT FROM watch_tower.followup_request f
          WHERE (f.subject_id,f.domain_id,f.record_id)=(r.subject_id,r.domain_id,r.id)
            AND watch_tower.followup_cancellation_pending(
                f.cancellation_requested_at,f.cancellation_acknowledged_at,f.cancellation_outcome)
      )
    ORDER BY r.occurred_at,r.subject_id,r.domain_id,r.id LIMIT p_limit
    FOR UPDATE OF r SKIP LOCKED;
$$;


--
-- Name: lock_record_disposal_source(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.lock_record_disposal_source(p_subject text, p_domain text, p_record text) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NOT watch_tower.lock_record_disposal_source(p_subject,p_domain,p_record,true) THEN
        RAISE lock_not_available USING MESSAGE='could not lock record source for disposal';
    END IF;
END $$;


--
-- Name: lock_record_disposal_source(text, text, text, boolean); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.lock_record_disposal_source(p_subject text, p_domain text, p_record text, p_wait boolean) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE source record;
BEGIN
    FOR source IN
        SELECT p.disposal_lock,r.record_type,watch_tower.record_disposal_payload(r) AS payload
        FROM watch_tower.record r
        JOIN watch_tower.record_source_access_policy p
          ON p.domain_filter IN ('',r.domain_id) AND starts_with(r.id,p.record_id_prefix)
        WHERE (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,p_record)
          AND p.disposal_lock IS NOT NULL
        ORDER BY p.disposal_lock::oid,p.domain_filter,p.record_id_prefix
    LOOP
        IF NOT watch_tower.invoke_source_access_check(
            source.disposal_lock,p_subject,p_domain,p_record,
            jsonb_build_object('record_type',source.record_type,'payload',source.payload,'wait',p_wait),false
        ) THEN RETURN false; END IF;
    END LOOP;
    RETURN true;
END $$;


--
-- Name: lock_record_erasure_hash(text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.lock_record_erasure_hash(p_hash text) RETURNS void
    LANGUAGE sql STRICT
    AS $$
    SELECT pg_advisory_xact_lock(hashtextextended('record-erasure:'||p_hash,0));
$$;


--
-- Name: lock_record_source_access(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.lock_record_source_access(p_subject text, p_domain text, p_record text) RETURNS boolean
    LANGUAGE sql
    AS $$
    SELECT watch_tower.lock_record_source_inputs(p_subject,p_domain,ARRAY[p_record]);
$$;


--
-- Name: lock_record_source_inputs(text, text, text[]); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.lock_record_source_inputs(p_subject text, p_domain text, p_records text[]) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    source record;
    allowed boolean := true;
    checked boolean;
BEGIN
    -- Hold provider locks in one order even when the caller has several roots.
    FOR source IN
        SELECT p.lock_check,target.id,r.id IS NOT NULL AS present,r.payload
        FROM (SELECT DISTINCT unnest(p_records) AS id) target
        JOIN watch_tower.record_source_access_policy p
          ON p.domain_filter IN ('',p_domain) AND starts_with(target.id,p.record_id_prefix)
        LEFT JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,target.id)
        ORDER BY p.lock_check::oid,coalesce(r.payload->>p.lock_group_field,target.id),
                 target.id,p.domain_filter,p.record_id_prefix
    LOOP
        IF source.present THEN
            checked := watch_tower.invoke_record_source_check(
                source.lock_check,p_subject,p_domain,source.id,source.payload,false
            );
            allowed := allowed AND checked;
        ELSE
            allowed := false;
        END IF;
    END LOOP;
    RETURN allowed;
END $$;


--
-- Name: timetable_record_item; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.timetable_record_item (
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    subject_id text NOT NULL,
    record_id text NOT NULL,
    "position" integer NOT NULL,
    item_type text NOT NULL,
    payload jsonb NOT NULL,
    revision integer DEFAULT 1 NOT NULL,
    deleted_at timestamp with time zone,
    domain_id text NOT NULL,
    CONSTRAINT timetable_record_item_payload_check CHECK ((jsonb_typeof(payload) = 'object'::text)),
    CONSTRAINT timetable_record_item_position_check CHECK (("position" > 0)),
    CONSTRAINT timetable_record_item_revision_check CHECK ((revision > 0))
);


--
-- Name: plan_owner_allowed(text, text, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.plan_owner_allowed(p_binding_type text, p_owner text, p_bindings jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE
    AS $$
    SELECT CASE WHEN p_binding_type IS NULL THEN p_owner IS NULL
                ELSE (p_owner=p_bindings->>p_binding_type) IS TRUE END;
$$;


--
-- Name: plan_item_matches(watch_tower.timetable_plan, watch_tower.record, watch_tower.timetable_record_item, jsonb, integer); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.plan_item_matches(p watch_tower.timetable_plan, r watch_tower.record, i watch_tower.timetable_record_item, policy jsonb, target_position integer) RETURNS boolean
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
      AND coalesce(watch_tower.plan_response_window(p.payload) @> r.occurred_at,true)
    FROM (SELECT p.payload->'targets'->(target_position-1) AS definition) target;
$$;


--
-- Name: plan_response_window(jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.plan_response_window(p_payload jsonb) RETURNS tstzrange
    LANGUAGE plpgsql IMMUTABLE
    AS $_$
DECLARE
    definition jsonb := p_payload->'response_window';
    opens text := definition->>'opens_at';
    closes text := definition->>'closes_at';
    timestamp_pattern constant text := '^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})$';
BEGIN
    IF definition IS NULL THEN RETURN NULL; END IF;
    IF jsonb_typeof(definition)<>'object' OR opens IS NULL OR closes IS NULL
        OR definition-'opens_at'-'closes_at'<>'{}'::jsonb
        OR opens !~ timestamp_pattern OR closes !~ timestamp_pattern
    THEN RAISE check_violation USING MESSAGE='invalid plan response window'; END IF;
    IF opens::timestamptz>=closes::timestamptz THEN
        RAISE check_violation USING MESSAGE='response window must have positive length';
    END IF;
    RETURN tstzrange(opens::timestamptz,closes::timestamptz,'[)');
EXCEPTION WHEN invalid_datetime_format OR datetime_field_overflow THEN
    RAISE check_violation USING MESSAGE='invalid plan response window';
END $_$;


--
-- Name: prepare_record_disposal(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.prepare_record_disposal(p_subject text, p_domain text, p_record text) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE watch_tower.rule_evaluation_queue q
       SET status='superseded',lease_until=NULL,completed_at=now()
     WHERE (q.subject_id,q.domain_id,q.record_id)=(p_subject,p_domain,p_record)
       AND q.status IN ('pending','claimed');
    DELETE FROM watch_tower.record_rule_queue q
    WHERE (q.subject_id,q.domain_id,q.record_id)=(p_subject,p_domain,p_record);

    PERFORM watch_tower.cancel_followup(f.id,'record_erased',f.record_revision+1,true)
    FROM watch_tower.followup_request f
    WHERE (f.subject_id,f.domain_id,f.record_id)=(p_subject,p_domain,p_record);
    RETURN (SELECT count(*) FROM watch_tower.followup_request f
    WHERE (f.subject_id,f.domain_id,f.record_id)=(p_subject,p_domain,p_record)
      AND watch_tower.followup_cancellation_pending(
          f.cancellation_requested_at,f.cancellation_acknowledged_at,f.cancellation_outcome));
END $$;


--
-- Name: prevent_record_overlap_review_mutation(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.prevent_record_overlap_review_mutation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' AND (
        EXISTS (SELECT FROM watch_tower.subject WHERE id=OLD.subject_id AND lifecycle_state='erasing')
        OR NOT EXISTS (SELECT FROM watch_tower.record
                        WHERE (subject_id,domain_id,id)=(OLD.subject_id,OLD.domain_id,OLD.canonical_record_id))
        OR NOT EXISTS (SELECT FROM watch_tower.record
                        WHERE (subject_id,domain_id,id)=(OLD.subject_id,OLD.domain_id,OLD.candidate_record_id))
    ) THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'record overlap review is append only';
END $$;


--
-- Name: prevent_source_priority_audit_mutation(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.prevent_source_priority_audit_mutation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'record source priority audit is append only';
END $$;


--
-- Name: project_record_change(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.project_record_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $_$
DECLARE
    projection record;
    visible_occurred_at timestamptz;
    scope record;
    previous_occurred_at timestamptz;
BEGIN
    IF TG_OP='INSERT' THEN
        scope := NEW;
    ELSE
        scope := OLD;
        previous_occurred_at := OLD.occurred_at;
    END IF;
    IF TG_OP<>'DELETE' THEN
        visible_occurred_at := CASE
            WHEN NEW.deleted_at IS NULL AND NEW.erasure_requested_at IS NULL THEN NEW.occurred_at
        END;
    END IF;

    FOR projection IN
        SELECT p.oid,n.nspname,p.proname,p.prokind,p.prorettype
        FROM watch_tower.record_change_projection c
        LEFT JOIN pg_proc p ON p.oid=c.handler
        LEFT JOIN pg_namespace n ON n.oid=p.pronamespace
        WHERE (c.domain_id,c.record_type)=(scope.domain_id,scope.record_type)
        ORDER BY c.handler
    LOOP
        IF projection.oid IS NULL OR projection.prokind <> 'f' OR
           projection.prorettype <> 'void'::regtype OR
           projection.oid IS DISTINCT FROM to_regprocedure(format(
                '%I.%I(text,text,text,text,timestamptz,timestamptz)',
                projection.nspname,projection.proname))
        THEN
            RAISE EXCEPTION 'invalid registered record change projection';
        END IF;
        EXECUTE format('SELECT %I.%I($1,$2,$3,$4,$5,$6)',projection.nspname,projection.proname)
            USING scope.subject_id,scope.domain_id,scope.record_type,scope.id,previous_occurred_at,visible_occurred_at;
    END LOOP;
    RETURN NULL;
END $_$;


--
-- Name: project_series_sample_change(text, text, text, timestamp with time zone, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.project_series_sample_change(p_subject text, p_domain text, p_kind text, p_time timestamp with time zone, p_provenance jsonb) RETURNS void
    LANGUAGE plpgsql
    AS $_$
DECLARE
    policy regprocedure;
    handler record;
BEGIN
    IF p_provenance IS NULL THEN RETURN; END IF;
    SELECT change_handler INTO policy FROM watch_tower.series_source_policy
    WHERE (domain_id,kind)=(p_domain,p_kind);
    IF policy IS NULL THEN RETURN; END IF;

    SELECT n.nspname,p.proname,p.prokind,p.prorettype INTO handler
    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE p.oid=policy;
    IF NOT FOUND OR handler.prokind<>'f' OR handler.prorettype<>'void'::regtype
       OR policy IS DISTINCT FROM to_regprocedure(format(
            '%I.%I(text,text,text,timestamptz,jsonb)',handler.nspname,handler.proname))
    THEN RAISE EXCEPTION 'invalid registered series change handler'; END IF;

    EXECUTE format('SELECT %I.%I($1,$2,$3,$4,$5)',handler.nspname,handler.proname)
        USING p_subject,p_domain,p_kind,p_time,p_provenance;
END $_$;


--
-- Name: publish_canonical_record_revision(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.publish_canonical_record_revision() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    body jsonb;
    consumer_id text;
BEGIN
    IF NOT EXISTS (
        SELECT FROM watch_tower.record_journal_subscription s
        JOIN watch_tower.record_lifecycle_consumer c ON c.id=s.consumer
        WHERE (s.domain_id,s.record_type,s.operation)=(NEW.domain_id,NEW.snapshot->>'record_type',NEW.operation)
          AND c.journal_handler IS NOT NULL
    ) THEN RETURN NULL; END IF;

    -- Item edits can finish after the revision row was inserted.
    SELECT r.snapshot INTO body FROM watch_tower.record_revision r
    WHERE (r.subject_id,r.domain_id,r.record_id,r.revision)=(NEW.subject_id,NEW.domain_id,NEW.record_id,NEW.revision);
    IF NOT FOUND THEN RETURN NULL; END IF;

    FOR consumer_id IN
        SELECT s.consumer FROM watch_tower.record_journal_subscription s
        JOIN watch_tower.record_lifecycle_consumer c ON c.id=s.consumer
        WHERE (s.domain_id,s.record_type,s.operation)=(NEW.domain_id,body->>'record_type',NEW.operation)
          AND c.journal_handler IS NOT NULL
        ORDER BY s.consumer
    LOOP
        PERFORM watch_tower.deliver_record_journal(consumer_id,jsonb_build_object(
            'subject_id',NEW.subject_id,'domain_id',NEW.domain_id,'record_id',NEW.record_id,
            'record_type',body->'record_type','revision',NEW.revision,'operation',NEW.operation,
            'occurred_at',body->'occurred_at','actor_id',NEW.actor_id,'payload',body->'payload',
            'items',body->'items','record_deleted',body->>'deleted_at' IS NOT NULL
        ));
    END LOOP;
    RETURN NULL;
END $$;


--
-- Name: purge_record_item_outbox(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.purge_record_item_outbox() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    DELETE FROM watch_tower.record_item_outbox
    WHERE (subject_id,domain_id,record_id)=(OLD.subject_id,OLD.domain_id,OLD.id);
    RETURN NULL;
END $$;


--
-- Name: read_state_machine_current(text, text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.read_state_machine_current(p_subject text, p_domain text, p_machine text, p_entity text) RETURNS TABLE(state jsonb, revision bigint, definition_version integer, updated_at timestamp with time zone)
    LANGUAGE sql STABLE
    AS $$
    SELECT CASE WHEN d.visibility_handler IS NULL THEN visible.state
           ELSE watch_tower.invoke_record_lifecycle_consumer(d.visibility_handler,
               jsonb_build_object('subject_id',p_subject,'domain_id',p_domain,'state',visible.state),true)
           END, c.revision+affected.invalid::integer,
           CASE WHEN affected.invalid THEN coalesce(valid.definition_version,c.definition_version)
                ELSE c.definition_version END, c.updated_at
      FROM watch_tower.state_machine_current c
      JOIN watch_tower.state_machine_definition d
        ON (d.subject_id,d.domain_id,d.machine_id,d.version)=
           (c.definition_owner,c.domain_id,c.machine_id,c.definition_version)
      CROSS JOIN LATERAL (
          SELECT EXISTS(SELECT FROM watch_tower.state_input_invalidations(p_subject,p_domain,p_machine,p_entity)) AS invalid
      ) affected
      LEFT JOIN LATERAL watch_tower.state_valid_transition(p_subject,p_domain,p_machine,p_entity) valid
        ON affected.invalid
      CROSS JOIN LATERAL (
          SELECT CASE WHEN affected.invalid THEN coalesce(valid.current_state,d.initial_state) ELSE c.state END AS state
      ) visible
     WHERE (c.subject_id,c.domain_id,c.machine_id,c.entity_id)=(p_subject,p_domain,p_machine,p_entity);
$$;


CREATE FUNCTION watch_tower.record_source_is_connector_owned(p_domain text, p_record text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (
        SELECT FROM watch_tower.record_source_access_policy policy
        WHERE policy.connector_owned
          AND policy.domain_filter IN ('',p_domain)
          AND starts_with(p_record,policy.record_id_prefix)
    );
$$;


--
-- Name: record_allows_local_disposal(watch_tower.record, text, boolean); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.record_allows_local_disposal(
    p_record watch_tower.record, p_policy text, p_allow_source_erasure boolean
) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT (p_policy='local' AND NOT watch_tower.record_source_is_connector_owned(
        p_record.domain_id,p_record.id
    )) OR (p_allow_source_erasure AND EXISTS (
        SELECT FROM watch_tower.record_source_erasure_identity identity
        WHERE (identity.subject_id,identity.domain_id,identity.record_id)=
              (p_record.subject_id,p_record.domain_id,p_record.id)
          AND NOT identity.client_submitted
    ));
$$;


--
-- Name: record_details(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.record_details(p_subject text, p_domain text, p_record text) RETURNS jsonb
    LANGUAGE sql STABLE
    AS $$
    SELECT coalesce(jsonb_agg(
        jsonb_build_object('id',id,'item_type',item_type,'position',position,
                           'revision',revision,'payload',payload)
        ORDER BY position
    ),'[]'::jsonb)
    FROM watch_tower.timetable_record_item
    WHERE (subject_id,domain_id,record_id)=(p_subject,p_domain,p_record) AND deleted_at IS NULL;
$$;


--
-- Name: record_followup_invalid_reason(text, text, text, bigint); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.record_followup_invalid_reason(p_subject text, p_domain text, p_record text, p_revision bigint) RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT CASE
        WHEN s.lifecycle_state IS DISTINCT FROM 'active' OR r.id IS NULL
          OR r.deleted_at IS NOT NULL OR r.erasure_requested_at IS NOT NULL
          OR NOT watch_tower.retention_allows(r.occurred_at,t.retention) THEN 'record_erased'
        WHEN NOT watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,r.payload) THEN 'consent_revoked'
        WHEN r.revision<>p_revision THEN 'record_corrected'
    END
    FROM (SELECT p_subject AS id) target
    LEFT JOIN watch_tower.subject s ON s.id=target.id
    LEFT JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=(target.id,p_domain,p_record)
    LEFT JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type);
$$;


--
-- Name: record_has_retention_hold(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.record_has_retention_hold(p_subject text, p_domain text, p_record text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS(
        SELECT FROM watch_tower.record_retention_hold h
        WHERE (h.subject_id,h.domain_id,h.record_id)=(p_subject,p_domain,p_record)
          AND h.released_at IS NULL AND (h.expires_at IS NULL OR h.expires_at>now())
    );
$$;


--
-- Name: record_scope_hash(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.record_scope_hash(p_subject text, p_domain text, p_record text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT encode(sha256(convert_to(
        format('record:%s:%s%s:%s%s',octet_length(p_subject),p_subject,octet_length(p_domain),p_domain,p_record),
        'UTF8')),'hex');
$$;


--
-- Name: record_source_access_allowed(text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.record_source_access_allowed(p_subject text, p_domain text, p_record text, p_payload jsonb) RETURNS boolean
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE policy record;
BEGIN
    FOR policy IN SELECT read_check FROM watch_tower.record_source_access_policy
        WHERE domain_filter IN ('',p_domain) AND starts_with(p_record,record_id_prefix)
        ORDER BY domain_filter,record_id_prefix
    LOOP
        IF NOT watch_tower.invoke_record_source_check(
            policy.read_check,p_subject,p_domain,p_record,p_payload,true
        ) THEN RETURN false; END IF;
    END LOOP;
    RETURN true;
END $$;


--
-- Name: record_source_hook_name(regprocedure, regtype); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.record_source_hook_name(p_hook regprocedure, p_return regtype) RETURNS text
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE hook record;
BEGIN
    SELECT n.nspname,p.proname,p.prokind,p.prorettype INTO hook
    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE p.oid=p_hook;
    IF NOT FOUND OR hook.prokind<>'f' OR hook.prorettype<>p_return
       OR p_hook IS DISTINCT FROM to_regprocedure(format('%I.%I(watch_tower.record)',hook.nspname,hook.proname))
    THEN RAISE EXCEPTION 'invalid registered record source lifecycle function'; END IF;
    RETURN format('%I.%I',hook.nspname,hook.proname);
END $$;


--
-- Name: record_source_scope_hash(text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.record_source_scope_hash(p_subject text, p_domain text, p_source_identity text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT encode(sha256(convert_to('record-source:'||
        jsonb_build_array(p_subject,p_domain,p_source_identity)::text,'UTF8')),'hex');
$$;


--
-- Name: register_record_source_identity(text, text, text, text, boolean, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.register_record_source_identity(p_subject text, p_domain text, p_record text, p_lineage text, p_client_submitted boolean DEFAULT false, p_registered_source_id text DEFAULT NULL) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE fingerprint text := watch_tower.record_source_scope_hash(p_subject,p_domain,p_lineage);
BEGIN
    INSERT INTO watch_tower.record_source_erasure_identity
        (subject_id,domain_id,record_id,identity_hash,client_submitted,registered_source_id)
    VALUES (p_subject,p_domain,p_record,fingerprint,p_client_submitted,p_registered_source_id)
    ON CONFLICT (subject_id,domain_id,record_id) DO NOTHING;
    IF NOT FOUND AND NOT EXISTS (
        SELECT FROM watch_tower.record_source_erasure_identity
        WHERE (subject_id,domain_id,record_id,identity_hash,client_submitted)=(p_subject,p_domain,p_record,fingerprint,p_client_submitted)
          AND registered_source_id IS NOT DISTINCT FROM p_registered_source_id
    ) THEN RAISE check_violation USING MESSAGE='record source identity changed'; END IF;
END $$;


--
-- Name: release_disposed_record_plan_items(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.release_disposed_record_plan_items() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    DELETE FROM watch_tower.timetable_plan_item_actual a USING watch_tower.timetable_record_item i
    WHERE a.item_id=i.id AND (i.subject_id,i.domain_id,i.record_id)=(NEW.subject_id,NEW.domain_id,NEW.id);
    RETURN NULL;
END $$;


--
-- Name: rewind_state_source_access(text, text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.rewind_state_source_access(p_subject text, p_domain text, p_machine text, p_entity text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    invalid record;
    rewound boolean := false;
BEGIN
    PERFORM watch_tower.lock_record_source_inputs(p_subject,p_domain,ARRAY(
        SELECT DISTINCT t.origin_record_id
        FROM watch_tower.state_machine_transition t
        WHERE (t.subject_id,t.domain_id,t.machine_id,t.entity_id)=(p_subject,p_domain,p_machine,p_entity)
          AND t.applied AND t.source_invalidated_at IS NULL AND t.origin_record_id IS NOT NULL
    ));

    FOR invalid IN
        UPDATE watch_tower.state_machine_transition t
           SET source_invalidated_at=now(),invalidation_reason=i.reason
          FROM watch_tower.state_input_invalidations(p_subject,p_domain,p_machine,p_entity) i
         WHERE (t.subject_id,t.domain_id,t.machine_id,t.entity_id)=(p_subject,p_domain,p_machine,p_entity)
           AND (t.input_kind,t.kind,t.source_id,t.event_key)=(i.input_kind,i.kind,i.source_id,i.event_key)
         RETURNING t.definition_version,t.input_kind,t.kind,t.source_id,t.event_key,i.reason
    LOOP
        rewound := true;
        PERFORM watch_tower.cancel_state_transition_followups(p_subject,p_domain,p_machine,
            invalid.definition_version,invalid.input_kind,invalid.kind,invalid.source_id,invalid.event_key,invalid.reason);
    END LOOP;
    IF rewound THEN
        PERFORM watch_tower.restore_state_machine_current(p_subject,p_domain,p_machine,p_entity);
    END IF;
END $$;


--
-- Name: rule_publication_lock(text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.rule_publication_lock(p_domain text) RETURNS bigint
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT hashtextextended(jsonb_build_array('watch-tower-rule-publication',p_domain)::text,0);
$$;


--
-- Name: rule_result_ready(regprocedure, text, text, text, bigint); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.rule_result_ready(p_check regprocedure, p_subject text, p_domain text, p_record text, p_revision bigint) RETURNS boolean
    LANGUAGE plpgsql STABLE
    AS $$
BEGIN
    IF p_check IS NULL THEN RETURN true; END IF;
    RETURN watch_tower.invoke_source_access_check(
        p_check,p_subject,p_domain,p_record,jsonb_build_object('record_revision',p_revision),true
    );
END $$;


--
-- Name: select_domain_consent(text, text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.select_domain_consent(p_subject text, p_client text, p_domain text, p_scope text) RETURNS SETOF watch_tower.consent_grant
    LANGUAGE sql STABLE
    AS $$
    SELECT c.* FROM watch_tower.consent_grant c
    WHERE (c.subject_id,c.client_id)=(p_subject,p_client)
      AND c.scope IN (p_scope,p_domain||'.'||split_part(p_scope,'.',2))
    -- An explicit scoped grant shadows the global one even after revocation.
    ORDER BY (c.scope<>p_scope) DESC,c.version DESC LIMIT 1;
$$;


--
-- Name: series_sample_changed(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.series_sample_changed() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN
        PERFORM watch_tower.project_series_sample_change(
            OLD.subject_id,OLD.domain_id,OLD.kind,OLD.occurred_at,OLD.provenance);
    END IF;
    IF TG_OP<>'DELETE' AND (TG_OP='INSERT' OR OLD IS DISTINCT FROM NEW) THEN
        PERFORM watch_tower.project_series_sample_change(
            NEW.subject_id,NEW.domain_id,NEW.kind,NEW.occurred_at,NEW.provenance);
    END IF;
    RETURN NULL;
END $$;


--
-- Name: series_source_access_allowed(text, text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.series_source_access_allowed(p_subject text, p_domain text, p_kind text, p_source text, p_provenance jsonb) RETURNS boolean
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE policy regprocedure;
BEGIN
    IF p_provenance IS NULL THEN RETURN true; END IF;
    SELECT read_check INTO policy FROM watch_tower.series_source_policy
    WHERE (domain_id,kind)=(p_domain,p_kind);
    IF NOT FOUND THEN RETURN false; END IF;
    RETURN watch_tower.invoke_source_access_check(
        policy,p_subject,p_domain,p_source,jsonb_build_object('kind',p_kind,'provenance',p_provenance),true
    );
END $$;


--
-- Name: source_connection; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.source_connection (
    subject_id text NOT NULL,
    connection_type text NOT NULL,
    connection_key text NOT NULL,
    CONSTRAINT series_source_connection_connection_type_check CHECK ((connection_type <> ''::text))
);


--
-- Name: series_source_binding(text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.series_source_binding(p_subject text, p_domain text, p_kind text, p_provenance jsonb) RETURNS watch_tower.source_connection
    LANGUAGE plpgsql
    AS $$
DECLARE
    policy watch_tower.series_source_connection_policy;
    source_key text;
BEGIN
    IF p_provenance IS NULL THEN RETURN NULL; END IF;
    SELECT * INTO policy FROM watch_tower.series_source_connection_policy
    WHERE (domain_id,kind)=(p_domain,p_kind);
    IF NOT FOUND THEN RETURN NULL; END IF;

    source_key := p_provenance->>policy.provenance_key;
    IF source_key IS NULL THEN
        RAISE check_violation USING MESSAGE='series provenance is missing its registered source connection key';
    END IF;
    RETURN (p_subject,policy.connection_type,source_key)::watch_tower.source_connection;
END $$;


--
-- Name: series_source_write_allowed(text, text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.series_source_write_allowed(p_subject text, p_domain text, p_kind text, p_source text, p_provenance jsonb) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE handler regprocedure;
BEGIN
    IF p_provenance IS NULL THEN RETURN true; END IF;
    SELECT write_check INTO handler FROM watch_tower.series_source_policy
    WHERE (domain_id,kind)=(p_domain,p_kind);
    IF handler IS NULL THEN RETURN true; END IF;
    RETURN watch_tower.invoke_source_access_check(
        handler,p_subject,p_domain,p_source,jsonb_build_object('kind',p_kind,'provenance',p_provenance),false
    );
END $$;


--
-- Name: state_followup_invalid_reason(text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.state_followup_invalid_reason(p_key text) RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT CASE
      WHEN s.lifecycle_state IS DISTINCT FROM 'active' THEN 'record_erased'
      WHEN NOT d.enabled THEN 'rule_version_superseded'
      WHEN NOT coalesce(read_grant.active AND CASE WHEN d.consent_read_grant IS NULL THEN read_grant.version=d.consent_read_version
               ELSE read_grant.grant_id=d.consent_read_grant END,false)
        OR NOT coalesce(write_grant.active AND CASE WHEN d.consent_write_grant IS NULL THEN write_grant.version=d.consent_write_version
               ELSE write_grant.grant_id=d.consent_write_grant END,false)
        THEN 'consent_revoked'
      WHEN invalid.reason IS NOT NULL THEN invalid.reason
      WHEN f.input_kind='record' THEN watch_tower.record_followup_invalid_reason(
          f.subject_id,f.domain_id,f.input_key,f.record_revision)
      WHEN f.input_kind='event' AND NOT EXISTS (
        SELECT FROM watch_tower.ingest_event_key e
        JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
        WHERE (e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key)=
              (f.subject_id,f.domain_id,f.kind,f.source_id,f.input_key)
          AND e.persisted AND e.occurred_at>=watch_tower.retention_cutoff(t.retention)
      ) THEN 'record_erased'
    END
    FROM watch_tower.state_rule_followup f
    JOIN watch_tower.state_machine_definition d
      ON (d.subject_id,d.domain_id,d.machine_id,d.version)=
         (f.subject_id,f.domain_id,f.machine_id,f.definition_version)
    LEFT JOIN watch_tower.subject s ON s.id=f.subject_id
    LEFT JOIN LATERAL watch_tower.domain_grant(f.subject_id,d.consent_client_id,f.domain_id,'records.read')
        read_grant ON true
    LEFT JOIN LATERAL watch_tower.domain_grant(f.subject_id,d.consent_client_id,f.domain_id,'records.write')
        write_grant ON true
    LEFT JOIN LATERAL (
        SELECT coalesce(t.invalidation_reason,
                    CASE WHEN t.source_invalidated_at IS NOT NULL THEN 'consent_revoked' END,i.reason) AS reason
          FROM watch_tower.state_machine_transition t
          LEFT JOIN LATERAL (
              SELECT x.reason FROM watch_tower.state_input_invalidations(t.subject_id,t.domain_id,t.machine_id,t.entity_id) x
              WHERE (x.input_kind,x.kind,x.source_id,x.event_key)=(t.input_kind,t.kind,t.source_id,t.event_key)
          ) i ON t.source_invalidated_at IS NULL
         WHERE (t.subject_id,t.domain_id,t.machine_id,t.definition_version,t.input_kind,t.kind,t.source_id)=
               (f.subject_id,f.domain_id,f.machine_id,f.definition_version,f.input_kind,f.kind,f.source_id)
           AND t.event_key=CASE WHEN f.input_kind='record' THEN f.input_key||':'||f.record_revision ELSE f.input_key END
           AND (t.source_invalidated_at IS NOT NULL OR i.reason IS NOT NULL)
         ORDER BY t.entity_id LIMIT 1
    ) invalid ON true
    WHERE f.idempotency_key=p_key;
$$;


--
-- Name: state_record_input_invalid_reason(text, text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.state_record_input_invalid_reason(
    p_subject text,p_domain text,p_record text,p_event_key text
) RETURNS text LANGUAGE sql STABLE STRICT AS $$
    SELECT CASE
        WHEN EXISTS (
            SELECT FROM watch_tower.record_rule_failure f
            JOIN watch_tower.record_revision h
              ON (h.subject_id,h.domain_id,h.record_id)=(f.subject_id,f.domain_id,f.record_id)
             AND h.revision<f.revision
            WHERE (f.subject_id,f.domain_id,f.record_id)=(p_subject,p_domain,p_record)
              AND p_event_key=h.record_id||':'||h.revision::text
        ) THEN 'state_input_invalidated'
        WHEN EXISTS (
            SELECT FROM watch_tower.record_source_access_policy p
            WHERE p.domain_filter IN ('',p_domain) AND starts_with(p_record,p.record_id_prefix)
        ) AND NOT EXISTS (
            SELECT FROM watch_tower.record r
            WHERE (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,p_record)
              AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
              AND watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,r.payload)
        ) THEN 'consent_revoked'
    END;
$$;


--
-- Name: state_machine_transition; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.state_machine_transition (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    machine_id text NOT NULL,
    entity_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    event_key text NOT NULL,
    schema_version integer NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    definition_version integer NOT NULL,
    previous_state jsonb NOT NULL,
    current_state jsonb NOT NULL,
    transition_index integer,
    applied boolean NOT NULL,
    processed_at timestamp with time zone DEFAULT now() NOT NULL,
    input_kind text DEFAULT 'event'::text NOT NULL,
    definition_owner text DEFAULT ''::text NOT NULL,
    origin_record_id text GENERATED ALWAYS AS (
CASE
    WHEN ((input_kind = 'record'::text) AND (source_id = 'record'::text)) THEN regexp_replace(event_key, ':[0-9]+$'::text, ''::text)
    ELSE NULL::text
END) STORED,
    source_invalidated_at timestamp with time zone,
    invalidation_reason text,
    depends_on_previous_state boolean NOT NULL DEFAULT false,
    CONSTRAINT state_machine_transition_input_kind_check CHECK ((input_kind = ANY (ARRAY['event'::text, 'record'::text]))),
    CONSTRAINT state_machine_transition_schema_version_check CHECK ((schema_version > 0))
);


--
-- Shared state input retention and current projection.
--

CREATE FUNCTION watch_tower.state_transition_expired(t watch_tower.state_machine_transition,p_records boolean)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT CASE t.input_kind WHEN 'event' THEN EXISTS (
        SELECT FROM watch_tower.ingest_type i
        WHERE (i.domain_id,i.kind,i.schema_version)=(t.domain_id,t.kind,t.schema_version)
          AND NOT watch_tower.retention_allows(t.occurred_at,i.retention)
    ) ELSE p_records AND EXISTS (
        SELECT FROM watch_tower.record r
        JOIN watch_tower.timetable_record_type i ON (i.domain_id,i.id)=(r.domain_id,r.record_type)
        WHERE (r.subject_id,r.domain_id,r.id)=(t.subject_id,t.domain_id,t.origin_record_id)
          AND NOT watch_tower.record_revision_retained(r.occurred_at,t.occurred_at,i.retention)
    ) END;
$$;

CREATE FUNCTION watch_tower.state_valid_transition(p_subject text,p_domain text,p_machine text,p_entity text)
RETURNS SETOF watch_tower.state_machine_transition LANGUAGE sql STABLE AS $$
    SELECT t.* FROM watch_tower.state_machine_transition t
     WHERE (t.subject_id,t.domain_id,t.machine_id,t.entity_id)=(p_subject,p_domain,p_machine,p_entity)
       AND t.applied AND t.source_invalidated_at IS NULL
       AND NOT EXISTS (
           SELECT FROM watch_tower.state_input_invalidations(p_subject,p_domain,p_machine,p_entity) i
           WHERE (i.input_kind,i.kind,i.source_id,i.event_key)=(t.input_kind,t.kind,t.source_id,t.event_key)
       )
     ORDER BY t.processed_at DESC,t.source_id DESC,t.event_key DESC LIMIT 1;
$$;

CREATE FUNCTION watch_tower.restore_state_machine_current(p_subject text,p_domain text,p_machine text,p_entity text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    latest watch_tower.state_machine_transition;
BEGIN
    SELECT * INTO latest FROM watch_tower.state_valid_transition(p_subject,p_domain,p_machine,p_entity);
    IF FOUND THEN
        UPDATE watch_tower.state_machine_current c
           SET definition_version=latest.definition_version,definition_owner=latest.definition_owner,
               state=latest.current_state,revision=c.revision+1,updated_at=now()
         WHERE (c.subject_id,c.domain_id,c.machine_id,c.entity_id)=(p_subject,p_domain,p_machine,p_entity)
           AND (c.definition_version,c.definition_owner,c.state) IS DISTINCT FROM
               (latest.definition_version,latest.definition_owner,latest.current_state);
    ELSE
        DELETE FROM watch_tower.state_machine_current c
         WHERE (c.subject_id,c.domain_id,c.machine_id,c.entity_id)=(p_subject,p_domain,p_machine,p_entity);
    END IF;
END;
$$;


--
-- Name: subject_erasure_owners(text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.subject_erasure_owners(p_subject text) RETURNS TABLE(binding_type text, external_id text, shared boolean)
    LANGUAGE sql STABLE
    AS $$
    WITH owned AS MATERIALIZED (
        SELECT b.binding_type,b.external_id FROM watch_tower.external_subject_binding b
        WHERE b.subject_id=p_subject AND EXISTS (
            SELECT FROM watch_tower.subject_erasure_schema s WHERE s.owner_binding_type=b.binding_type
        )
        UNION
        SELECT p.binding_type,watch_tower.record_disposal_payload(r)->>p.payload_field
        FROM watch_tower.record r JOIN watch_tower.subject_erasure_record_owner p
          ON p.domain_id=r.domain_id AND p.record_type_filter IN ('',r.record_type)
        WHERE r.subject_id=p_subject AND nullif(watch_tower.record_disposal_payload(r)->>p.payload_field,'') IS NOT NULL
          AND EXISTS (
              SELECT FROM watch_tower.subject_erasure_schema s WHERE s.owner_binding_type=p.binding_type
          )
    )
    SELECT o.binding_type,o.external_id,EXISTS (
        SELECT FROM watch_tower.external_subject_binding b
        WHERE (b.binding_type,b.external_id)=(o.binding_type,o.external_id) AND b.subject_id<>p_subject
        UNION ALL
        SELECT FROM watch_tower.record r JOIN watch_tower.subject_erasure_record_owner p
          ON p.domain_id=r.domain_id AND p.record_type_filter IN ('',r.record_type)
        WHERE (p.binding_type,watch_tower.record_disposal_payload(r)->>p.payload_field)=(o.binding_type,o.external_id)
          AND r.subject_id<>p_subject
    )
    FROM owned o ORDER BY o.binding_type,o.external_id;
$$;


--
-- Name: sync_identity_account_lifecycle(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.sync_identity_account_lifecycle() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE old_authority text := watch_tower.identity_link_authority(OLD.issuer,OLD.client_id,OLD.external_subject);
BEGIN
    IF TG_OP='DELETE' THEN
        DELETE FROM watch_tower.external_subject_binding WHERE subject_id=OLD.subject_id AND authority=old_authority;
        RETURN OLD;
    END IF;
    IF (OLD.subject_id,OLD.issuer,OLD.client_id,OLD.external_subject)
        IS DISTINCT FROM (NEW.subject_id,NEW.issuer,NEW.client_id,NEW.external_subject) THEN
        DELETE FROM watch_tower.external_subject_binding WHERE subject_id=OLD.subject_id AND authority=old_authority;
    ELSIF NEW.revoked_at IS NOT NULL AND OLD.revoked_at IS DISTINCT FROM NEW.revoked_at THEN
        UPDATE watch_tower.external_subject_binding SET revoked_at=NEW.revoked_at
        WHERE subject_id=OLD.subject_id AND authority=old_authority AND revoked_at IS NULL;
    ELSIF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS NULL THEN
        UPDATE watch_tower.external_subject_binding SET revoked_at=NULL,confirmed_at=NEW.linked_at
        WHERE subject_id=OLD.subject_id AND authority=old_authority AND revoked_at=OLD.revoked_at;
    END IF;
    RETURN NEW;
END $$;


--
-- Name: sync_plan_actual_occupancy(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.sync_plan_actual_occupancy() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    kind text := TG_ARGV[0];
    old_scope record;
    new_scope record;
BEGIN
    IF TG_OP='INSERT' THEN
        SELECT NULL::text AS subject,NULL::text AS domain,NULL::text AS plan INTO old_scope;
    ELSIF kind='record' THEN
        SELECT OLD.subject_id AS subject,OLD.domain_id AS domain,
               CASE WHEN OLD.deleted_at IS NULL AND OLD.erasure_requested_at IS NULL AND NOT OLD.plan_actual_released
                    THEN OLD.timetable_plan_id END AS plan INTO old_scope;
    ELSE
        SELECT OLD.subject_id AS subject,OLD.domain_id AS domain,OLD.plan_id AS plan INTO old_scope;
    END IF;

    IF TG_OP='DELETE' THEN
        SELECT NULL::text AS subject,NULL::text AS domain,NULL::text AS plan INTO new_scope;
    ELSIF kind='record' THEN
        SELECT NEW.subject_id AS subject,NEW.domain_id AS domain,
               CASE WHEN NEW.deleted_at IS NULL AND NEW.erasure_requested_at IS NULL AND NOT NEW.plan_actual_released
                    THEN NEW.timetable_plan_id END AS plan INTO new_scope;
    ELSE
        SELECT NEW.subject_id AS subject,NEW.domain_id AS domain,NEW.plan_id AS plan INTO new_scope;
    END IF;

    IF old_scope IS NOT DISTINCT FROM new_scope THEN RETURN NULL; END IF;
    IF old_scope.plan IS NOT NULL THEN
        UPDATE watch_tower.timetable_plan_actual_occupancy
           SET record_count=record_count-(kind='record')::integer,
               event_count=event_count-(kind='event')::integer,
               detail_count=detail_count-(kind='detail')::integer
         WHERE (subject_id,domain_id,plan_id)=(old_scope.subject,old_scope.domain,old_scope.plan);
    END IF;
    IF new_scope.plan IS NOT NULL THEN
        PERFORM watch_tower.claim_plan_actual(new_scope.subject,new_scope.domain,new_scope.plan,kind);
    END IF;
    RETURN NULL;
END $$;


--
-- Name: sync_plan_item_actuals(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.sync_plan_item_actuals() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    source_actor text;
    policy jsonb;
BEGIN
    SELECT a.creation_actor,t.plan_item_policy INTO source_actor,policy
    FROM watch_tower.timetable_record_type t
    LEFT JOIN watch_tower.plan_source_adapter a ON a.id=NEW.source_adapter
    WHERE (t.domain_id,t.id)=(NEW.domain_id,NEW.record_type);
    IF policy IS NULL THEN RETURN NEW; END IF;
    INSERT INTO watch_tower.timetable_plan_revision(subject_id,domain_id,plan_id,revision,actor_id,operation,snapshot)
    VALUES (NEW.subject_id,NEW.domain_id,NEW.id,NEW.revision,
            coalesce(nullif(current_setting('watch_tower.plan_actor',true),''),source_actor,'service:watch-tower'),
            CASE WHEN NEW.deleted_at IS NULL THEN 'corrected' ELSE 'deleted' END,to_jsonb(NEW))
    ON CONFLICT (subject_id,domain_id,plan_id,revision) DO UPDATE SET snapshot=excluded.snapshot;
    IF NEW.deleted_at IS NULL AND NEW.occurrence_date IS NOT DISTINCT FROM OLD.occurrence_date
       AND NOT EXISTS (
           SELECT FROM jsonb_array_elements_text(coalesce(policy->'preserve_if_unchanged','["targets","response_window"]'::jsonb)) field(name)
           WHERE NEW.payload->field.name IS DISTINCT FROM OLD.payload->field.name
       ) THEN
        UPDATE watch_tower.timetable_plan_item_actual SET plan_revision=NEW.revision
        WHERE (subject_id,domain_id,plan_id,plan_revision)=(NEW.subject_id,NEW.domain_id,NEW.id,OLD.revision);
    ELSE
        DELETE FROM watch_tower.timetable_plan_item_actual
        WHERE (subject_id,domain_id,plan_id)=(NEW.subject_id,NEW.domain_id,NEW.id);
    END IF;
    RETURN NEW;
END $$;


--
-- Name: timeline_records(text, text, timestamp with time zone, timestamp with time zone, boolean, integer); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.timeline_records(p_subject text, p_domain text, p_start timestamp with time zone, p_end timestamp with time zone, p_enforce_retention boolean, p_limit integer) RETURNS TABLE(record_row watch_tower.record, reported_sources text[], reported_source_ids text[], overlap_candidates jsonb, reviewed_duplicates jsonb)
    LANGUAGE sql STABLE
    AS $$
    SELECT * FROM watch_tower.timeline_records(
        p_subject,p_domain,p_start,p_end,p_enforce_retention,p_limit,NULL,NULL,true);
$$;


--
-- Name: timeline_records(text, text, timestamp with time zone, timestamp with time zone, boolean, integer, text, text, boolean); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.timeline_records(p_subject text, p_domain text, p_start timestamp with time zone, p_end timestamp with time zone, p_enforce_retention boolean, p_limit integer, p_include_type text, p_exclude_type text, p_with_provenance boolean) RETURNS TABLE(record_row watch_tower.record, reported_sources text[], reported_source_ids text[], overlap_candidates jsonb, reviewed_duplicates jsonb)
    LANGUAGE sql STABLE
    AS $$
    WITH eligible AS MATERIALIZED (
        SELECT ROW(r.*)::watch_tower.record AS record_row,r.id,r.revision,r.occurred_at,r.source,r.source_record_id,
               r.record_type,r.started_at,r.ended_at,t.deduplicate_interval,
               CASE WHEN jsonb_typeof(r.payload->t.source_quality_field)='number'
                    THEN (r.payload->>t.source_quality_field)::numeric END AS source_quality,
               CASE WHEN r.payload->t.source_equivalence_field IS NOT NULL
                         AND r.payload->t.source_equivalence_field<>'null'::jsonb
                    THEN jsonb_build_array(r.record_type,'source_group',r.payload->t.source_equivalence_field)
                    WHEN t.deduplicate_interval AND r.source_record_id IS NOT NULL
                         AND r.started_at IS NOT NULL AND r.ended_at IS NOT NULL
                    THEN jsonb_build_array(r.record_type,r.started_at,r.ended_at)
                    ELSE jsonb_build_array(r.id) END AS identity_key
          FROM watch_tower.readable_record r LEFT JOIN watch_tower.timetable_record_type t
            ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
         WHERE (r.subject_id,r.domain_id)=(p_subject,p_domain)
           AND (p_include_type IS NULL OR r.record_type=p_include_type)
           AND (p_exclude_type IS NULL OR r.record_type<>p_exclude_type)
           AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
           AND r.occurred_at>=p_start AND r.occurred_at<p_end
           AND (NOT p_enforce_retention OR watch_tower.retention_allows(r.occurred_at,t.retention))
    ), current_reviews AS MATERIALIZED (
        SELECT DISTINCT ON (least(a.id,b.id),greatest(a.id,b.id)) v.*
          FROM watch_tower.record_overlap_review v
          JOIN watch_tower.readable_record a ON (a.subject_id,a.domain_id,a.id,a.revision)=
               (v.subject_id,v.domain_id,v.canonical_record_id,v.canonical_revision)
          JOIN watch_tower.readable_record b ON (b.subject_id,b.domain_id,b.id,b.revision)=
               (v.subject_id,v.domain_id,v.candidate_record_id,v.candidate_revision)
          JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(a.domain_id,a.record_type)
         WHERE (v.subject_id,v.domain_id)=(p_subject,p_domain)
           AND a.deleted_at IS NULL AND b.deleted_at IS NULL
           AND a.erasure_requested_at IS NULL AND b.erasure_requested_at IS NULL
           AND (EXISTS(SELECT FROM eligible e WHERE e.id=a.id)
                OR EXISTS(SELECT FROM eligible e WHERE e.id=b.id))
           AND (NOT p_enforce_retention OR watch_tower.retention_allows(least(a.occurred_at,b.occurred_at),t.retention))
         ORDER BY least(a.id,b.id),greatest(a.id,b.id),v.review_id DESC
    ), source_groups AS (
        SELECT identity_key,array_agg(source ORDER BY source,source_record_id,id) AS sources,
               array_agg(source_record_id ORDER BY source,source_record_id,id) AS source_ids
          FROM eligible WHERE p_with_provenance GROUP BY identity_key
    ), ranked AS (
        SELECT e.*,row_number() OVER (PARTITION BY e.identity_key ORDER BY
                   EXISTS(SELECT FROM current_reviews v WHERE v.canonical_record_id=e.id
                          AND v.decision='duplicate') DESC,
                   e.source_quality DESC NULLS LAST,coalesce(priority.priority,50),e.source,e.id) AS rank
          FROM eligible e LEFT JOIN watch_tower.record_source_priority priority
            ON priority.source_prefix=split_part(e.source,':',1)
    ), visible AS MATERIALIZED (
        SELECT r.* FROM ranked r
         WHERE r.rank=1 AND NOT EXISTS (
             SELECT FROM current_reviews v JOIN eligible canonical ON canonical.id=v.canonical_record_id
              WHERE v.candidate_record_id=r.id AND v.decision='duplicate')
         ORDER BY r.occurred_at,r.id LIMIT p_limit
    )
    SELECT r.record_row,g.sources,g.source_ids,coalesce(candidates.items,'[]'::jsonb),
           coalesce(duplicates.items,'[]'::jsonb)
      FROM visible r LEFT JOIN source_groups g USING(identity_key)
      LEFT JOIN LATERAL (
        SELECT jsonb_agg(jsonb_build_object(
                 'record_id',other.id,'source',other.source,'source_record_id',other.source_record_id,
                 'started_at',other.started_at,'ended_at',other.ended_at,
                 'overlap_seconds',other.overlap_seconds,'shorter_interval_overlap_ratio',other.overlap_ratio,
                 'review',CASE WHEN v.review_id IS NOT NULL THEN jsonb_build_object(
                     'decision',v.decision,'actor_identity',v.actor_identity,'reviewed_at',v.reviewed_at) END
               ) ORDER BY other.overlap_seconds DESC,other.id) AS items
          FROM (
            SELECT candidate.*,
                   floor(extract(epoch FROM least(r.ended_at,candidate.ended_at)-
                                             greatest(r.started_at,candidate.started_at)))::bigint AS overlap_seconds,
                   round(extract(epoch FROM least(r.ended_at,candidate.ended_at)-
                                             greatest(r.started_at,candidate.started_at))
                         / nullif(least(extract(epoch FROM r.ended_at-r.started_at),
                                        extract(epoch FROM candidate.ended_at-candidate.started_at)),0),3) AS overlap_ratio
              FROM watch_tower.readable_record candidate JOIN watch_tower.timetable_record_type t
                ON (t.domain_id,t.id)=(candidate.domain_id,candidate.record_type)
             WHERE p_with_provenance AND (candidate.subject_id,candidate.domain_id,candidate.record_type)=(p_subject,p_domain,r.record_type)
               AND watch_tower.record_overlap_candidate(r.record_row,ROW(candidate.*)::watch_tower.record,
                   r.deduplicate_interval,t.retention,p_enforce_retention)
             ORDER BY overlap_seconds DESC,candidate.id LIMIT 5
          ) other LEFT JOIN current_reviews v
            ON least(v.canonical_record_id,v.candidate_record_id)=least(r.id,other.id)
           AND greatest(v.canonical_record_id,v.candidate_record_id)=greatest(r.id,other.id)
      ) candidates ON true
      LEFT JOIN LATERAL (
        SELECT jsonb_agg(jsonb_build_object(
                 'record_id',other.id,'source',other.source,'source_record_id',other.source_record_id,
                 'revision',other.revision,'reviewed_at',v.reviewed_at,'reviewer',v.actor_identity
               ) ORDER BY other.id) AS items
          FROM current_reviews v JOIN watch_tower.readable_record other
            ON (other.subject_id,other.domain_id,other.id)=(v.subject_id,v.domain_id,v.candidate_record_id)
         WHERE p_with_provenance AND v.canonical_record_id=r.id AND v.decision='duplicate'
      ) duplicates ON true
     ORDER BY r.occurred_at,r.id;
$$;


--
-- Name: validate_event_plan_response(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.validate_event_plan_response() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM watch_tower.check_plan_actual_time(
        NEW.subject_id,NEW.domain_id,NEW.plan_id,NEW.record_type,NEW.occurred_at);
    IF TG_OP='INSERT' THEN
        PERFORM watch_tower.release_expired_plan_actuals(NEW.subject_id,NEW.domain_id,NEW.plan_id);
    END IF;
    RETURN NEW;
END $$;


--
--
-- Name: validate_plan_response_window(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.validate_plan_response_window() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    response_window tstzrange;
    confirm_once boolean;
    item_policy jsonb;
BEGIN
    SELECT t.confirm_once_per_plan,t.plan_item_policy INTO confirm_once,item_policy
    FROM watch_tower.timetable_record_type t WHERE (t.domain_id,t.id)=(NEW.domain_id,NEW.record_type);
    IF TG_OP='INSERT' OR NEW.payload->'response_window' IS DISTINCT FROM OLD.payload->'response_window' THEN
        response_window := watch_tower.plan_response_window(NEW.payload);
        IF response_window IS NULL AND confirm_once THEN
            RAISE check_violation USING MESSAGE='plan response window is required';
        END IF;
    END IF;
    IF item_policy IS NOT NULL
       AND (NEW.payload ? 'targets' OR NOT coalesce((item_policy->>'optional_targets')::boolean,false))
       AND (
          CASE WHEN jsonb_typeof(NEW.payload->'targets')='array'
               THEN jsonb_array_length(NEW.payload->'targets') NOT BETWEEN 1 AND 30
               ELSE true END
          OR EXISTS (SELECT FROM jsonb_array_elements(
              CASE WHEN jsonb_typeof(NEW.payload->'targets')='array' THEN NEW.payload->'targets' ELSE '[]'::jsonb END
          ) AS targets(value) WHERE jsonb_typeof(value)<>'object')
       ) THEN RAISE check_violation USING MESSAGE='plan targets must contain 1 to 30 objects'; END IF;
    RETURN NEW;
END $$;


--
-- Name: validate_record_plan_response(); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.validate_record_plan_response() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    required boolean;
    responses text[];
    linked_revision bigint;
BEGIN
    IF NEW.deleted_at IS NOT NULL OR NEW.erasure_requested_at IS NOT NULL THEN RETURN NEW; END IF;
    -- Existing wire adapters can detach links during physical plan removal.
    IF TG_OP='UPDATE' AND OLD.deleted_at IS NULL AND OLD.erasure_requested_at IS NULL AND
       (NEW.timetable_plan_id IS NULL OR NEW.timetable_plan_id IS NOT DISTINCT FROM OLD.timetable_plan_id) AND
       (NEW.subject_id,NEW.domain_id,NEW.record_type,NEW.occurred_at,NEW.payload)
           IS NOT DISTINCT FROM
       (OLD.subject_id,OLD.domain_id,OLD.record_type,OLD.occurred_at,OLD.payload)
    THEN RETURN NEW; END IF;

    SELECT requires_plan,allowed_responses INTO required,responses
    FROM watch_tower.timetable_record_type
    WHERE (domain_id,id)=(NEW.domain_id,NEW.record_type) FOR SHARE;
    IF required AND NEW.timetable_plan_id IS NULL THEN
        RAISE check_violation USING MESSAGE='this record type requires a Timetable plan';
    END IF;
    IF responses IS NOT NULL AND (
        jsonb_typeof(NEW.payload->'response') IS DISTINCT FROM 'string'
        OR NOT (NEW.payload->>'response'=ANY(responses))
    ) THEN RAISE check_violation USING MESSAGE='unsupported record response'; END IF;

    IF NEW.timetable_plan_id IS NULL THEN RETURN NEW; END IF;
    linked_revision := watch_tower.check_plan_actual_time(
        NEW.subject_id,NEW.domain_id,NEW.timetable_plan_id,NEW.record_type,NEW.occurred_at);
    IF TG_OP='INSERT' OR NEW.timetable_plan_id IS DISTINCT FROM OLD.timetable_plan_id THEN
        PERFORM watch_tower.release_expired_plan_actuals(NEW.subject_id,NEW.domain_id,NEW.timetable_plan_id);
        NEW.plan_actual_released := false;
        NEW.plan_revision := linked_revision;
    END IF;
    RETURN NEW;
END $$;


--
-- Name: withdraw_record_source_snapshot(text, text, text, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.withdraw_record_source_snapshot(p_subject text, p_domain text, p_record text, p_actor text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE current_revision bigint;
BEGIN
    SELECT r.revision INTO current_revision FROM watch_tower.record r
    WHERE (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,p_record)
      AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
    FOR UPDATE;
    IF FOUND THEN
        PERFORM watch_tower.apply_record_change(
            p_subject,p_domain,p_record,current_revision,NULL,NULL,NULL,NULL,true,p_actor
        );
    END IF;
END $$;


--
-- Name: write_record_source_snapshot(text, text, text, text, timestamp with time zone, timestamp with time zone, timestamp with time zone, text, text, text, jsonb, text); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.write_record_source_snapshot(p_subject text, p_domain text, p_id text, p_kind text, p_time timestamp with time zone, p_start timestamp with time zone, p_end timestamp with time zone, p_source text, p_source_record_id text, p_key text, p_payload jsonb, p_actor text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE saved watch_tower.record;
BEGIN
    INSERT INTO watch_tower.record AS r
        (id,subject_id,domain_id,record_type,occurred_at,started_at,ended_at,
         source,source_record_id,idempotency_key,payload)
    VALUES (p_id,p_subject,p_domain,p_kind,p_time,p_start,p_end,p_source,p_source_record_id,p_key,p_payload)
    ON CONFLICT(subject_id,domain_id,id) DO UPDATE SET
        record_type=excluded.record_type,occurred_at=excluded.occurred_at,
        started_at=excluded.started_at,ended_at=excluded.ended_at,source=excluded.source,
        source_record_id=excluded.source_record_id,payload=excluded.payload,
        revision=r.revision+1,deleted_at=NULL,updated_at=now()
    WHERE r.erasure_requested_at IS NULL AND
          (r.record_type,r.occurred_at,r.started_at,r.ended_at,r.payload,r.deleted_at)
       IS DISTINCT FROM (excluded.record_type,excluded.occurred_at,excluded.started_at,
                         excluded.ended_at,excluded.payload,excluded.deleted_at)
    RETURNING r.* INTO saved;

    IF FOUND THEN
        PERFORM watch_tower.append_record_revision(saved,p_actor,
            CASE WHEN saved.revision=1 THEN 'created' ELSE 'corrected' END);
    END IF;
END $$;


--
-- Name: write_series_samples(text, text, text, text, jsonb, jsonb); Type: FUNCTION; Schema: watch_tower; Owner: -
--

CREATE FUNCTION watch_tower.write_series_samples(p_subject text, p_domain text, p_kind text, p_source text, p_samples jsonb, p_provenance jsonb) RETURNS bigint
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
    PERFORM pg_advisory_xact_lock(hashtextextended(
        jsonb_build_array('sample-series',p_subject,p_domain,p_kind,p_source)::text,0));
    SELECT * INTO STRICT profile FROM watch_tower.series_profile
     WHERE (domain_id,kind)=(p_domain,p_kind) FOR SHARE;
    IF (profile.write_adapter IS NULL) <> (p_provenance IS NULL) THEN
        RAISE check_violation USING MESSAGE='use the connector that owns this series';
    END IF;
    IF EXISTS (
        SELECT FROM jsonb_to_recordset(p_samples) AS s(occurred_at timestamptz)
        WHERE NOT watch_tower.ingestion_time_allows(s.occurred_at,s.occurred_at,profile.retention)
    ) THEN
        RAISE check_violation USING MESSAGE='sample timestamps are outside the ingestion window';
    END IF;
    IF NOT watch_tower.series_source_write_allowed(p_subject,p_domain,p_kind,p_source,p_provenance) THEN
        RETURN 0;
    END IF;
    IF p_provenance IS NOT NULL THEN
        binding := watch_tower.series_source_binding(p_subject,p_domain,p_kind,p_provenance);
        IF binding IS NOT NULL THEN
            PERFORM FROM watch_tower.source_connection c
            WHERE (c.subject_id,c.connection_type,c.connection_key)=
                  (binding.subject_id,binding.connection_type,binding.connection_key) FOR KEY SHARE;
            IF NOT FOUND THEN
                RAISE foreign_key_violation USING MESSAGE='series source connection is not registered';
            END IF;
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
        (subject_id,domain_id,kind,source_id,occurred_at,sample_key,value,provenance)
    SELECT p_subject,p_domain,p_kind,p_source,s.occurred_at,s.sample_key,s.value,p_provenance
      FROM jsonb_to_recordset(p_samples) AS s(occurred_at timestamptz,sample_key text,value jsonb)
    ON CONFLICT(subject_id,domain_id,kind,source_id,occurred_at,sample_key) DO UPDATE
        SET value=excluded.value,provenance=excluded.provenance
        WHERE p_provenance IS NOT NULL AND target.value IS DISTINCT FROM excluded.value;
    GET DIAGNOSTICS changed=ROW_COUNT;
    RETURN changed;
END $$;


--
-- Name: series_sample; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
)
PARTITION BY HASH (subject_id);


--
-- Name: state_machine_journal; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.state_machine_journal (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    machine_id text NOT NULL,
    sequence bigint NOT NULL,
    event_id text NOT NULL,
    event_type text NOT NULL,
    event_version integer DEFAULT 1 NOT NULL,
    actor_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL,
    source_ref text,
    correlation_id text,
    causation_id text,
    consent_version text,
    rule_version text,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT state_event_event_version_check CHECK ((event_version > 0)),
    CONSTRAINT state_event_sequence_check CHECK ((sequence > 0))
);


--
-- Name: state_machine_checkpoint; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.state_machine_checkpoint (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    machine_id text NOT NULL,
    sequence bigint NOT NULL,
    state jsonb NOT NULL,
    state_sha256 text NOT NULL,
    definition_version integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT state_snapshot_sequence_check CHECK ((sequence > 0))
);


--
-- Name: external_subject_binding; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.external_subject_binding (
    subject_id text NOT NULL,
    binding_type text NOT NULL,
    authority text NOT NULL,
    external_id text NOT NULL,
    confirmed_by text NOT NULL,
    consent_version bigint,
    confirmed_at timestamp with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp with time zone,
    CONSTRAINT external_subject_binding_check CHECK (((binding_type <> ''::text) AND (authority <> ''::text) AND (external_id <> ''::text))),
    CONSTRAINT external_subject_binding_consent_version_check CHECK ((consent_version > 0))
);


--
-- Name: identity_binding_policy; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.identity_binding_policy (
    binding_type text PRIMARY KEY,
    required_client_id text,
    excluded_client_id text,
    max_external_id_bytes integer NOT NULL DEFAULT 160 CHECK (max_external_id_bytes BETWEEN 1 AND 255),
    external_id_pattern text
);

--
-- Name: identity_link; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.identity_link (
    issuer text NOT NULL,
    client_id text NOT NULL,
    external_subject text NOT NULL,
    subject_id text NOT NULL,
    linked_at timestamp with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp with time zone
);


--
-- Name: subject; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.subject (
    id text NOT NULL,
    timezone text NOT NULL,
    lifecycle_state text DEFAULT 'active'::text NOT NULL,
    CONSTRAINT subject_lifecycle_state_check CHECK ((lifecycle_state = ANY (ARRAY['active'::text, 'erasing'::text])))
);


--
-- Name: active_identity_accounts; Type: VIEW; Schema: watch_tower; Owner: -
--

CREATE VIEW watch_tower.active_identity_accounts AS
 SELECT l.issuer,
    l.client_id,
    l.external_subject,
    l.subject_id,
    b.binding_type,
    b.external_id
   FROM ((watch_tower.identity_link l
     JOIN watch_tower.subject s ON (((s.id = l.subject_id) AND (s.lifecycle_state = 'active'::text))))
     JOIN watch_tower.external_subject_binding b ON (((b.subject_id = l.subject_id) AND (b.revoked_at IS NULL) AND (b.authority = watch_tower.identity_link_authority(l.issuer, l.client_id, l.external_subject)))))
  WHERE (l.revoked_at IS NULL);


--
-- Name: record_revision; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_revision (
    subject_id text NOT NULL,
    record_id text NOT NULL,
    revision bigint NOT NULL,
    changed_at timestamp with time zone DEFAULT now() NOT NULL,
    actor_id text NOT NULL,
    operation text NOT NULL,
    snapshot jsonb NOT NULL,
    domain_id text NOT NULL,
    CONSTRAINT record_revision_operation_check CHECK (operation IN ('created', 'corrected', 'deleted'))
);


--
-- Name: erased_subject; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.erased_subject (
    subject_hash text NOT NULL,
    erased_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT erased_subject_subject_hash_check CHECK ((subject_hash ~ '^[0-9a-f]{64}$'::text))
);


--
-- Name: followup_request; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.followup_request (
    id bigint NOT NULL,
    idempotency_key text NOT NULL,
    subject_id text NOT NULL,
    adapter_id text NOT NULL,
    record_id text NOT NULL,
    reason_code text NOT NULL,
    role text NOT NULL,
    urgency text NOT NULL,
    assignees jsonb DEFAULT '[]'::jsonb NOT NULL,
    dispatch_state text DEFAULT 'pending'::text NOT NULL,
    lease_owner text,
    lease_until timestamp with time zone,
    assigned_actor text,
    workflow_id text,
    workflow_run_id text,
    task_key text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    dispatched_at timestamp with time zone,
    workflow_finished_at timestamp with time zone,
    record_revision bigint DEFAULT 1 NOT NULL,
    workflow_deadline_at timestamp with time zone,
    workflow_deadline_alerted_at timestamp with time zone,
    superseded_by_revision bigint,
    cancellation_requested_at timestamp with time zone,
    cancellation_acknowledged_at timestamp with time zone,
    cancellation_outcome text,
    cancellation_reason text,
    workflow_heartbeat_deadline_at timestamp with time zone,
    workflow_heartbeat_alerted_at timestamp with time zone,
    rule_decision_id text,
    rule_id text,
    rule_version text,
    domain_id text NOT NULL,
    CONSTRAINT followup_cancellation_ack_check CHECK ((((cancellation_acknowledged_at IS NULL) AND (cancellation_outcome IS NULL)) OR ((cancellation_requested_at IS NOT NULL) AND (cancellation_acknowledged_at IS NOT NULL) AND (cancellation_outcome IS NOT NULL)))),
    CONSTRAINT followup_cancellation_outcome_check CHECK (((cancellation_outcome IS NULL) OR (cancellation_outcome = ANY (ARRAY['cancelled'::text, 'completed_without_effect'::text, 'compensation_required'::text, 'compensation_completed'::text])))),
    CONSTRAINT followup_cancellation_reason_check CHECK (((cancellation_reason IS NULL) OR (cancellation_reason = ANY (ARRAY['record_corrected'::text, 'record_erased'::text, 'rule_version_superseded'::text, 'consent_revoked'::text, 'state_input_invalidated'::text])))),
    CONSTRAINT followup_request_assignees_check CHECK ((jsonb_typeof(assignees) = 'array'::text)),
    CONSTRAINT followup_request_dispatch_state_check CHECK ((dispatch_state = ANY (ARRAY['pending'::text, 'dispatching'::text, 'dispatched'::text, 'finished'::text, 'cancelled'::text]))),
    CONSTRAINT followup_request_record_revision_check CHECK ((record_revision > 0)),
    CONSTRAINT followup_request_urgency_check CHECK ((urgency = ANY (ARRAY['routine'::text, 'soon'::text, 'urgent'::text]))),
    CONSTRAINT followup_superseded_revision_check CHECK (((superseded_by_revision IS NULL) OR (superseded_by_revision > record_revision)))
);


--
-- Name: followup_request_id_seq; Type: SEQUENCE; Schema: watch_tower; Owner: -
--

ALTER TABLE watch_tower.followup_request ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME watch_tower.followup_request_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: followup_role; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.followup_role (
    domain_id text NOT NULL,
    role text NOT NULL,
    registered_by text,
    recipient_binding_types text[] NOT NULL DEFAULT '{}',
    CONSTRAINT followup_role_domain_id_check CHECK (domain_id ~ '^[a-z0-9_-]{1,64}$'),
    CONSTRAINT followup_role_role_check CHECK ((role ~ '^[a-z0-9_]{1,64}$'::text)),
    CONSTRAINT followup_role_recipient_count_check CHECK (cardinality(recipient_binding_types) <= 8)
);


--
-- Name: goal_period_evaluation; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.goal_period_evaluation (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    habit_id text NOT NULL,
    period_start date NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    missed boolean NOT NULL,
    consent_client_id text NOT NULL,
    consent_version bigint NOT NULL,
    consent_read_grant text,
    consent_write_grant text,
    CONSTRAINT goal_period_evaluation_consent_version_check CHECK ((consent_version > 0)),
    CONSTRAINT goal_period_evaluation_revision_check CHECK ((revision > 0))
);


--
-- Name: habit_checkin; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.habit_checkin (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    habit_id text NOT NULL,
    local_date date NOT NULL,
    status text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT habit_checkin_status_check CHECK ((status = ANY (ARRAY['completed'::text, 'skipped'::text])))
);


--
-- Name: ingest_event; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.ingest_event (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    schema_version integer NOT NULL,
    source_id text NOT NULL,
    event_key text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    payload jsonb NOT NULL,
    received_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: ingest_event_key; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.ingest_event_key (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    event_key text NOT NULL,
    schema_version integer NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    payload_hash bytea NOT NULL,
    requested_plan_id text,
    persisted boolean NOT NULL DEFAULT true,
    storage_failed_at timestamp with time zone,
    CHECK (NOT persisted OR storage_failed_at IS NULL)
);

CREATE TABLE watch_tower.ingest_event_failure (
    stream_sequence bigint NOT NULL,
    published_at timestamptz NOT NULL,
    subject_id text,
    domain_id text,
    kind text,
    reason_code text NOT NULL,
    sqlstate text,
    attempts bigint NOT NULL,
    advisory_id text UNIQUE,
    failed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stream_sequence,published_at)
);

CREATE INDEX ingest_event_failure_time ON watch_tower.ingest_event_failure(failed_at);
CREATE INDEX ingest_event_failure_subject ON watch_tower.ingest_event_failure(subject_id);

--
-- Name: ingest_source; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.ingest_source (
    token_hash bytea NOT NULL,
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    source_id text NOT NULL,
    allowed_kinds text[] NOT NULL,
    allowed_series_kinds text[] DEFAULT '{}'::text[] NOT NULL,
    allowed_record_types text[] DEFAULT '{}'::text[] NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    issuer text,
    issuer_client_id text,
    issuer_subject text,
    write_grant_id text,
    CONSTRAINT ingest_source_delegation_complete CHECK (
        num_nonnulls(issuer,issuer_client_id,issuer_subject,write_grant_id) IN (0,4)
    ),
    CONSTRAINT ingest_source_allowed_kinds_check CHECK ((cardinality(allowed_kinds) + cardinality(allowed_series_kinds) + cardinality(allowed_record_types) BETWEEN 1 AND 100))
);

CREATE FUNCTION watch_tower.ingest_source_active(s watch_tower.ingest_source) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT s.enabled
      AND EXISTS (SELECT FROM watch_tower.subject u WHERE u.id=s.subject_id AND u.lifecycle_state='active')
      AND (s.write_grant_id IS NULL OR (
          EXISTS (SELECT FROM watch_tower.identity_link i
                  WHERE (i.issuer,i.client_id,i.external_subject,i.subject_id)=
                        (s.issuer,s.issuer_client_id,s.issuer_subject,s.subject_id)
                    AND i.revoked_at IS NULL)
          AND EXISTS (SELECT FROM watch_tower.select_domain_consent(
                      s.subject_id,s.issuer_client_id,s.domain_id,'records.write') c
                      WHERE c.grant_id=s.write_grant_id AND watch_tower.consent_is_active(c))
      ))
$$;

CREATE FUNCTION watch_tower.lock_ingest_source(p_hash bytea)
RETURNS SETOF watch_tower.ingest_source LANGUAGE plpgsql AS $$
DECLARE
    s watch_tower.ingest_source;
    owner_id text;
BEGIN
    SELECT src.subject_id INTO owner_id FROM watch_tower.ingest_source src
    WHERE src.token_hash=p_hash AND src.enabled;
    IF NOT FOUND THEN RETURN; END IF;
    PERFORM FROM watch_tower.subject u WHERE u.id=owner_id AND u.lifecycle_state='active' FOR SHARE;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT src.* INTO s FROM watch_tower.ingest_source src
    WHERE src.token_hash=p_hash AND src.subject_id=owner_id AND src.enabled FOR SHARE;
    IF NOT FOUND THEN RETURN; END IF;
    IF s.write_grant_id IS NOT NULL THEN
        PERFORM FROM watch_tower.consent_grant c
        WHERE c.grant_id=(SELECT selected.grant_id FROM watch_tower.select_domain_consent(
              s.subject_id,s.issuer_client_id,s.domain_id,'records.write') selected)
          AND c.grant_id=s.write_grant_id AND watch_tower.consent_is_active(c)
        FOR SHARE;
        IF NOT FOUND THEN RETURN; END IF;
        PERFORM FROM watch_tower.identity_link i
        WHERE (i.issuer,i.client_id,i.external_subject,i.subject_id)=
              (s.issuer,s.issuer_client_id,s.issuer_subject,s.subject_id)
          AND i.revoked_at IS NULL FOR SHARE;
        IF NOT FOUND THEN RETURN; END IF;
    END IF;
    RETURN NEXT s;
END $$;


--
-- Name: ingest_type; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.ingest_type (
    domain_id text NOT NULL,
    kind text NOT NULL,
    schema_version integer NOT NULL,
    schema jsonb NOT NULL,
    unit text NOT NULL,
    retention interval NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    quantity_field text,
    CONSTRAINT ingest_type_retention_check CHECK ((retention > '00:00:00'::interval)),
    CONSTRAINT ingest_type_schema_check CHECK ((jsonb_typeof(schema) = 'object'::text)),
    CONSTRAINT ingest_type_schema_version_check CHECK ((schema_version > 0))
);


--
-- Name: mcp_audit; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.mcp_audit (
    id bigint NOT NULL,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    client_id text NOT NULL,
    operation text NOT NULL,
    tool_name text NOT NULL,
    outcome text DEFAULT 'started'::text NOT NULL,
    actor_id text DEFAULT 'unknown'::text NOT NULL,
    subject_id text,
    authorization_allowed boolean DEFAULT false NOT NULL,
    consent_version bigint,
    CONSTRAINT mcp_audit_outcome_check CHECK ((outcome = ANY (ARRAY['started'::text, 'succeeded'::text, 'failed'::text])))
);


--
-- Name: mcp_audit_id_seq; Type: SEQUENCE; Schema: watch_tower; Owner: -
--

ALTER TABLE watch_tower.mcp_audit ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME watch_tower.mcp_audit_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: plan_response_journal_subscription; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.plan_response_journal_subscription (
    source_adapter text NOT NULL,
    consumer text NOT NULL
);


--
-- Name: plan_source_adapter; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.plan_source_adapter (
    id text NOT NULL,
    creation_actor text,
    response_policy jsonb,
    definition_policy jsonb,
    read_policy jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT plan_source_adapter_definition_policy_check CHECK (((definition_policy IS NULL) OR (jsonb_typeof(definition_policy) = 'object'::text))),
    CONSTRAINT plan_source_adapter_read_policy_check CHECK (((jsonb_typeof(read_policy) = 'object'::text) AND ((read_policy - ARRAY['domain'::text, 'requires_binding'::text, 'owner_binding_type'::text, 'response_field'::text, 'states'::text]) = '{}'::jsonb) AND (COALESCE(jsonb_typeof((read_policy -> 'domain'::text)), 'string'::text) = 'string'::text) AND (COALESCE(jsonb_typeof((read_policy -> 'requires_binding'::text)), 'boolean'::text) = 'boolean'::text) AND (COALESCE(jsonb_typeof((read_policy -> 'owner_binding_type'::text)), 'string'::text) = 'string'::text) AND (COALESCE(jsonb_typeof((read_policy -> 'response_field'::text)), 'string'::text) = 'string'::text) AND (COALESCE(jsonb_typeof((read_policy -> 'states'::text)), 'object'::text) = 'object'::text))),
    CONSTRAINT plan_source_adapter_response_policy_check CHECK (((response_policy IS NULL) OR (jsonb_typeof(response_policy) = 'object'::text)))
);


--
-- Name: plan_source_binding; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.plan_source_binding (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    plan_id text NOT NULL,
    source_adapter text NOT NULL,
    source_key text
);


--
-- Name: plan_source_identity; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.plan_source_identity (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    plan_id text NOT NULL,
    source_adapter text NOT NULL,
    source_owner text NOT NULL,
    request_key text NOT NULL,
    request_sha256 text
);


--
-- Name: readable_record; Type: VIEW; Schema: watch_tower; Owner: -
--

CREATE VIEW watch_tower.readable_record AS
 SELECT id,
    subject_id,
    record_type,
    occurred_at,
    recorded_at,
    scheduled_at,
    started_at,
    ended_at,
    timezone,
    source,
    source_record_id,
    workflow_run_id,
    idempotency_key,
    request_sha256,
    revision,
    payload,
    deleted_at,
    created_at,
    updated_at,
    erasure_requested_at,
    domain_id,
    plan_revision,
    timetable_plan_id,
    plan_actual_released
   FROM watch_tower.record r
  WHERE ((deleted_at IS NULL) AND (erasure_requested_at IS NULL) AND watch_tower.record_source_access_allowed(subject_id, domain_id, id, payload));


--
-- Name: record_change_projection; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_change_projection (
    domain_id text NOT NULL,
    record_type text NOT NULL,
    handler regprocedure NOT NULL
);


--
-- Name: record_disposal_subscription; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_disposal_subscription (
    consumer text NOT NULL,
    domain_filter text DEFAULT ''::text NOT NULL,
    record_type_filter text DEFAULT ''::text NOT NULL,
    CONSTRAINT record_disposal_subscription_consumer_check CHECK ((btrim(consumer) <> ''::text))
);


--
-- Name: record_erasure_tombstone; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_erasure_tombstone (
    record_hash text NOT NULL,
    subject_hash text,
    erased_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT erased_personal_record_record_hash_check CHECK ((record_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT erased_personal_record_subject_hash_check CHECK (((subject_hash IS NULL) OR (subject_hash ~ '^[0-9a-f]{64}$'::text)))
);


--
-- Name: record_followup; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_followup (
    idempotency_key text NOT NULL,
    client_id text NOT NULL,
    read_grant text NOT NULL,
    write_grant text NOT NULL
);


--
-- Name: record_journal_delivery; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_journal_delivery (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text NOT NULL,
    revision bigint NOT NULL,
    operation text NOT NULL,
    consumer text NOT NULL
);


--
-- Name: record_journal_subscription; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_journal_subscription (
    domain_id text NOT NULL,
    record_type text NOT NULL,
    operation text NOT NULL,
    consumer text NOT NULL,
    CONSTRAINT record_journal_subscription_operation_check CHECK ((operation = ANY (ARRAY['created'::text, 'corrected'::text, 'deleted'::text, 'confirmed'::text])))
);


--
-- Name: record_lifecycle_consumer; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_lifecycle_consumer (
    id text NOT NULL,
    journal_handler regprocedure,
    capture_handler regprocedure,
    redact_handler regprocedure,
    CONSTRAINT record_lifecycle_consumer_check CHECK (((capture_handler IS NULL) = (redact_handler IS NULL))),
    CONSTRAINT record_lifecycle_consumer_id_check CHECK ((btrim(id) <> ''::text))
);


--
-- Name: record_overlap_review; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_overlap_review (
    review_id bigint NOT NULL,
    subject_id text NOT NULL,
    idempotency_key text NOT NULL,
    canonical_record_id text NOT NULL,
    canonical_revision bigint NOT NULL,
    candidate_record_id text NOT NULL,
    candidate_revision bigint NOT NULL,
    decision text NOT NULL,
    actor_identity text NOT NULL,
    reviewed_at timestamp with time zone DEFAULT now() NOT NULL,
    domain_id text NOT NULL,
    CONSTRAINT record_overlap_review_candidate_revision_check CHECK ((candidate_revision > 0)),
    CONSTRAINT record_overlap_review_canonical_revision_check CHECK ((canonical_revision > 0)),
    CONSTRAINT record_overlap_review_check CHECK ((canonical_record_id <> candidate_record_id)),
    CONSTRAINT record_overlap_review_decision_check CHECK ((decision = ANY (ARRAY['duplicate'::text, 'distinct'::text])))
);


--
-- Name: record_overlap_review_review_id_seq; Type: SEQUENCE; Schema: watch_tower; Owner: -
--

CREATE SEQUENCE watch_tower.record_overlap_review_review_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: record_overlap_review_review_id_seq; Type: SEQUENCE OWNED BY; Schema: watch_tower; Owner: -
--

ALTER SEQUENCE watch_tower.record_overlap_review_review_id_seq OWNED BY watch_tower.record_overlap_review.review_id;


--
-- Name: record_retention_hold; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_retention_hold (
    subject_id text NOT NULL,
    record_id text NOT NULL,
    authority_reference text NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone,
    released_at timestamp with time zone,
    domain_id text NOT NULL,
    CONSTRAINT record_retention_hold_authority_reference_check CHECK ((length(TRIM(BOTH FROM authority_reference)) > 0)),
    CONSTRAINT record_retention_hold_created_by_check CHECK ((length(TRIM(BOTH FROM created_by)) > 0))
);


--
-- Name: record_rule_queue; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_rule_queue (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text NOT NULL,
    revision bigint NOT NULL,
    enqueued_at timestamp with time zone DEFAULT now() NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    attempts integer DEFAULT 0 NOT NULL
);


--
-- Name: record_source_access_policy; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_source_access_policy (
    domain_filter text DEFAULT ''::text NOT NULL,
    record_id_prefix text NOT NULL,
    read_check regprocedure NOT NULL,
    lock_check regprocedure NOT NULL,
    lock_group_field text,
    disposal_lock regprocedure,
    erasure_identity regprocedure,
    dispose_source regprocedure,
    connector_owned boolean DEFAULT false NOT NULL,
    CONSTRAINT record_source_access_policy_record_id_prefix_check CHECK ((record_id_prefix <> ''::text))
);


--
-- Name: record_source_erasure_identity; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_source_erasure_identity (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text NOT NULL,
    identity_hash text NOT NULL,
    client_submitted boolean DEFAULT false NOT NULL,
    registered_source_id text
);


--
-- Name: record_source_priority; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_source_priority (
    source_prefix text NOT NULL,
    priority integer NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: record_source_priority_audit; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.record_source_priority_audit (
    audit_id bigint NOT NULL,
    source_prefix text NOT NULL,
    previous_priority integer,
    new_priority integer NOT NULL,
    actor_identity text NOT NULL,
    changed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT record_source_priority_audit_new_priority_check CHECK (((new_priority >= '-1000'::integer) AND (new_priority <= 1000)))
);


--
-- Name: record_source_priority_audit_audit_id_seq; Type: SEQUENCE; Schema: watch_tower; Owner: -
--

CREATE SEQUENCE watch_tower.record_source_priority_audit_audit_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: record_source_priority_audit_audit_id_seq; Type: SEQUENCE OWNED BY; Schema: watch_tower; Owner: -
--

ALTER SEQUENCE watch_tower.record_source_priority_audit_audit_id_seq OWNED BY watch_tower.record_source_priority_audit.audit_id;


--
-- Name: recurring_action; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.recurring_action (
    subject_id text NOT NULL,
    id text NOT NULL,
    domain_id text NOT NULL,
    title text NOT NULL,
    goal_rule_id text NOT NULL,
    cadence text NOT NULL,
    target_value integer NOT NULL,
    timezone text NOT NULL,
    starts_on date NOT NULL,
    cel_filter text,
    schedule jsonb,
    revision bigint DEFAULT 1 NOT NULL,
    deleted_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    followup_role text,
    CONSTRAINT recurring_action_cel_filter_check CHECK (octet_length(cel_filter) BETWEEN 1 AND 2048),
    CONSTRAINT recurring_action_timezone_check CHECK (length(timezone) BETWEEN 1 AND 64),
    CONSTRAINT recurring_action_cadence_check CHECK ((cadence = ANY (ARRAY['daily'::text, 'weekly'::text]))),
    CONSTRAINT recurring_action_revision_check CHECK ((revision > 0)),
    CONSTRAINT recurring_action_schedule_check CHECK (((schedule IS NULL) OR ((jsonb_typeof(schedule) = 'object'::text) AND (schedule ? 'local_time'::text) AND ((schedule ->> 'local_time'::text) ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$'::text) AND ((NOT (schedule ? 'weekdays'::text)) OR ((jsonb_typeof((schedule -> 'weekdays'::text)) = 'array'::text) AND ((jsonb_array_length((schedule -> 'weekdays'::text)) >= 1) AND (jsonb_array_length((schedule -> 'weekdays'::text)) <= 7)))) AND ((NOT (schedule ? 'payload'::text)) OR (jsonb_typeof((schedule -> 'payload'::text)) = 'object'::text))))),
    CONSTRAINT recurring_action_target_value_check CHECK (((target_value > 0) AND (target_value <= 1000000))),
    CONSTRAINT recurring_action_title_check CHECK (((length(TRIM(BOTH FROM title)) >= 1) AND (length(TRIM(BOTH FROM title)) <= 120)))
);


--
-- Name: rule_decision_result; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.rule_decision_result (
    decision_id text NOT NULL,
    subject_id text NOT NULL,
    record_id text NOT NULL,
    record_revision bigint NOT NULL,
    rule_id text NOT NULL,
    rule_version text NOT NULL,
    model_sha256 text NOT NULL,
    engine_version text NOT NULL,
    input_sha256 text NOT NULL,
    result jsonb NOT NULL,
    status text NOT NULL,
    evaluated_at timestamp with time zone DEFAULT now() NOT NULL,
    domain_id text NOT NULL,
    CONSTRAINT rule_decision_result_input_sha256_check CHECK ((input_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT rule_decision_result_model_sha256_check CHECK ((model_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT rule_decision_result_status_check CHECK ((status = ANY (ARRAY['active'::text, 'superseded'::text, 'redacted'::text])))
);


--
-- Name: rule_evaluation_queue; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.rule_evaluation_queue (
    id bigint NOT NULL,
    subject_id text NOT NULL,
    record_id text NOT NULL,
    record_revision bigint NOT NULL,
    rule_id text NOT NULL,
    rule_version text NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    lease_until timestamp with time zone,
    last_error_code text,
    failure_reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    domain_id text NOT NULL,
    CONSTRAINT rule_evaluation_queue_record_revision_check CHECK ((record_revision > 0)),
    CONSTRAINT rule_evaluation_queue_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'claimed'::text, 'completed'::text, 'superseded'::text, 'failed'::text])))
);


--
-- Name: rule_evaluation_queue_id_seq; Type: SEQUENCE; Schema: watch_tower; Owner: -
--

CREATE SEQUENCE watch_tower.rule_evaluation_queue_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rule_evaluation_queue_id_seq; Type: SEQUENCE OWNED BY; Schema: watch_tower; Owner: -
--

ALTER SEQUENCE watch_tower.rule_evaluation_queue_id_seq OWNED BY watch_tower.rule_evaluation_queue.id;


--
-- Name: rule_release; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.rule_release (
    rule_id text NOT NULL,
    version text NOT NULL,
    record_types text[] NOT NULL,
    result_cel text NOT NULL,
    model_sha256 text NOT NULL,
    status text DEFAULT 'draft'::text NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    activated_at timestamp with time zone,
    domain_id text NOT NULL,
    result_consumer text,
    CONSTRAINT rule_release_result_cel_check CHECK (octet_length(result_cel) BETWEEN 1 AND 2048),
    CONSTRAINT rule_release_model_sha256_check CHECK ((model_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT rule_release_record_types_check CHECK ((cardinality(record_types) > 0)),
    CONSTRAINT rule_release_rule_id_check CHECK (((length(rule_id) >= 1) AND (length(rule_id) <= 128))),
    CONSTRAINT rule_release_status_check CHECK ((status = ANY (ARRAY['draft'::text, 'active'::text, 'retired'::text]))),
    CONSTRAINT rule_release_version_check CHECK (((length(version) >= 1) AND (length(version) <= 128)))
);


--
-- Name: rule_release_audit; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.rule_release_audit (
    id bigint NOT NULL,
    rule_id text NOT NULL,
    version text NOT NULL,
    action text NOT NULL,
    actor text NOT NULL,
    model_sha256 text NOT NULL,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    domain_id text NOT NULL,
    CONSTRAINT rule_release_audit_action_check CHECK ((action = ANY (ARRAY['staged'::text, 'activated'::text]))),
    CONSTRAINT rule_release_audit_model_sha256_check CHECK ((model_sha256 ~ '^[0-9a-f]{64}$'::text))
);


--
-- Name: rule_release_audit_id_seq; Type: SEQUENCE; Schema: watch_tower; Owner: -
--

ALTER TABLE watch_tower.rule_release_audit ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME watch_tower.rule_release_audit_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: rule_result_consumer; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.rule_result_consumer (
    id text NOT NULL,
    ready_check regprocedure,
    handler regprocedure NOT NULL,
    CONSTRAINT rule_result_consumer_id_check CHECK ((id <> ''::text))
);


--
-- Name: rule_result_delivery; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.rule_result_delivery (
    decision_id text NOT NULL,
    consumer_id text NOT NULL,
    consumer_reference bigint,
    status text NOT NULL DEFAULT 'delivered' CHECK (status IN ('waiting','delivered','retry','failed')),
    attempts integer NOT NULL DEFAULT 1 CHECK (attempts>=0),
    available_at timestamp with time zone NOT NULL DEFAULT now(),
    last_error_code text,
    failure_reason text,
    failed_at timestamptz,
    CHECK ((status='delivered')=(consumer_reference IS NOT NULL)),
    CHECK ((status IN ('waiting','delivered'))=(last_error_code IS NULL))
);


--
-- Name: schema_migration; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.schema_migration (
    version integer NOT NULL,
    applied_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: series_batch; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_batch (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    request_key text NOT NULL,
    actor_id text NOT NULL,
    fingerprint text NOT NULL,
    sample_count integer NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT series_batch_sample_count_check CHECK ((sample_count > 0))
);


--
-- Name: series_profile; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_profile (
    domain_id text NOT NULL,
    kind text NOT NULL,
    unit text NOT NULL,
    retention interval NOT NULL,
    sample_schema jsonb DEFAULT '{"type": "integer"}'::jsonb NOT NULL,
    write_adapter text,
    CONSTRAINT series_profile_retention_check CHECK ((retention > '00:00:00'::interval)),
    CONSTRAINT series_profile_sample_schema_check CHECK ((jsonb_typeof(sample_schema) = 'object'::text))
);


--
-- Name: series_read; Type: VIEW; Schema: watch_tower; Owner: -
--

CREATE VIEW watch_tower.series_read AS
 SELECT subject_id,
    domain_id,
    kind,
    source_id,
    occurred_at,
    sample_key,
    value,
    provenance
   FROM watch_tower.series_sample s
  WHERE watch_tower.series_source_access_allowed(subject_id, domain_id, kind, source_id, provenance);


--
-- Name: series_sample_0; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample_0 (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
);


--
-- Name: series_sample_1; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample_1 (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
);


--
-- Name: series_sample_2; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample_2 (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
);


--
-- Name: series_sample_3; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample_3 (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
);


--
-- Name: series_sample_4; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample_4 (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
);


--
-- Name: series_sample_5; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample_5 (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
);


--
-- Name: series_sample_6; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample_6 (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
);


--
-- Name: series_sample_7; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_sample_7 (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    sample_key text NOT NULL,
    value jsonb NOT NULL,
    provenance jsonb,
    connection_type text,
    connection_key text,
    CONSTRAINT series_source_connection_pair CHECK (((connection_type IS NULL) = (connection_key IS NULL)))
);


--
-- Name: series_source_connection_policy; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_source_connection_policy (
    domain_id text NOT NULL,
    kind text NOT NULL,
    connection_type text NOT NULL,
    provenance_key text NOT NULL,
    CONSTRAINT series_source_connection_policy_connection_type_check CHECK ((connection_type <> ''::text)),
    CONSTRAINT series_source_connection_policy_provenance_key_check CHECK ((provenance_key <> ''::text))
);


--
-- Name: series_source_policy; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.series_source_policy (
    domain_id text NOT NULL,
    kind text NOT NULL,
    read_check regprocedure NOT NULL,
    change_handler regprocedure,
    write_check regprocedure
);


--
-- Name: state_machine_current; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.state_machine_current (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    machine_id text NOT NULL,
    entity_id text NOT NULL,
    definition_version integer NOT NULL,
    state jsonb NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    definition_owner text DEFAULT ''::text NOT NULL,
    state_sha256 text,
    CONSTRAINT state_machine_current_revision_check CHECK ((revision >= 0))
);


--
-- Name: state_machine_definition; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.state_machine_definition (
    domain_id text NOT NULL,
    machine_id text NOT NULL,
    version integer NOT NULL,
    entity_key_field text NOT NULL,
    initial_state jsonb NOT NULL,
    transitions jsonb NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    registered_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    subject_id text DEFAULT ''::text NOT NULL,
    consent_client_id text,
    consent_read_version bigint,
    consent_write_version bigint,
    consent_read_grant text,
    consent_write_grant text,
    visibility_handler regprocedure,
    CONSTRAINT state_machine_definition_transitions_check CHECK ((jsonb_typeof(transitions) = 'array'::text)),
    CONSTRAINT state_machine_definition_version_check CHECK ((version > 0))
);


--
-- Name: state_rule_followup; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.state_rule_followup (
    idempotency_key text NOT NULL,
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    machine_id text NOT NULL,
    definition_version integer NOT NULL,
    input_kind text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    input_key text NOT NULL,
    record_revision bigint NOT NULL,
    CONSTRAINT state_rule_followup_input_kind_check CHECK ((input_kind = ANY (ARRAY['event'::text, 'record'::text]))),
    CONSTRAINT state_rule_followup_record_revision_check CHECK ((record_revision > 0))
);


--
-- Name: subject_erasure_record_owner; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.subject_erasure_record_owner (
    binding_type text NOT NULL,
    domain_id text NOT NULL,
    record_type_filter text DEFAULT ''::text NOT NULL,
    payload_field text NOT NULL,
    CONSTRAINT subject_erasure_record_owner_binding_type_check CHECK ((binding_type <> ''::text)),
    CONSTRAINT subject_erasure_record_owner_domain_id_check CHECK ((domain_id <> ''::text)),
    CONSTRAINT subject_erasure_record_owner_payload_field_check CHECK ((payload_field <> ''::text))
);


--
-- Name: subject_erasure_schema; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.subject_erasure_schema (
    schema_name text NOT NULL,
    owner_column text,
    owner_binding_type text,
    CONSTRAINT subject_erasure_schema_check CHECK (((owner_column IS NULL) = (owner_binding_type IS NULL))),
    CONSTRAINT subject_erasure_schema_check1 CHECK (((owner_column IS NULL) OR ((owner_column <> ''::text) AND (owner_binding_type <> ''::text)))),
    CONSTRAINT subject_erasure_schema_schema_name_check CHECK ((schema_name <> ''::text))
);


--
-- Name: timetable_goal_rule; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.timetable_goal_rule (
    id text NOT NULL,
    record_type text,
    aggregation text NOT NULL,
    domain_id text NOT NULL,
    ingest_kind text,
    CONSTRAINT timetable_goal_rule_event_aggregation_check CHECK ((((aggregation = 'checkin'::text) AND (record_type IS NULL) AND (ingest_kind IS NULL)) OR ((aggregation = 'event_count'::text) AND (record_type IS NOT NULL) AND (ingest_kind IS NOT NULL)) OR ((aggregation = ANY (ARRAY['count'::text, 'sum'::text, 'plan_completion'::text])) AND (record_type IS NOT NULL) AND (ingest_kind IS NULL)) OR ((aggregation = 'event_sum'::text) AND (record_type IS NOT NULL) AND (ingest_kind IS NOT NULL))))
);


--
-- Name: timetable_plan_actual_occupancy; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.timetable_plan_actual_occupancy (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    plan_id text NOT NULL,
    record_count integer DEFAULT 0 NOT NULL,
    event_count integer DEFAULT 0 NOT NULL,
    detail_count integer DEFAULT 0 NOT NULL,
    CONSTRAINT timetable_plan_actual_occupancy_detail_count_check CHECK ((detail_count >= 0)),
    CONSTRAINT timetable_plan_actual_occupancy_event_count_check CHECK (((event_count >= 0) AND (event_count <= 1))),
    CONSTRAINT timetable_plan_actual_occupancy_record_count_check CHECK (((record_count >= 0) AND (record_count <= 1)))
);


--
-- Name: timetable_plan_event_actual; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.timetable_plan_event_actual (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    plan_id text NOT NULL,
    record_type text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    event_key text NOT NULL,
    occurred_at timestamp with time zone NOT NULL
);


--
-- Name: timetable_plan_item_actual; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.timetable_plan_item_actual (
    item_id text NOT NULL,
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    plan_id text NOT NULL,
    plan_revision bigint NOT NULL,
    target_position integer NOT NULL,
    linked_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT timetable_plan_item_actual_target_position_check CHECK (((target_position >= 1) AND (target_position <= 30)))
);


--
-- Name: timetable_record_type; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.timetable_record_type (
    id text NOT NULL,
    quantity_field text,
    unit text,
    completion_filter jsonb DEFAULT '{}'::jsonb NOT NULL,
    requires_plan boolean DEFAULT false NOT NULL,
    allowed_responses text[],
    domain_id text NOT NULL,
    record_schema jsonb,
    retention interval DEFAULT '10 years'::interval NOT NULL,
    write_adapter text,
    deduplicate_interval boolean DEFAULT false NOT NULL,
    plan_schema jsonb,
    plan_change_policy text DEFAULT 'require_unlinked'::text NOT NULL,
    disposal_policy text DEFAULT 'local'::text NOT NULL,
    confirm_once_per_plan boolean DEFAULT false NOT NULL,
    plan_item_policy jsonb,
    record_change_policy jsonb DEFAULT '{}'::jsonb NOT NULL,
    record_write_policy jsonb DEFAULT '{}'::jsonb NOT NULL,
    item_schema jsonb,
    payload_normalizer regprocedure,
    source_equivalence_field text,
    source_quality_field text,
    CONSTRAINT timetable_record_type_source_quality_check
        CHECK (source_quality_field IS NULL OR source_equivalence_field IS NOT NULL),
    CONSTRAINT timetable_plan_confirmation_responses CHECK (((NOT confirm_once_per_plan) OR (requires_plan AND (allowed_responses IS NOT NULL)))),
    CONSTRAINT timetable_record_type_check CHECK (((quantity_field IS NULL) = (unit IS NULL))),
    CONSTRAINT timetable_record_type_check2 CHECK (((plan_item_policy IS NULL) OR ((jsonb_typeof(plan_item_policy) = 'object'::text) AND (NOT requires_plan)))),
    CONSTRAINT timetable_record_type_completion_filter_check CHECK ((jsonb_typeof(completion_filter) = 'object'::text)),
    CONSTRAINT timetable_record_type_disposal_policy_check CHECK ((disposal_policy = ANY (ARRAY['local'::text, 'provider'::text]))),
    CONSTRAINT timetable_record_type_item_schema_check CHECK (((item_schema IS NULL) OR (jsonb_typeof(item_schema) = 'object'::text))),
    CONSTRAINT timetable_record_type_plan_change_policy_check CHECK ((plan_change_policy = ANY (ARRAY['require_unlinked'::text, 'preserve_linked_window'::text]))),
    CONSTRAINT timetable_record_type_record_change_policy_check CHECK ((jsonb_typeof(record_change_policy) = 'object'::text)),
    CONSTRAINT timetable_record_type_record_write_policy_check CHECK ((jsonb_typeof(record_write_policy) = 'object'::text))
);


--
-- Name: timetable_plan_item_progress; Type: VIEW; Schema: watch_tower; Owner: -
--

CREATE VIEW watch_tower.timetable_plan_item_progress AS
SELECT p.subject_id, p.domain_id, p.id AS plan_id, p.revision,
       CASE WHEN jsonb_typeof(p.payload->'targets')='array'
            THEN jsonb_array_length(p.payload->'targets') ELSE 0 END AS required_count,
       evidence.completed_count, evidence.actuals, 'record_item'::text AS projection_source
FROM watch_tower.timetable_plan p
JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(p.domain_id,p.record_type)
CROSS JOIN LATERAL (
    SELECT count(*) AS completed_count,
           coalesce(jsonb_agg(jsonb_build_object(
               'target_key',link.target_position::text, 'record_id',i.id, 'revision',i.revision,
               'adapter_id','record_item', 'occurred_at_unix',floor(extract(epoch FROM r.occurred_at))::bigint
           ) ORDER BY link.target_position),'[]'::jsonb) AS actuals
    FROM watch_tower.timetable_plan_item_actual link
    JOIN watch_tower.timetable_record_item i
      ON (i.subject_id,i.domain_id,i.id)=(link.subject_id,link.domain_id,link.item_id)
    JOIN watch_tower.readable_record r
      ON (r.subject_id,r.domain_id,r.id)=(i.subject_id,i.domain_id,i.record_id)
    WHERE (link.subject_id,link.domain_id,link.plan_id,link.plan_revision)=
          (p.subject_id,p.domain_id,p.id,p.revision)
      AND r.occurred_at>=watch_tower.retention_cutoff(t.retention)
      AND watch_tower.plan_item_matches(p,ROW(r.*)::watch_tower.record,i,t.plan_item_policy,link.target_position)
) evidence
WHERE p.deleted_at IS NULL AND t.plan_item_policy IS NOT NULL;


CREATE VIEW watch_tower.retained_record AS
SELECT r.* FROM watch_tower.readable_record r
JOIN watch_tower.subject subject ON subject.id=r.subject_id AND subject.lifecycle_state='active'
JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
WHERE watch_tower.retention_allows(r.occurred_at,t.retention);

CREATE VIEW watch_tower.retained_record_revision AS
SELECT h.subject_id,h.domain_id,h.record_id,h.revision,h.snapshot,r.revision AS current_revision,r.record_type
FROM watch_tower.retained_record r
JOIN watch_tower.record_revision h ON (h.subject_id,h.domain_id,h.record_id)=(r.subject_id,r.domain_id,r.id)
JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
WHERE watch_tower.record_revision_retained(r.occurred_at,(h.snapshot->>'occurred_at')::timestamptz,t.retention);

CREATE VIEW watch_tower.retained_ingest_event AS
SELECT e.* FROM watch_tower.ingest_event e
JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
WHERE e.occurred_at>=watch_tower.retention_cutoff(t.retention);

CREATE VIEW watch_tower.timetable_plan_completion AS
SELECT p.subject_id,p.domain_id,p.id AS plan_id,
       coalesce(r.id,event.event_key) AS actual_id,
       coalesce(r.revision,CASE WHEN event.event_key IS NOT NULL THEN 1 END) AS actual_revision,
       event.kind AS actual_kind,event.source_id AS actual_source_id,event.event_key AS actual_event_key,
       items.required_count,items.completed_count,items.actuals,items.projection_source,
       CASE WHEN items.required_count>0 AND items.completed_count=items.required_count THEN 'completed'
            WHEN items.completed_count>0 THEN 'partial'
            WHEN items.required_count>0 THEN 'planned'
            WHEN event.event_key IS NOT NULL THEN 'completed'
            WHEN r.id IS NULL THEN 'planned'
            ELSE coalesce(
                source.read_policy->'states'->>(r.payload->>(source.read_policy->>'response_field')),
                CASE WHEN r.payload @> t.completion_filter THEN 'completed' ELSE 'skipped' END)
        END AS state
FROM watch_tower.timetable_plan p
JOIN watch_tower.timetable_record_type t ON (t.id,t.domain_id)=(p.record_type,p.domain_id)
LEFT JOIN watch_tower.plan_source_adapter source ON source.id=p.source_adapter
LEFT JOIN watch_tower.retained_record r
  ON (r.subject_id,r.domain_id,r.timetable_plan_id)=(p.subject_id,p.domain_id,p.id) AND NOT r.plan_actual_released
LEFT JOIN watch_tower.timetable_plan_event_actual link
  ON (link.subject_id,link.domain_id,link.plan_id)=(p.subject_id,p.domain_id,p.id)
LEFT JOIN watch_tower.retained_ingest_event event
  ON (event.subject_id,event.domain_id,event.kind,event.source_id,event.event_key,event.occurred_at)=
     (link.subject_id,link.domain_id,link.kind,link.source_id,link.event_key,link.occurred_at)
LEFT JOIN watch_tower.timetable_plan_item_progress items
  ON (items.subject_id,items.domain_id,items.plan_id,items.revision)=(p.subject_id,p.domain_id,p.id,p.revision)
WHERE p.deleted_at IS NULL AND p.planned_at>=watch_tower.retention_cutoff(t.retention);

--
-- Name: timetable_plan_revision; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.timetable_plan_revision (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    plan_id text NOT NULL,
    revision bigint NOT NULL,
    actor_id text NOT NULL,
    operation text NOT NULL,
    snapshot jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT timetable_plan_revision_operation_check CHECK ((operation = ANY (ARRAY['created'::text, 'corrected'::text, 'deleted'::text, 'generated'::text])))
);


--
-- Name: timetable_planned_occurrence; Type: VIEW; Schema: watch_tower; Owner: -
--

CREATE VIEW watch_tower.timetable_planned_occurrence AS
 SELECT p.subject_id,
    p.id AS plan_id,
    p.record_type,
    p.planned_at,
    r.id AS actual_record_id
   FROM (watch_tower.timetable_plan p
     LEFT JOIN watch_tower.record r ON (((r.subject_id = p.subject_id) AND (r.domain_id = p.domain_id) AND (r.timetable_plan_id = p.id) AND (r.deleted_at IS NULL) AND (r.erasure_requested_at IS NULL))))
  WHERE (p.deleted_at IS NULL);


--
-- Name: workflow_delivery_policy; Type: TABLE; Schema: watch_tower; Owner: -
--

CREATE TABLE watch_tower.workflow_delivery_policy (
    singleton boolean DEFAULT true NOT NULL,
    heartbeat_timeout interval DEFAULT '00:05:00'::interval NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workflow_delivery_policy_heartbeat_timeout_check CHECK (((heartbeat_timeout >= '00:01:00'::interval) AND (heartbeat_timeout <= '01:00:00'::interval))),
    CONSTRAINT workflow_delivery_policy_singleton_check CHECK (singleton)
);


--
-- Name: series_sample_0; Type: TABLE ATTACH; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample ATTACH PARTITION watch_tower.series_sample_0 FOR VALUES WITH (modulus 8, remainder 0);


--
-- Name: series_sample_1; Type: TABLE ATTACH; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample ATTACH PARTITION watch_tower.series_sample_1 FOR VALUES WITH (modulus 8, remainder 1);


--
-- Name: series_sample_2; Type: TABLE ATTACH; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample ATTACH PARTITION watch_tower.series_sample_2 FOR VALUES WITH (modulus 8, remainder 2);


--
-- Name: series_sample_3; Type: TABLE ATTACH; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample ATTACH PARTITION watch_tower.series_sample_3 FOR VALUES WITH (modulus 8, remainder 3);


--
-- Name: series_sample_4; Type: TABLE ATTACH; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample ATTACH PARTITION watch_tower.series_sample_4 FOR VALUES WITH (modulus 8, remainder 4);


--
-- Name: series_sample_5; Type: TABLE ATTACH; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample ATTACH PARTITION watch_tower.series_sample_5 FOR VALUES WITH (modulus 8, remainder 5);


--
-- Name: series_sample_6; Type: TABLE ATTACH; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample ATTACH PARTITION watch_tower.series_sample_6 FOR VALUES WITH (modulus 8, remainder 6);


--
-- Name: series_sample_7; Type: TABLE ATTACH; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample ATTACH PARTITION watch_tower.series_sample_7 FOR VALUES WITH (modulus 8, remainder 7);


--
-- Name: record_overlap_review review_id; Type: DEFAULT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_overlap_review ALTER COLUMN review_id SET DEFAULT nextval('watch_tower.record_overlap_review_review_id_seq'::regclass);


--
-- Name: record_source_priority_audit audit_id; Type: DEFAULT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_source_priority_audit ALTER COLUMN audit_id SET DEFAULT nextval('watch_tower.record_source_priority_audit_audit_id_seq'::regclass);


--
-- Name: rule_evaluation_queue id; Type: DEFAULT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_evaluation_queue ALTER COLUMN id SET DEFAULT nextval('watch_tower.rule_evaluation_queue_id_seq'::regclass);


--
--

INSERT INTO watch_tower.identity_binding_policy
    (binding_type, max_external_id_bytes, external_id_pattern) VALUES
    ('workflow.recipient', 255, '^[A-Za-z0-9_.-]+$');

INSERT INTO watch_tower.schema_migration(version) VALUES (200);

INSERT INTO watch_tower.subject_erasure_schema (schema_name, owner_column, owner_binding_type) VALUES
	('watch_tower', NULL, NULL);

INSERT INTO watch_tower.workflow_delivery_policy (singleton, heartbeat_timeout, updated_at) VALUES
	(true, '00:05:00', now());

SELECT pg_catalog.setval('watch_tower.followup_request_id_seq', 1, false);

SELECT pg_catalog.setval('watch_tower.mcp_audit_id_seq', 1, false);

SELECT pg_catalog.setval('watch_tower.record_overlap_review_review_id_seq', 1, false);

SELECT pg_catalog.setval('watch_tower.record_source_priority_audit_audit_id_seq', 1, false);

SELECT pg_catalog.setval('watch_tower.rule_evaluation_queue_id_seq', 1, false);

SELECT pg_catalog.setval('watch_tower.rule_release_audit_id_seq', 1, false);

-- Foreign keys, indexes, and triggers are installed after seeding.
--
--





--
-- Name: state_machine_journal state_machine_journal_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_machine_journal
    ADD CONSTRAINT state_machine_journal_pkey PRIMARY KEY (subject_id,domain_id,machine_id,sequence);


--
-- Name: state_machine_journal state_machine_journal_event_id_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_machine_journal
    ADD CONSTRAINT state_machine_journal_event_id_key UNIQUE (subject_id,domain_id,machine_id,event_id);


--
-- Name: state_machine_checkpoint state_machine_checkpoint_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_machine_checkpoint
    ADD CONSTRAINT state_machine_checkpoint_pkey PRIMARY KEY (subject_id,domain_id,machine_id,sequence);


--
-- Name: consent_grant consent_grant_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.consent_grant
    ADD CONSTRAINT consent_grant_pkey PRIMARY KEY (grant_id);


--
-- Name: consent_grant consent_grant_subject_id_client_id_scope_version_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.consent_grant
    ADD CONSTRAINT consent_grant_subject_id_client_id_scope_version_key UNIQUE (subject_id, client_id, scope, version);


--
-- Name: record_revision record_revision_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_revision
    ADD CONSTRAINT record_revision_pkey PRIMARY KEY (subject_id, domain_id, record_id, revision);


--
-- Name: record record_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record
    ADD CONSTRAINT record_pkey PRIMARY KEY (subject_id, domain_id, id);


--
-- Name: record record_subject_id_domain_id_idempotency_key_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record
    ADD CONSTRAINT record_subject_id_domain_id_idempotency_key_key UNIQUE (subject_id, domain_id, idempotency_key);


--
-- Name: erased_subject erased_subject_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.erased_subject
    ADD CONSTRAINT erased_subject_pkey PRIMARY KEY (subject_hash);


--
-- Name: external_subject_binding external_subject_binding_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.external_subject_binding
    ADD CONSTRAINT external_subject_binding_pkey PRIMARY KEY (subject_id, binding_type, authority);


--
-- Name: followup_request followup_request_idempotency_key_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.followup_request
    ADD CONSTRAINT followup_request_idempotency_key_key UNIQUE (idempotency_key);


--
-- Name: followup_request followup_request_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.followup_request
    ADD CONSTRAINT followup_request_pkey PRIMARY KEY (id);


--
-- Name: followup_role followup_role_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.followup_role
    ADD CONSTRAINT followup_role_pkey PRIMARY KEY (domain_id, role);


--
-- Name: goal_period_evaluation goal_period_evaluation_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.goal_period_evaluation
    ADD CONSTRAINT goal_period_evaluation_pkey PRIMARY KEY (subject_id, domain_id, id);


--
-- Name: goal_period_evaluation goal_period_evaluation_subject_id_domain_id_habit_id_period_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.goal_period_evaluation
    ADD CONSTRAINT goal_period_evaluation_subject_id_domain_id_habit_id_period_key UNIQUE (subject_id, domain_id, habit_id, period_start);


--
-- Name: habit_checkin habit_checkin_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.habit_checkin
    ADD CONSTRAINT habit_checkin_pkey PRIMARY KEY (subject_id, domain_id, habit_id, local_date);


--
-- Name: identity_link identity_link_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.identity_link
    ADD CONSTRAINT identity_link_pkey PRIMARY KEY (issuer, client_id, external_subject);


--
-- Name: ingest_event_key ingest_event_key_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.ingest_event_key
    ADD CONSTRAINT ingest_event_key_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, event_key);


--
-- Name: ingest_event ingest_event_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.ingest_event
    ADD CONSTRAINT ingest_event_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, event_key);


--
-- Name: ingest_source ingest_source_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.ingest_source
    ADD CONSTRAINT ingest_source_pkey PRIMARY KEY (token_hash);


--
-- Name: ingest_source ingest_source_subject_id_domain_id_source_id_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.ingest_source
    ADD CONSTRAINT ingest_source_subject_id_domain_id_source_id_key UNIQUE (subject_id, domain_id, source_id);


--
-- Name: ingest_type ingest_type_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.ingest_type
    ADD CONSTRAINT ingest_type_pkey PRIMARY KEY (domain_id, kind, schema_version);


--
-- Name: mcp_audit mcp_audit_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.mcp_audit
    ADD CONSTRAINT mcp_audit_pkey PRIMARY KEY (id);


--
-- Name: plan_response_journal_subscription plan_response_journal_subscription_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_response_journal_subscription
    ADD CONSTRAINT plan_response_journal_subscription_pkey PRIMARY KEY (source_adapter, consumer);


--
-- Name: plan_source_adapter plan_source_adapter_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_source_adapter
    ADD CONSTRAINT plan_source_adapter_pkey PRIMARY KEY (id);


--
-- Name: plan_source_binding plan_source_binding_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_source_binding
    ADD CONSTRAINT plan_source_binding_pkey PRIMARY KEY (subject_id, domain_id, plan_id, source_adapter);


--
-- Name: plan_source_identity plan_source_identity_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_source_identity
    ADD CONSTRAINT plan_source_identity_pkey PRIMARY KEY (subject_id, domain_id, plan_id);


--
-- Name: plan_source_identity plan_source_identity_source_adapter_plan_id_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_source_identity
    ADD CONSTRAINT plan_source_identity_source_adapter_plan_id_key UNIQUE (source_adapter, plan_id);


--
-- Name: plan_source_identity plan_source_identity_source_adapter_source_owner_request_ke_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_source_identity
    ADD CONSTRAINT plan_source_identity_source_adapter_source_owner_request_ke_key UNIQUE (source_adapter, source_owner, request_key);


--
-- Name: record_change_projection record_change_projection_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_change_projection
    ADD CONSTRAINT record_change_projection_pkey PRIMARY KEY (domain_id, record_type, handler);


--
-- Name: record_disposal_subscription record_disposal_subscription_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_disposal_subscription
    ADD CONSTRAINT record_disposal_subscription_pkey PRIMARY KEY (consumer, domain_filter, record_type_filter);


--
-- Name: record_erasure_tombstone record_erasure_tombstone_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_erasure_tombstone
    ADD CONSTRAINT record_erasure_tombstone_pkey PRIMARY KEY (record_hash);


--
-- Name: record_followup record_followup_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_followup
    ADD CONSTRAINT record_followup_pkey PRIMARY KEY (idempotency_key);


--
-- Name: record_item_outbox record_item_outbox_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_item_outbox
    ADD CONSTRAINT record_item_outbox_pkey PRIMARY KEY (event_id);


--
-- Name: record_journal_delivery record_journal_delivery_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_journal_delivery
    ADD CONSTRAINT record_journal_delivery_pkey PRIMARY KEY (subject_id, domain_id, record_id, revision, operation, consumer);


--
-- Name: record_journal_subscription record_journal_subscription_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_journal_subscription
    ADD CONSTRAINT record_journal_subscription_pkey PRIMARY KEY (domain_id, record_type, operation, consumer);


--
-- Name: record_lifecycle_consumer record_lifecycle_consumer_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_lifecycle_consumer
    ADD CONSTRAINT record_lifecycle_consumer_pkey PRIMARY KEY (id);


--
-- Name: record_overlap_review record_overlap_review_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_overlap_review
    ADD CONSTRAINT record_overlap_review_pkey PRIMARY KEY (review_id);


--
-- Name: record_overlap_review record_overlap_review_subject_id_domain_id_idempotency_key_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_overlap_review
    ADD CONSTRAINT record_overlap_review_subject_id_domain_id_idempotency_key_key UNIQUE (subject_id, domain_id, idempotency_key);


--
-- Name: record_retention_hold record_retention_hold_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_retention_hold
    ADD CONSTRAINT record_retention_hold_pkey PRIMARY KEY (subject_id, domain_id, record_id, authority_reference);


--
-- Name: record_rule_queue record_rule_queue_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_rule_queue
    ADD CONSTRAINT record_rule_queue_pkey PRIMARY KEY (subject_id, domain_id, record_id, revision);


--
-- Name: record_source_access_policy record_source_access_policy_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_source_access_policy
    ADD CONSTRAINT record_source_access_policy_pkey PRIMARY KEY (domain_filter, record_id_prefix);


--
-- Name: record_source_erasure_identity record_source_erasure_identity_identity_hash_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_source_erasure_identity
    ADD CONSTRAINT record_source_erasure_identity_identity_hash_key UNIQUE (identity_hash);


--
-- Name: record_source_erasure_identity record_source_erasure_identity_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_source_erasure_identity
    ADD CONSTRAINT record_source_erasure_identity_pkey PRIMARY KEY (subject_id, domain_id, record_id);


--
-- Name: record_source_priority_audit record_source_priority_audit_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_source_priority_audit
    ADD CONSTRAINT record_source_priority_audit_pkey PRIMARY KEY (audit_id);


--
-- Name: record_source_priority record_source_priority_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_source_priority
    ADD CONSTRAINT record_source_priority_pkey PRIMARY KEY (source_prefix);


--
-- Name: recurring_action recurring_action_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.recurring_action
    ADD CONSTRAINT recurring_action_pkey PRIMARY KEY (subject_id, domain_id, id);


--
-- Name: rule_decision_result rule_decision_input_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_decision_result
    ADD CONSTRAINT rule_decision_input_key UNIQUE (domain_id, subject_id, record_id, record_revision, rule_id, rule_version);


--
-- Name: rule_decision_result rule_decision_result_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_decision_result
    ADD CONSTRAINT rule_decision_result_pkey PRIMARY KEY (decision_id);


--
-- Name: rule_evaluation_queue rule_evaluation_input_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_evaluation_queue
    ADD CONSTRAINT rule_evaluation_input_key UNIQUE (domain_id, subject_id, record_id, record_revision, rule_id, rule_version);


--
-- Name: rule_evaluation_queue rule_evaluation_queue_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_evaluation_queue
    ADD CONSTRAINT rule_evaluation_queue_pkey PRIMARY KEY (id);


--
-- Name: rule_release_audit rule_release_audit_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_release_audit
    ADD CONSTRAINT rule_release_audit_pkey PRIMARY KEY (id);


--
-- Name: rule_release rule_release_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_release
    ADD CONSTRAINT rule_release_pkey PRIMARY KEY (domain_id, rule_id, version);


--
-- Name: rule_result_consumer rule_result_consumer_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_result_consumer
    ADD CONSTRAINT rule_result_consumer_pkey PRIMARY KEY (id);


--
-- Name: rule_result_delivery rule_result_delivery_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_result_delivery
    ADD CONSTRAINT rule_result_delivery_pkey PRIMARY KEY (decision_id, consumer_id);


--
-- Name: schema_migration schema_migration_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.schema_migration
    ADD CONSTRAINT schema_migration_pkey PRIMARY KEY (version);


--
-- Name: series_batch series_batch_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_batch
    ADD CONSTRAINT series_batch_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, request_key);


--
-- Name: series_profile series_profile_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_profile
    ADD CONSTRAINT series_profile_pkey PRIMARY KEY (domain_id, kind);


--
-- Name: series_sample series_sample_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample
    ADD CONSTRAINT series_sample_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: series_sample_0 series_sample_0_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample_0
    ADD CONSTRAINT series_sample_0_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: series_sample_1 series_sample_1_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample_1
    ADD CONSTRAINT series_sample_1_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: series_sample_2 series_sample_2_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample_2
    ADD CONSTRAINT series_sample_2_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: series_sample_3 series_sample_3_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample_3
    ADD CONSTRAINT series_sample_3_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: series_sample_4 series_sample_4_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample_4
    ADD CONSTRAINT series_sample_4_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: series_sample_5 series_sample_5_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample_5
    ADD CONSTRAINT series_sample_5_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: series_sample_6 series_sample_6_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample_6
    ADD CONSTRAINT series_sample_6_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: series_sample_7 series_sample_7_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_sample_7
    ADD CONSTRAINT series_sample_7_pkey PRIMARY KEY (subject_id, domain_id, kind, source_id, occurred_at, sample_key);


--
-- Name: source_connection source_connection_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.source_connection
    ADD CONSTRAINT source_connection_pkey PRIMARY KEY (subject_id, connection_type, connection_key);


--
-- Name: series_source_connection_policy series_source_connection_policy_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_source_connection_policy
    ADD CONSTRAINT series_source_connection_policy_pkey PRIMARY KEY (domain_id, kind);


--
-- Name: series_source_policy series_source_policy_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_source_policy
    ADD CONSTRAINT series_source_policy_pkey PRIMARY KEY (domain_id, kind);


--
-- Name: state_machine_current state_machine_current_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_machine_current
    ADD CONSTRAINT state_machine_current_pkey PRIMARY KEY (subject_id, domain_id, machine_id, entity_id);


--
-- Name: state_machine_definition state_machine_definition_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_machine_definition
    ADD CONSTRAINT state_machine_definition_pkey PRIMARY KEY (subject_id, domain_id, machine_id, version);


--
-- Name: state_machine_transition state_machine_transition_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_machine_transition
    ADD CONSTRAINT state_machine_transition_pkey PRIMARY KEY (subject_id, domain_id, machine_id, entity_id, input_kind, kind, source_id, event_key);


--
-- Name: state_rule_followup state_rule_followup_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_rule_followup
    ADD CONSTRAINT state_rule_followup_pkey PRIMARY KEY (idempotency_key);


--
-- Name: subject_erasure_record_owner subject_erasure_record_owner_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.subject_erasure_record_owner
    ADD CONSTRAINT subject_erasure_record_owner_pkey PRIMARY KEY (binding_type, domain_id, record_type_filter, payload_field);


--
-- Name: subject_erasure_schema subject_erasure_schema_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.subject_erasure_schema
    ADD CONSTRAINT subject_erasure_schema_pkey PRIMARY KEY (schema_name);


--
-- Name: subject subject_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.subject
    ADD CONSTRAINT subject_pkey PRIMARY KEY (id);

ALTER TABLE ONLY watch_tower.ingest_event_failure
    ADD CONSTRAINT ingest_event_failure_subject_fkey
    FOREIGN KEY (subject_id) REFERENCES watch_tower.subject(id) ON DELETE CASCADE;


--
-- Name: timetable_goal_rule timetable_goal_rule_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_goal_rule
    ADD CONSTRAINT timetable_goal_rule_pkey PRIMARY KEY (id);


--
--
-- Name: timetable_plan_actual_occupancy timetable_plan_actual_occupancy_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_actual_occupancy
    ADD CONSTRAINT timetable_plan_actual_occupancy_pkey PRIMARY KEY (subject_id, domain_id, plan_id);


--
-- Name: timetable_plan timetable_plan_domain_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan
    ADD CONSTRAINT timetable_plan_domain_key UNIQUE (subject_id, domain_id, request_key);


--
-- Name: timetable_plan_event_actual timetable_plan_event_actual_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_event_actual
    ADD CONSTRAINT timetable_plan_event_actual_pkey PRIMARY KEY (subject_id, domain_id, plan_id);


--
-- Name: timetable_plan_event_actual timetable_plan_event_actual_subject_id_domain_id_kind_sourc_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_event_actual
    ADD CONSTRAINT timetable_plan_event_actual_subject_id_domain_id_kind_sourc_key UNIQUE (subject_id, domain_id, kind, source_id, event_key);


--
-- Name: timetable_plan_item_actual timetable_plan_item_actual_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_item_actual
    ADD CONSTRAINT timetable_plan_item_actual_pkey PRIMARY KEY (item_id);


--
-- Name: timetable_plan_item_actual timetable_plan_item_actual_subject_id_plan_id_plan_revision_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_item_actual
    ADD CONSTRAINT timetable_plan_item_actual_target_key UNIQUE (subject_id, domain_id, plan_id, plan_revision, target_position);


--
-- Name: timetable_plan timetable_plan_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan
    ADD CONSTRAINT timetable_plan_pkey PRIMARY KEY (subject_id, domain_id, id);


--
-- Name: timetable_plan timetable_plan_reference_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan
    ADD CONSTRAINT timetable_plan_reference_key UNIQUE (subject_id, domain_id, id, record_type);


--
-- Name: timetable_plan_revision timetable_plan_revision_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_revision
    ADD CONSTRAINT timetable_plan_revision_pkey PRIMARY KEY (subject_id, domain_id, plan_id, revision);


--
-- Name: timetable_plan timetable_plan_source_occurrence; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan
    ADD CONSTRAINT timetable_plan_source_occurrence UNIQUE (subject_id, domain_id, source_adapter, source_key, planned_at);


--
-- Name: timetable_plan timetable_plan_source_reference; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan
    ADD CONSTRAINT timetable_plan_source_reference UNIQUE (subject_id, domain_id, id, source_adapter);


--
--
-- Name: timetable_record_item timetable_record_item_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_record_item
    ADD CONSTRAINT timetable_record_item_pkey PRIMARY KEY (id);

ALTER TABLE ONLY watch_tower.timetable_record_item
    ADD CONSTRAINT timetable_record_item_scope_key UNIQUE (subject_id, domain_id, id);


--
-- Name: timetable_record_item timetable_record_item_subject_id_domain_id_record_id_positi_key; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_record_item
    ADD CONSTRAINT timetable_record_item_subject_id_domain_id_record_id_positi_key UNIQUE (subject_id, domain_id, record_id, "position");


--
-- Name: timetable_record_type timetable_record_type_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_record_type
    ADD CONSTRAINT timetable_record_type_pkey PRIMARY KEY (domain_id, id);


--
-- Name: workflow_delivery_policy workflow_delivery_policy_pkey; Type: CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.workflow_delivery_policy
    ADD CONSTRAINT workflow_delivery_policy_pkey PRIMARY KEY (singleton);


--
-- Name: consent_grant_active_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX consent_grant_active_idx ON watch_tower.consent_grant USING btree (subject_id, client_id, scope, version DESC) WHERE (revoked_at IS NULL);


--
-- Name: record_scope_hash_lookup; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX record_scope_hash_lookup ON watch_tower.record USING btree (watch_tower.record_scope_hash(subject_id, domain_id, id));


--
-- Name: record_timeline; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX record_timeline ON watch_tower.record USING btree (subject_id, domain_id, occurred_at, id) WHERE ((deleted_at IS NULL) AND (erasure_requested_at IS NULL));


--
-- Name: record_active_plan; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE UNIQUE INDEX record_active_plan ON watch_tower.record USING btree (subject_id, domain_id, timetable_plan_id) WHERE timetable_plan_id IS NOT NULL AND deleted_at IS NULL AND erasure_requested_at IS NULL AND NOT plan_actual_released;


--
-- Name: external_subject_binding_owner_lookup; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX external_subject_binding_owner_lookup ON watch_tower.external_subject_binding USING btree (binding_type, external_id, subject_id);


--
-- Name: followup_cancellation_pending_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX followup_cancellation_pending_idx ON watch_tower.followup_request USING btree (cancellation_requested_at, id) WHERE ((cancellation_requested_at IS NOT NULL) AND (cancellation_acknowledged_at IS NULL));


--
-- Name: followup_deadline_monitor_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX followup_deadline_monitor_idx ON watch_tower.followup_request USING btree (workflow_deadline_at) WHERE ((dispatch_state = 'dispatched'::text) AND (workflow_finished_at IS NULL) AND (workflow_deadline_at IS NOT NULL));


--
-- Name: followup_domain_record; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX followup_domain_record ON watch_tower.followup_request USING btree (subject_id, domain_id, record_id);


--
-- Name: followup_pending_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX followup_pending_idx ON watch_tower.followup_request USING btree (created_at, id) WHERE (dispatch_state = ANY (ARRAY['pending'::text, 'dispatching'::text]));


--
-- Name: followup_record_revision_unique; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE UNIQUE INDEX followup_record_revision_unique ON watch_tower.followup_request USING btree (subject_id, domain_id, adapter_id, record_id, record_revision, reason_code, role, urgency);


--
-- Name: followup_workflow_heartbeat_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX followup_workflow_heartbeat_idx ON watch_tower.followup_request USING btree (workflow_heartbeat_deadline_at) WHERE ((dispatch_state = 'dispatched'::text) AND (workflow_finished_at IS NULL));


--
-- Name: goal_period_evaluation_missed_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX goal_period_evaluation_missed_idx ON watch_tower.goal_period_evaluation USING btree (subject_id, domain_id) WHERE missed;


--
-- Name: recurring_action_active_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX recurring_action_active_idx ON watch_tower.recurring_action USING btree (subject_id, domain_id, starts_on, id) WHERE (deleted_at IS NULL);


--
-- Name: identity_link_subject_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX identity_link_subject_idx ON watch_tower.identity_link USING btree (subject_id) WHERE (revoked_at IS NULL);


--
-- Name: ingest_event_key_expiry_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX ingest_event_key_expiry_idx ON watch_tower.ingest_event_key USING btree (occurred_at);


--
-- Name: ingest_event_lookup; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX ingest_event_lookup ON watch_tower.ingest_event USING btree (subject_id, domain_id, kind, occurred_at DESC);


--
-- Name: mcp_audit_client_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX mcp_audit_client_occurred_at_idx ON watch_tower.mcp_audit USING btree (client_id, occurred_at DESC);


--
-- Name: mcp_audit_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX mcp_audit_occurred_at_idx ON watch_tower.mcp_audit USING btree (occurred_at DESC);


--
-- Name: plan_source_binding_by_key; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX plan_source_binding_by_key ON watch_tower.plan_source_binding USING btree (source_adapter, source_key);


--
-- Name: record_item_outbox_parent; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX record_item_outbox_parent ON watch_tower.record_item_outbox USING btree (subject_id, domain_id, record_id, item_id);


--
-- Name: record_item_outbox_ready; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX record_item_outbox_ready ON watch_tower.record_item_outbox USING btree (domain_id, item_type, created_at, event_id) WHERE (applied_at IS NULL);


--
-- Name: record_overlap_review_candidate_fk_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX record_overlap_review_candidate_fk_idx ON watch_tower.record_overlap_review USING btree (subject_id, domain_id, candidate_record_id);


--
-- Name: record_overlap_review_candidate_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX record_overlap_review_candidate_idx ON watch_tower.record_overlap_review USING btree (subject_id, domain_id, canonical_record_id, canonical_revision, candidate_record_id, candidate_revision, review_id DESC);


--
-- Name: record_rule_queue_ready; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX record_rule_queue_ready ON watch_tower.record_rule_queue USING btree (next_attempt_at, enqueued_at);


--
-- Name: record_source_priority_audit_history; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX record_source_priority_audit_history ON watch_tower.record_source_priority_audit USING btree (source_prefix, changed_at DESC, audit_id DESC);


--
-- Name: recurring_action_schedule_lookup; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX recurring_action_schedule_lookup ON watch_tower.recurring_action USING btree (subject_id, domain_id, starts_on) WHERE ((schedule IS NOT NULL) AND (deleted_at IS NULL));


--
-- Name: rule_decision_history; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX rule_decision_history ON watch_tower.rule_decision_result USING btree (subject_id, record_id, record_revision, evaluated_at);


--
-- Name: rule_decision_projection_ready; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX rule_decision_projection_ready ON watch_tower.rule_decision_result USING btree (evaluated_at, decision_id) WHERE (status <> 'redacted'::text);


--
-- Name: rule_evaluation_ready; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX rule_evaluation_ready ON watch_tower.rule_evaluation_queue USING btree (available_at, id) WHERE (status = ANY (ARRAY['pending'::text, 'claimed'::text]));


--
-- Name: rule_followup_causation; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX rule_followup_causation ON watch_tower.followup_request USING btree (rule_id, subject_id, record_id, record_revision) WHERE (rule_decision_id IS NOT NULL);


--
-- Name: rule_release_one_active; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE UNIQUE INDEX rule_release_one_active ON watch_tower.rule_release USING btree (domain_id, rule_id) WHERE (status = 'active'::text);


--
-- Name: series_batch_expiry; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_batch_expiry ON watch_tower.series_batch USING btree (domain_id, kind, recorded_at);


--
-- Name: series_sample_expiry; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_expiry ON ONLY watch_tower.series_sample USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_0_domain_id_kind_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_0_domain_id_kind_occurred_at_idx ON watch_tower.series_sample_0 USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_source_connection; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_source_connection ON ONLY watch_tower.series_sample USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: series_sample_0_subject_id_connection_type_connection_key_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_0_subject_id_connection_type_connection_key_idx ON watch_tower.series_sample_0 USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: series_sample_1_domain_id_kind_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_1_domain_id_kind_occurred_at_idx ON watch_tower.series_sample_1 USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_1_subject_id_connection_type_connection_key_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_1_subject_id_connection_type_connection_key_idx ON watch_tower.series_sample_1 USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: series_sample_2_domain_id_kind_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_2_domain_id_kind_occurred_at_idx ON watch_tower.series_sample_2 USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_2_subject_id_connection_type_connection_key_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_2_subject_id_connection_type_connection_key_idx ON watch_tower.series_sample_2 USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: series_sample_3_domain_id_kind_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_3_domain_id_kind_occurred_at_idx ON watch_tower.series_sample_3 USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_3_subject_id_connection_type_connection_key_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_3_subject_id_connection_type_connection_key_idx ON watch_tower.series_sample_3 USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: series_sample_4_domain_id_kind_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_4_domain_id_kind_occurred_at_idx ON watch_tower.series_sample_4 USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_4_subject_id_connection_type_connection_key_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_4_subject_id_connection_type_connection_key_idx ON watch_tower.series_sample_4 USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: series_sample_5_domain_id_kind_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_5_domain_id_kind_occurred_at_idx ON watch_tower.series_sample_5 USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_5_subject_id_connection_type_connection_key_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_5_subject_id_connection_type_connection_key_idx ON watch_tower.series_sample_5 USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: series_sample_6_domain_id_kind_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_6_domain_id_kind_occurred_at_idx ON watch_tower.series_sample_6 USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_6_subject_id_connection_type_connection_key_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_6_subject_id_connection_type_connection_key_idx ON watch_tower.series_sample_6 USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: series_sample_7_domain_id_kind_occurred_at_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_7_domain_id_kind_occurred_at_idx ON watch_tower.series_sample_7 USING btree (domain_id, kind, occurred_at);


--
-- Name: series_sample_7_subject_id_connection_type_connection_key_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_7_subject_id_connection_type_connection_key_idx ON watch_tower.series_sample_7 USING btree (subject_id, connection_type, connection_key) WHERE (connection_type IS NOT NULL);


--
-- Name: state_machine_definition_active; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX state_machine_definition_active ON watch_tower.state_machine_definition USING btree (domain_id, machine_id, version DESC) WHERE enabled;


--
-- Name: state_machine_source_inputs; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX state_machine_source_inputs ON watch_tower.state_machine_transition USING btree (subject_id, domain_id, machine_id, entity_id, processed_at) WHERE ((origin_record_id IS NOT NULL) AND applied AND (source_invalidated_at IS NULL));


--
-- Name: state_machine_transition_lookup; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX state_machine_transition_lookup ON watch_tower.state_machine_transition USING btree (subject_id, domain_id, machine_id, entity_id, occurred_at DESC);


--
-- Name: timetable_goal_rule_domain_key; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE UNIQUE INDEX timetable_goal_rule_domain_key ON watch_tower.timetable_goal_rule USING btree (id, domain_id);


--
-- Name: timetable_plan_domain_time; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX timetable_plan_domain_time ON watch_tower.timetable_plan USING btree (subject_id, domain_id, planned_at, id) WHERE (deleted_at IS NULL);


--
-- Name: timetable_plan_event_actual_event; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX timetable_plan_event_actual_event ON watch_tower.timetable_plan_event_actual USING btree (subject_id, domain_id, occurred_at);


--
-- Name: timetable_plan_subject_time; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX timetable_plan_subject_time ON watch_tower.timetable_plan USING btree (subject_id, planned_at) WHERE (deleted_at IS NULL);


--
-- Name: timetable_recurring_occurrence_unique; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE UNIQUE INDEX timetable_recurring_occurrence_unique ON watch_tower.timetable_plan USING btree (subject_id, domain_id, recurring_action_id, occurrence_date) WHERE ((recurring_action_id IS NOT NULL) AND (occurrence_date IS NOT NULL));


--
-- Name: series_sample_0_domain_id_kind_occurred_at_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_expiry ATTACH PARTITION watch_tower.series_sample_0_domain_id_kind_occurred_at_idx;


--
-- Name: series_sample_0_pkey; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_pkey ATTACH PARTITION watch_tower.series_sample_0_pkey;


--
-- Name: series_sample_0_subject_id_connection_type_connection_key_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_source_connection ATTACH PARTITION watch_tower.series_sample_0_subject_id_connection_type_connection_key_idx;


--
-- Name: series_sample_1_domain_id_kind_occurred_at_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_expiry ATTACH PARTITION watch_tower.series_sample_1_domain_id_kind_occurred_at_idx;


--
-- Name: series_sample_1_pkey; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_pkey ATTACH PARTITION watch_tower.series_sample_1_pkey;


--
-- Name: series_sample_1_subject_id_connection_type_connection_key_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_source_connection ATTACH PARTITION watch_tower.series_sample_1_subject_id_connection_type_connection_key_idx;


--
-- Name: series_sample_2_domain_id_kind_occurred_at_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_expiry ATTACH PARTITION watch_tower.series_sample_2_domain_id_kind_occurred_at_idx;


--
-- Name: series_sample_2_pkey; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_pkey ATTACH PARTITION watch_tower.series_sample_2_pkey;


--
-- Name: series_sample_2_subject_id_connection_type_connection_key_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_source_connection ATTACH PARTITION watch_tower.series_sample_2_subject_id_connection_type_connection_key_idx;


--
-- Name: series_sample_3_domain_id_kind_occurred_at_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_expiry ATTACH PARTITION watch_tower.series_sample_3_domain_id_kind_occurred_at_idx;


--
-- Name: series_sample_3_pkey; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_pkey ATTACH PARTITION watch_tower.series_sample_3_pkey;


--
-- Name: series_sample_3_subject_id_connection_type_connection_key_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_source_connection ATTACH PARTITION watch_tower.series_sample_3_subject_id_connection_type_connection_key_idx;


--
-- Name: series_sample_4_domain_id_kind_occurred_at_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_expiry ATTACH PARTITION watch_tower.series_sample_4_domain_id_kind_occurred_at_idx;


--
-- Name: series_sample_4_pkey; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_pkey ATTACH PARTITION watch_tower.series_sample_4_pkey;


--
-- Name: series_sample_4_subject_id_connection_type_connection_key_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_source_connection ATTACH PARTITION watch_tower.series_sample_4_subject_id_connection_type_connection_key_idx;


--
-- Name: series_sample_5_domain_id_kind_occurred_at_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_expiry ATTACH PARTITION watch_tower.series_sample_5_domain_id_kind_occurred_at_idx;


--
-- Name: series_sample_5_pkey; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_pkey ATTACH PARTITION watch_tower.series_sample_5_pkey;


--
-- Name: series_sample_5_subject_id_connection_type_connection_key_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_source_connection ATTACH PARTITION watch_tower.series_sample_5_subject_id_connection_type_connection_key_idx;


--
-- Name: series_sample_6_domain_id_kind_occurred_at_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_expiry ATTACH PARTITION watch_tower.series_sample_6_domain_id_kind_occurred_at_idx;


--
-- Name: series_sample_6_pkey; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_pkey ATTACH PARTITION watch_tower.series_sample_6_pkey;


--
-- Name: series_sample_6_subject_id_connection_type_connection_key_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_source_connection ATTACH PARTITION watch_tower.series_sample_6_subject_id_connection_type_connection_key_idx;


--
-- Name: series_sample_7_domain_id_kind_occurred_at_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_expiry ATTACH PARTITION watch_tower.series_sample_7_domain_id_kind_occurred_at_idx;


--
-- Name: series_sample_7_pkey; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_pkey ATTACH PARTITION watch_tower.series_sample_7_pkey;


--
-- Name: series_sample_7_subject_id_connection_type_connection_key_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_sample_source_connection ATTACH PARTITION watch_tower.series_sample_7_subject_id_connection_type_connection_key_idx;


--
-- Name: record attach_registered_record_source_identity; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER attach_registered_record_source_identity AFTER INSERT OR UPDATE OF payload, record_type ON watch_tower.record FOR EACH ROW WHEN ((new.erasure_requested_at IS NULL)) EXECUTE FUNCTION watch_tower.attach_record_source_erasure_identity();


--
-- Name: series_sample bind_series_source_connection; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER bind_series_source_connection BEFORE INSERT OR UPDATE ON watch_tower.series_sample FOR EACH ROW EXECUTE FUNCTION watch_tower.bind_series_source_connection();


--
-- Name: record dispose_registered_record_source; Type: TRIGGER; Schema: watch_tower; Owner: -
--

-- A tombstone still has its prior revisions only before the record is deleted.
-- Active records run cleanup after deletion so provider withdrawals cannot change the row being deleted.
CREATE TRIGGER dispose_deleted_record_source BEFORE DELETE ON watch_tower.record
    FOR EACH ROW WHEN (OLD.deleted_at IS NOT NULL) EXECUTE FUNCTION watch_tower.dispose_record_source();
CREATE TRIGGER dispose_registered_record_source AFTER DELETE ON watch_tower.record
    FOR EACH ROW WHEN (OLD.deleted_at IS NULL) EXECUTE FUNCTION watch_tower.dispose_record_source();


--
-- Name: timetable_record_item enqueue_record_item_change; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER enqueue_record_item_change AFTER INSERT OR DELETE OR UPDATE OF revision ON watch_tower.timetable_record_item FOR EACH ROW EXECUTE FUNCTION watch_tower.enqueue_record_item_change();


--
-- Name: record_revision enqueue_record_rule_input; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER enqueue_record_rule_input AFTER INSERT ON watch_tower.record_revision FOR EACH ROW EXECUTE FUNCTION watch_tower.enqueue_record_rule_input();


--
-- Name: record erased_record_reuse_guard; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER erased_record_reuse_guard BEFORE INSERT OR UPDATE ON watch_tower.record FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_erased_record_reuse();


--
-- Name: record_source_erasure_identity guard_erased_record_source; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER guard_erased_record_source BEFORE INSERT OR UPDATE ON watch_tower.record_source_erasure_identity FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_erased_record_source();


--
-- Name: timetable_plan journal_inserted_plan; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER journal_inserted_plan AFTER INSERT ON watch_tower.timetable_plan FOR EACH ROW EXECUTE FUNCTION watch_tower.journal_inserted_plan();


--
-- Name: record project_registered_record_change; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER project_registered_record_change AFTER UPDATE OF revision, erasure_requested_at ON watch_tower.record FOR EACH ROW WHEN ((((old.revision < new.revision) AND (old.erasure_requested_at IS NULL)) OR ((new.deleted_at IS NULL) AND ((old.erasure_requested_at IS NULL) <> (new.erasure_requested_at IS NULL))))) EXECUTE FUNCTION watch_tower.project_record_change();

CREATE TRIGGER project_registered_record_creation AFTER INSERT ON watch_tower.record
FOR EACH ROW WHEN (NEW.deleted_at IS NULL AND NEW.erasure_requested_at IS NULL)
EXECUTE FUNCTION watch_tower.project_record_change();


--
-- Name: record project_registered_record_disposal; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER project_registered_record_disposal AFTER DELETE ON watch_tower.record FOR EACH ROW WHEN (((old.deleted_at IS NULL) AND (old.erasure_requested_at IS NULL))) EXECUTE FUNCTION watch_tower.project_record_change();


--
-- Name: record_revision publish_canonical_record_revision; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE CONSTRAINT TRIGGER publish_canonical_record_revision AFTER INSERT ON watch_tower.record_revision DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION watch_tower.publish_canonical_record_revision();


--
-- Name: record purge_record_item_outbox; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER purge_record_item_outbox AFTER DELETE ON watch_tower.record FOR EACH ROW EXECUTE FUNCTION watch_tower.purge_record_item_outbox();


--
-- Name: record_erasure_tombstone record_erasure_tombstone_append_only; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER record_erasure_tombstone_append_only BEFORE DELETE OR UPDATE ON watch_tower.record_erasure_tombstone FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_record_erasure_tombstone();


--
-- Name: record_overlap_review record_overlap_review_append_only; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER record_overlap_review_append_only BEFORE DELETE OR UPDATE ON watch_tower.record_overlap_review FOR EACH ROW EXECUTE FUNCTION watch_tower.prevent_record_overlap_review_mutation();


--
-- Name: record_source_priority_audit record_source_priority_audit_append_only; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER record_source_priority_audit_append_only BEFORE DELETE OR UPDATE ON watch_tower.record_source_priority_audit FOR EACH ROW EXECUTE FUNCTION watch_tower.prevent_source_priority_audit_mutation();


--
-- Name: record release_disposed_record_plan_items; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER release_disposed_record_plan_items AFTER UPDATE OF deleted_at, erasure_requested_at ON watch_tower.record FOR EACH ROW WHEN (((old.deleted_at IS NULL) AND (old.erasure_requested_at IS NULL) AND ((new.deleted_at IS NOT NULL) OR (new.erasure_requested_at IS NOT NULL)))) EXECUTE FUNCTION watch_tower.release_disposed_record_plan_items();


--
-- Name: followup_request followup_request_role_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.followup_request
    ADD CONSTRAINT followup_request_role_fkey FOREIGN KEY (domain_id, role)
    REFERENCES watch_tower.followup_role (domain_id, role);


--
-- Name: rule_release_audit rule_release_audit_append_only; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER rule_release_audit_append_only BEFORE DELETE OR UPDATE ON watch_tower.rule_release_audit FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_rule_release_audit_mutation();


--
-- Name: rule_release rule_release_domain_immutable; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER rule_release_domain_immutable BEFORE UPDATE OF domain_id ON watch_tower.rule_release FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_rule_release_scope();


--
-- Name: rule_release rule_release_immutable_guard; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER rule_release_immutable_guard BEFORE DELETE OR UPDATE ON watch_tower.rule_release FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_rule_release_mutation();


--
-- Name: rule_release rule_result_consumer_immutable; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER rule_result_consumer_immutable BEFORE UPDATE OF result_consumer ON watch_tower.rule_release FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_rule_result_consumer();


--
-- Name: series_sample series_sample_changed; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER series_sample_changed AFTER INSERT OR DELETE OR UPDATE ON watch_tower.series_sample FOR EACH ROW EXECUTE FUNCTION watch_tower.series_sample_changed();


--
-- Name: timetable_plan_item_actual sync_detail_plan_actual; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER sync_detail_plan_actual AFTER INSERT OR DELETE OR UPDATE OF subject_id, domain_id, plan_id ON watch_tower.timetable_plan_item_actual FOR EACH ROW EXECUTE FUNCTION watch_tower.sync_plan_actual_occupancy('detail');


--
-- Name: timetable_plan_event_actual sync_event_plan_actual; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER sync_event_plan_actual AFTER INSERT OR DELETE OR UPDATE OF subject_id, domain_id, plan_id ON watch_tower.timetable_plan_event_actual FOR EACH ROW EXECUTE FUNCTION watch_tower.sync_plan_actual_occupancy('event');


--
-- Name: identity_link sync_identity_account_lifecycle; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER sync_identity_account_lifecycle AFTER DELETE OR UPDATE ON watch_tower.identity_link FOR EACH ROW EXECUTE FUNCTION watch_tower.sync_identity_account_lifecycle();


--
-- Name: timetable_plan sync_plan_item_actuals; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER sync_plan_item_actuals AFTER UPDATE OF revision ON watch_tower.timetable_plan FOR EACH ROW WHEN ((new.revision <> old.revision)) EXECUTE FUNCTION watch_tower.sync_plan_item_actuals();


--
-- Name: record sync_record_plan_actual; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER sync_record_plan_actual AFTER INSERT OR DELETE OR UPDATE OF subject_id, domain_id, timetable_plan_id, deleted_at, erasure_requested_at, plan_actual_released ON watch_tower.record FOR EACH ROW EXECUTE FUNCTION watch_tower.sync_plan_actual_occupancy('record');


--
-- Name: timetable_plan_event_actual validate_event_plan_response; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER validate_event_plan_response BEFORE INSERT OR UPDATE OF subject_id, domain_id, plan_id, record_type, occurred_at ON watch_tower.timetable_plan_event_actual FOR EACH ROW EXECUTE FUNCTION watch_tower.validate_event_plan_response();


--
--
-- Name: timetable_plan validate_plan_response_window; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER validate_plan_response_window BEFORE INSERT OR UPDATE OF payload ON watch_tower.timetable_plan FOR EACH ROW EXECUTE FUNCTION watch_tower.validate_plan_response_window();


--
-- Name: record validate_record_plan_response; Type: TRIGGER; Schema: watch_tower; Owner: -
--

CREATE TRIGGER validate_record_plan_response BEFORE INSERT OR UPDATE OF subject_id, domain_id, record_type, timetable_plan_id, occurred_at, payload, deleted_at, erasure_requested_at ON watch_tower.record FOR EACH ROW EXECUTE FUNCTION watch_tower.validate_record_plan_response();


--
-- Name: record record_plan_fk; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record
    ADD CONSTRAINT record_plan_fk FOREIGN KEY (subject_id, domain_id, timetable_plan_id, record_type) REFERENCES watch_tower.timetable_plan(subject_id, domain_id, id, record_type);


--
-- Name: record record_record_type_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record
    ADD CONSTRAINT record_record_type_fkey FOREIGN KEY (domain_id, record_type) REFERENCES watch_tower.timetable_record_type(domain_id, id);


--
-- Name: goal_period_evaluation goal_period_evaluation_action_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.goal_period_evaluation
    ADD CONSTRAINT goal_period_evaluation_action_fkey FOREIGN KEY (subject_id, domain_id, habit_id) REFERENCES watch_tower.recurring_action(subject_id, domain_id, id) ON DELETE CASCADE;


--
-- Name: habit_checkin habit_checkin_action_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.habit_checkin
    ADD CONSTRAINT habit_checkin_action_fkey FOREIGN KEY (subject_id, domain_id, habit_id) REFERENCES watch_tower.recurring_action(subject_id, domain_id, id) ON DELETE CASCADE;


--
-- Name: ingest_event ingest_event_domain_id_kind_schema_version_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.ingest_event
    ADD CONSTRAINT ingest_event_domain_id_kind_schema_version_fkey FOREIGN KEY (domain_id, kind, schema_version) REFERENCES watch_tower.ingest_type(domain_id, kind, schema_version);


--
-- Name: plan_response_journal_subscription plan_response_journal_subscription_consumer_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_response_journal_subscription
    ADD CONSTRAINT plan_response_journal_subscription_consumer_fkey FOREIGN KEY (consumer) REFERENCES watch_tower.record_lifecycle_consumer(id);


--
-- Name: plan_response_journal_subscription plan_response_journal_subscription_source_adapter_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_response_journal_subscription
    ADD CONSTRAINT plan_response_journal_subscription_source_adapter_fkey FOREIGN KEY (source_adapter) REFERENCES watch_tower.plan_source_adapter(id) ON DELETE CASCADE;


--
-- Name: plan_source_binding plan_source_binding_subject_id_domain_id_plan_id_source_ad_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_source_binding
    ADD CONSTRAINT plan_source_binding_subject_id_domain_id_plan_id_source_ad_fkey FOREIGN KEY (subject_id, domain_id, plan_id, source_adapter) REFERENCES watch_tower.timetable_plan(subject_id, domain_id, id, source_adapter) ON UPDATE CASCADE ON DELETE CASCADE;


--
-- Name: plan_source_identity plan_source_identity_subject_id_domain_id_plan_id_source_a_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.plan_source_identity
    ADD CONSTRAINT plan_source_identity_subject_id_domain_id_plan_id_source_a_fkey FOREIGN KEY (subject_id, domain_id, plan_id, source_adapter) REFERENCES watch_tower.timetable_plan(subject_id, domain_id, id, source_adapter) ON UPDATE CASCADE ON DELETE CASCADE;


--
-- Name: record_disposal_subscription record_disposal_subscription_consumer_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_disposal_subscription
    ADD CONSTRAINT record_disposal_subscription_consumer_fkey FOREIGN KEY (consumer) REFERENCES watch_tower.record_lifecycle_consumer(id);


--
-- Name: record_followup record_followup_idempotency_key_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_followup
    ADD CONSTRAINT record_followup_idempotency_key_fkey FOREIGN KEY (idempotency_key) REFERENCES watch_tower.followup_request(idempotency_key) ON DELETE CASCADE;


--
-- Name: record_journal_delivery record_journal_delivery_consumer_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_journal_delivery
    ADD CONSTRAINT record_journal_delivery_consumer_fkey FOREIGN KEY (consumer) REFERENCES watch_tower.record_lifecycle_consumer(id);


--
-- Name: record_journal_delivery record_journal_delivery_subject_id_domain_id_record_id_rev_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_journal_delivery
    ADD CONSTRAINT record_journal_delivery_subject_id_domain_id_record_id_rev_fkey FOREIGN KEY (subject_id, domain_id, record_id, revision) REFERENCES watch_tower.record_revision(subject_id, domain_id, record_id, revision) ON DELETE CASCADE;


--
-- Name: record_journal_subscription record_journal_subscription_consumer_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_journal_subscription
    ADD CONSTRAINT record_journal_subscription_consumer_fkey FOREIGN KEY (consumer) REFERENCES watch_tower.record_lifecycle_consumer(id);


--
-- Name: record_journal_subscription record_journal_subscription_record_type_domain_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_journal_subscription
    ADD CONSTRAINT record_journal_subscription_record_type_domain_id_fkey FOREIGN KEY (record_type, domain_id) REFERENCES watch_tower.timetable_record_type(id, domain_id) ON DELETE CASCADE;


--
-- Name: record_overlap_review record_overlap_review_subject_id_domain_id_candidate_recor_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_overlap_review
    ADD CONSTRAINT record_overlap_review_subject_id_domain_id_candidate_recor_fkey FOREIGN KEY (subject_id, domain_id, candidate_record_id) REFERENCES watch_tower.record(subject_id, domain_id, id) ON DELETE CASCADE;


--
-- Name: record_overlap_review record_overlap_review_subject_id_domain_id_canonical_recor_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_overlap_review
    ADD CONSTRAINT record_overlap_review_subject_id_domain_id_canonical_recor_fkey FOREIGN KEY (subject_id, domain_id, canonical_record_id) REFERENCES watch_tower.record(subject_id, domain_id, id) ON DELETE CASCADE;


--
-- Name: record_revision record_revision_record_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE watch_tower.record_revision
    ADD CONSTRAINT record_revision_record_fkey FOREIGN KEY (subject_id, domain_id, record_id) REFERENCES watch_tower.record(subject_id, domain_id, id) ON DELETE CASCADE;


--
-- Name: record_rule_queue record_rule_queue_subject_id_domain_id_record_id_revision_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_rule_queue
    ADD CONSTRAINT record_rule_queue_subject_id_domain_id_record_id_revision_fkey FOREIGN KEY (subject_id, domain_id, record_id, revision) REFERENCES watch_tower.record_revision(subject_id, domain_id, record_id, revision) ON DELETE CASCADE;


--
-- Name: record_source_erasure_identity record_source_erasure_identit_subject_id_domain_id_record__fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.record_source_erasure_identity
    ADD CONSTRAINT record_source_erasure_identit_subject_id_domain_id_record__fkey FOREIGN KEY (subject_id, domain_id, record_id) REFERENCES watch_tower.record(subject_id, domain_id, id) ON DELETE CASCADE;


ALTER TABLE ONLY watch_tower.recurring_action
    ADD CONSTRAINT recurring_action_followup_role_fkey FOREIGN KEY (domain_id, followup_role)
    REFERENCES watch_tower.followup_role(domain_id, role);


--
-- Name: recurring_action recurring_action_goal_rule_id_domain_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.recurring_action
    ADD CONSTRAINT recurring_action_goal_rule_id_domain_id_fkey FOREIGN KEY (goal_rule_id, domain_id) REFERENCES watch_tower.timetable_goal_rule(id, domain_id);


--
-- Name: rule_decision_result rule_decision_result_domain_id_rule_id_rule_version_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_decision_result
    ADD CONSTRAINT rule_decision_result_domain_id_rule_id_rule_version_fkey FOREIGN KEY (domain_id, rule_id, rule_version) REFERENCES watch_tower.rule_release(domain_id, rule_id, version);


--
-- Name: rule_evaluation_queue rule_evaluation_queue_domain_id_rule_id_rule_version_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_evaluation_queue
    ADD CONSTRAINT rule_evaluation_queue_domain_id_rule_id_rule_version_fkey FOREIGN KEY (domain_id, rule_id, rule_version) REFERENCES watch_tower.rule_release(domain_id, rule_id, version);


--
-- Name: rule_release rule_release_result_consumer_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_release
    ADD CONSTRAINT rule_release_result_consumer_fkey FOREIGN KEY (result_consumer) REFERENCES watch_tower.rule_result_consumer(id);


--
-- Name: rule_result_delivery rule_result_delivery_consumer_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_result_delivery
    ADD CONSTRAINT rule_result_delivery_consumer_id_fkey FOREIGN KEY (consumer_id) REFERENCES watch_tower.rule_result_consumer(id);


--
-- Name: rule_result_delivery rule_result_delivery_decision_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.rule_result_delivery
    ADD CONSTRAINT rule_result_delivery_decision_id_fkey FOREIGN KEY (decision_id) REFERENCES watch_tower.rule_decision_result(decision_id) ON DELETE CASCADE;


--
-- Name: series_batch series_batch_domain_id_kind_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_batch
    ADD CONSTRAINT series_batch_domain_id_kind_fkey FOREIGN KEY (domain_id, kind) REFERENCES watch_tower.series_profile(domain_id, kind);


--
-- Name: series_sample series_sample_domain_id_kind_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE watch_tower.series_sample
    ADD CONSTRAINT series_sample_domain_id_kind_fkey FOREIGN KEY (domain_id, kind) REFERENCES watch_tower.series_profile(domain_id, kind);


--
-- Name: series_sample series_source_connection_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE watch_tower.series_sample
    ADD CONSTRAINT series_source_connection_fkey FOREIGN KEY (subject_id, connection_type, connection_key) REFERENCES watch_tower.source_connection(subject_id, connection_type, connection_key) ON DELETE CASCADE;


--
-- Name: series_source_connection_policy series_source_connection_policy_domain_id_kind_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_source_connection_policy
    ADD CONSTRAINT series_source_connection_policy_domain_id_kind_fkey FOREIGN KEY (domain_id, kind) REFERENCES watch_tower.series_profile(domain_id, kind) ON DELETE CASCADE;


--
-- Name: source_connection source_connection_subject_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.source_connection
    ADD CONSTRAINT source_connection_subject_id_fkey FOREIGN KEY (subject_id) REFERENCES watch_tower.subject(id) ON DELETE CASCADE;


--
-- Name: series_source_policy series_source_policy_domain_id_kind_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.series_source_policy
    ADD CONSTRAINT series_source_policy_domain_id_kind_fkey FOREIGN KEY (domain_id, kind) REFERENCES watch_tower.series_profile(domain_id, kind) ON DELETE CASCADE;


--
-- Name: state_machine_current state_machine_current_definition_owner_domain_id_machine_i_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_machine_current
    ADD CONSTRAINT state_machine_current_definition_owner_domain_id_machine_i_fkey FOREIGN KEY (definition_owner, domain_id, machine_id, definition_version) REFERENCES watch_tower.state_machine_definition(subject_id, domain_id, machine_id, version);


--
-- Name: state_rule_followup state_rule_followup_idempotency_key_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_rule_followup
    ADD CONSTRAINT state_rule_followup_idempotency_key_fkey FOREIGN KEY (idempotency_key) REFERENCES watch_tower.followup_request(idempotency_key) ON DELETE CASCADE;


--
-- Name: state_rule_followup state_rule_followup_subject_id_domain_id_machine_id_defini_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.state_rule_followup
    ADD CONSTRAINT state_rule_followup_subject_id_domain_id_machine_id_defini_fkey FOREIGN KEY (subject_id, domain_id, machine_id, definition_version) REFERENCES watch_tower.state_machine_definition(subject_id, domain_id, machine_id, version);


--
-- Name: timetable_goal_rule timetable_goal_rule_record_type_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_goal_rule
    ADD CONSTRAINT timetable_goal_rule_record_type_fkey FOREIGN KEY (domain_id, record_type) REFERENCES watch_tower.timetable_record_type(domain_id, id);


--
-- Name: timetable_plan_actual_occupancy timetable_plan_actual_occupancy_subject_id_plan_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_actual_occupancy
    ADD CONSTRAINT timetable_plan_actual_occupancy_plan_fkey FOREIGN KEY (subject_id, domain_id, plan_id) REFERENCES watch_tower.timetable_plan(subject_id, domain_id, id) ON DELETE CASCADE;


--
-- Name: timetable_plan timetable_plan_domain_kind_fk; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan
    ADD CONSTRAINT timetable_plan_domain_kind_fk FOREIGN KEY (record_type, domain_id) REFERENCES watch_tower.timetable_record_type(id, domain_id);


--
-- Name: timetable_plan_event_actual timetable_plan_event_actual_subject_id_domain_id_kind_sour_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_event_actual
    ADD CONSTRAINT timetable_plan_event_actual_subject_id_domain_id_kind_sour_fkey FOREIGN KEY (subject_id, domain_id, kind, source_id, event_key) REFERENCES watch_tower.ingest_event_key(subject_id, domain_id, kind, source_id, event_key) ON DELETE CASCADE;


--
-- Name: timetable_plan_event_actual timetable_plan_event_actual_subject_id_domain_id_plan_id_r_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_event_actual
    ADD CONSTRAINT timetable_plan_event_actual_subject_id_domain_id_plan_id_r_fkey FOREIGN KEY (subject_id, domain_id, plan_id, record_type) REFERENCES watch_tower.timetable_plan(subject_id, domain_id, id, record_type);


--
-- Name: timetable_plan_item_actual timetable_plan_item_actual_item_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_item_actual
    ADD CONSTRAINT timetable_plan_item_actual_item_fkey FOREIGN KEY (subject_id, domain_id, item_id) REFERENCES watch_tower.timetable_record_item(subject_id, domain_id, id) ON DELETE CASCADE;


--
-- Name: timetable_plan_item_actual timetable_plan_item_actual_subject_id_plan_id_plan_revisio_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_item_actual
    ADD CONSTRAINT timetable_plan_item_actual_revision_fkey FOREIGN KEY (subject_id, domain_id, plan_id, plan_revision) REFERENCES watch_tower.timetable_plan_revision(subject_id, domain_id, plan_id, revision) ON DELETE CASCADE;


--
--
-- Name: timetable_plan timetable_plan_recurring_action_fk; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan
    ADD CONSTRAINT timetable_plan_recurring_action_fk FOREIGN KEY (subject_id, domain_id, recurring_action_id) REFERENCES watch_tower.recurring_action(subject_id, domain_id, id);


--
-- Name: timetable_plan_revision timetable_plan_revision_subject_id_plan_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan_revision
    ADD CONSTRAINT timetable_plan_revision_plan_fkey FOREIGN KEY (subject_id, domain_id, plan_id) REFERENCES watch_tower.timetable_plan(subject_id, domain_id, id) ON DELETE CASCADE;


--
-- Name: timetable_plan timetable_plan_source_adapter_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_plan
    ADD CONSTRAINT timetable_plan_source_adapter_fkey FOREIGN KEY (source_adapter) REFERENCES watch_tower.plan_source_adapter(id);


--
-- Name: timetable_record_item timetable_record_item_subject_id_domain_id_record_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower; Owner: -
--

ALTER TABLE ONLY watch_tower.timetable_record_item
    ADD CONSTRAINT timetable_record_item_subject_id_domain_id_record_id_fkey FOREIGN KEY (subject_id, domain_id, record_id) REFERENCES watch_tower.record(subject_id, domain_id, id) ON DELETE CASCADE;


-- Keep plain PostgreSQL usable and enable partitioned event storage where available.
SET LOCAL search_path = public;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_available_extensions WHERE name='timescaledb') THEN
        CREATE EXTENSION IF NOT EXISTS timescaledb;
    END IF;
    IF EXISTS (SELECT FROM pg_extension WHERE extname='timescaledb') THEN
        PERFORM create_hypertable('watch_tower.ingest_event','occurred_at',
            chunk_time_interval=>interval '1 day',if_not_exists=>true);
    END IF;
END $$;
