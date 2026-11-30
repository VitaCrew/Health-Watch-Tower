-- Test-only schema for remaining provider regression fixtures.
SET LOCAL check_function_bodies = false;
SET LOCAL search_path = '';

--
-- Name: watch_tower_connectors; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA watch_tower_connectors;


--
-- Name: delete_wearable_series_with_record(); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.delete_wearable_series_with_record() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    DELETE FROM watch_tower.series_sample
     WHERE (subject_id,domain_id,kind,source_id)=(OLD.subject_id,'health',
         CASE
             WHEN OLD.kind='heart_rate' THEN 'wearable.heart_rate'
             WHEN OLD.kind='metric' AND OLD.payload->>'metric' IN ('hrv','hrv_sample','hrv_sdnn') THEN 'wearable.hrv'
         END,
         watch_tower_connectors.series_source_key(OLD.provider,OLD.source,OLD.source_id));
    RETURN OLD;
END $$;


--
-- Name: delete_wearable_session_derivatives(); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.delete_wearable_session_derivatives() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF watch_tower_connectors.wearable_projection_identity(OLD.id,OLD.record_type,OLD.payload) IS NOT NULL THEN
        PERFORM watch_tower_connectors.purge_workout_gps_derivatives(
            OLD.subject_id,OLD.payload->>'provider',OLD.payload->>'source',OLD.payload->>'source_id');
    END IF;
    RETURN NULL;
END $$;



--
-- Name: dispose_wearable_record_source(watch_tower.record); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.dispose_wearable_record_source(p_record watch_tower.record) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    source_provider text := p_record.payload->>'provider';
    source_kind text := p_record.payload->>'provider_kind';
    source_name text := p_record.payload->>'source';
    source_id_value text := p_record.payload->>'source_id';
BEGIN
    IF watch_tower_connectors.wearable_record_erasure_identity(p_record) IS NULL THEN RETURN; END IF;

    DELETE FROM watch_tower_connectors.wearable_record w
    WHERE (w.subject_id,w.provider,w.kind,w.source,w.source_id)=
          (p_record.subject_id,source_provider,source_kind,source_name,source_id_value);

    IF source_kind<>'workout' THEN RETURN; END IF;

    -- FIT work is shared by rows representing the same activity on this provider.
    IF NOT EXISTS (
        SELECT FROM watch_tower_connectors.wearable_record w
        WHERE (w.subject_id,w.provider,w.kind,w.source_id)=(p_record.subject_id,source_provider,'workout',source_id_value)
    ) THEN
        DELETE FROM watch_tower_connectors.wearable_fit_job j
        WHERE (j.subject_id,j.provider,j.activity_id)=(p_record.subject_id,source_provider,source_id_value);
    END IF;

    DELETE FROM watch_tower.series_sample
    WHERE (subject_id,domain_id,kind,source_id)=(p_record.subject_id,p_record.domain_id,'wearable.gps',
          watch_tower_connectors.series_source_key(source_provider,source_name,source_id_value));
    PERFORM watch_tower_connectors.purge_workout_gps_derivatives(
        p_record.subject_id,source_provider,source_name,source_id_value
    );
END $$;


--
-- Name: health_connect_daily_intensity(text, date, date, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.health_connect_daily_intensity(owner_id text, first_day date, last_day date, origin text) RETURNS TABLE(subject_id text, provider text, kind text, source text, local_day text, timezone text, calculated_by text, stats jsonb, modified_at timestamp with time zone)
    LANGUAGE sql STABLE
    AS $$
WITH days AS (
    SELECT s.id, s.timezone, first_day + day.number AS date,
           (first_day + day.number)::timestamp AT TIME ZONE s.timezone AS starts,
           (first_day + day.number + 1)::timestamp AT TIME ZONE s.timezone AS ends
    FROM watch_tower.subject s
    CROSS JOIN generate_series(0,last_day-first_day) AS day(number)
    WHERE s.id=owner_id
), coverage AS (
    SELECT d.id, r.source, d.date, d.timezone, max(r.modified_at) AS modified_at,
           range_agg(piece.span) AS covered,
           range_agg(piece.span) FILTER (WHERE r.payload#>'{provider_data,intensity_code}'='1'::jsonb) AS vigorous
    FROM days d
    JOIN watch_tower_connectors.wearable_record r
      ON r.subject_id=d.id AND r.started_at<d.ends AND r.ended_at>d.starts
    CROSS JOIN LATERAL (
        SELECT tstzrange(GREATEST(r.started_at,d.starts), LEAST(r.ended_at,d.ends), '[)') AS span
    ) piece
    WHERE r.provider='health_connect' AND r.kind='metric'
      AND r.payload->>'metric'='activity_intensity'
      AND r.payload#>'{provider_data,intensity_code}' IN ('0'::jsonb,'1'::jsonb)
      AND r.started_at<r.ended_at AND d.starts<d.ends
      AND (origin IS NULL OR r.source=origin)
    GROUP BY d.id, r.source, d.date, d.timezone
), totals AS (
    SELECT c.*,
           (SELECT sum(extract(epoch FROM upper(span)-lower(span))) FROM unnest(c.covered) AS span) AS duration,
           COALESCE((SELECT sum(extract(epoch FROM upper(span)-lower(span))) FROM unnest(c.vigorous) AS span),0) AS vigorous_duration
    FROM coverage c
)
SELECT t.id, 'health_connect'::text, 'activity'::text, t.source, t.date::text, t.timezone, 'connector'::text,
       jsonb_build_object('moderate_seconds', t.duration-t.vigorous_duration,
                          'vigorous_seconds', t.vigorous_duration,
                          'activity_intensity_seconds', t.duration,
                          'weighted_intensity_minutes', round((t.duration+t.vigorous_duration)/60, 2)),
       t.modified_at
FROM totals t
$$;


--
-- Name: connector_state_record_permitted(text, text, text, boolean); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.connector_state_record_permitted(p_subject text, p_domain text, p_reference text, p_tombstone boolean DEFAULT false) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    WITH reference AS (
        SELECT 'record:'||encode(convert_to(p_domain,'UTF8'),'hex')||':' AS prefix
    ), identity AS (
        SELECT substr(p_reference,length(prefix)+1) AS id
        FROM reference WHERE starts_with(p_reference,prefix) AND length(p_reference)>length(prefix)
    )
    SELECT EXISTS (
        SELECT FROM identity i
        LEFT JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=(p_subject,p_domain,i.id)
        WHERE r.erasure_requested_at IS NULL AND (r.deleted_at IS NULL OR p_tombstone)
          AND CASE WHEN r.id IS NOT NULL THEN watch_tower.record_source_access_allowed(p_subject,p_domain,i.id,r.payload)
                   ELSE NOT EXISTS (
                       SELECT FROM watch_tower.record_source_access_policy policy
                       WHERE policy.domain_filter IN ('',p_domain) AND starts_with(i.id,policy.record_id_prefix)
                   ) END
    );
$$;


--
-- Name: connector_state_series_permitted(text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.connector_state_series_permitted(p_subject text, p_fact jsonb) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT watch_tower_connectors.wearable_series_permitted(p_subject,p_fact->>'provider',p_fact->>'series_kind')
       AND NOT coalesce(p_fact->>'series_kind'='gps'
           AND watch_tower_connectors.wearable_session_is_erased(p_subject,p_fact->>'provider','workout',
               p_fact->>'source',p_fact->>'source_id'),false)
       AND EXISTS (
           SELECT FROM watch_tower.series_profile r
           WHERE (r.domain_id,r.kind)=('health','wearable.'||(p_fact->>'series_kind'))
             AND (p_fact->>'bucket_start')::timestamptz>=now()-r.retention
       );
$$;


--
-- Name: lock_wearable_record_access(text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.lock_wearable_record_access(p_subject text, p_domain text, p_record text, p_payload jsonb) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM FROM watch_tower_connectors.device_connection
    WHERE (subject_id,provider)=(p_subject,p_payload->>'provider') FOR SHARE;
    RETURN FOUND AND watch_tower_connectors.wearable_record_access(p_subject,p_domain,p_record,p_payload);
END $$;


--
-- Name: lock_wearable_record_disposal(text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.lock_wearable_record_disposal(p_subject text, p_domain text, p_record text, p_context jsonb) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    payload jsonb := p_context->'payload';
    provider text := payload->>'provider';
BEGIN
    IF p_domain<>'health'
       OR watch_tower_connectors.wearable_projection_identity(p_record,p_context->>'record_type',payload) IS NULL
    THEN RETURN true; END IF;

    IF (p_context->>'wait')::boolean THEN
        PERFORM pg_advisory_xact_lock(hashtext(p_subject),hashtext(provider));
        RETURN true;
    END IF;
    RETURN pg_try_advisory_xact_lock(hashtext(p_subject),hashtext(provider));
END $$;


--
-- Name: mark_wearable_series_dirty(text, text, text, timestamp with time zone, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.mark_wearable_series_dirty(p_subject text, p_domain text, p_kind text, p_time timestamp with time zone, p_provenance jsonb) RETURNS void
    LANGUAGE sql
    AS $$
    INSERT INTO watch_tower_connectors.wearable_series_dirty_bucket
        (subject_id,series_kind,provider,source,source_id,bucket_start)
    SELECT p_subject,split_part(p_kind,'.',2),p_provenance->>'provider',
           p_provenance->>'source',p_provenance->>'source_id',
           date_bin(CASE WHEN p_kind='wearable.hrv' THEN interval '1 hour' ELSE interval '5 minutes' END,
                    p_time,timestamptz 'epoch')
    WHERE EXISTS (SELECT FROM watch_tower.subject WHERE id=p_subject AND lifecycle_state='active')
    ON CONFLICT DO NOTHING;
$$;


--
-- Name: process_dirty_wearable_series(integer); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.process_dirty_wearable_series(p_limit integer DEFAULT 500) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE item record; processed integer := 0;
BEGIN
    FOR item IN
        SELECT subject_id,series_kind,provider,source,source_id,bucket_start
          FROM watch_tower_connectors.wearable_series_dirty_bucket
         ORDER BY queued_at
         LIMIT greatest(1,least(p_limit,5000))
         FOR UPDATE SKIP LOCKED
    LOOP
        CONTINUE WHEN NOT watch_tower_connectors.try_lock_gps_source(item.subject_id,item.series_kind,item.provider);
        DELETE FROM watch_tower_connectors.wearable_series_dirty_bucket
         WHERE (subject_id,series_kind,provider,source,source_id,bucket_start)=
               (item.subject_id,item.series_kind,item.provider,item.source,item.source_id,item.bucket_start);
        IF item.series_kind<>'gps' OR NOT watch_tower_connectors.wearable_session_is_erased(
            item.subject_id,item.provider,'workout',item.source,item.source_id
        ) THEN
            PERFORM watch_tower_connectors.rebuild_wearable_series_bucket(
                item.subject_id,item.series_kind,item.provider,item.source,item.source_id,item.bucket_start);
        END IF;
        processed := processed+1;
    END LOOP;
    RETURN processed;
END $$;


CREATE FUNCTION watch_tower_connectors.validate_strength_targets(p_payload jsonb) RETURNS jsonb
    LANGUAGE plpgsql IMMUTABLE
    AS $$
BEGIN
    IF (p_payload->>'target_sets')::integer < (p_payload->>'sets')::integer THEN
        RAISE check_violation USING MESSAGE='target sets must cover the logged sets';
    END IF;
    RETURN p_payload;
END $$;


--
-- Name: purge_expired_wearable_series(timestamp with time zone); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.purge_expired_wearable_series(p_now timestamp with time zone DEFAULT now()) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
DECLARE affected bigint := 0; deleted bigint;
BEGIN
    WITH expired AS (
        SELECT r.ctid FROM watch_tower_connectors.wearable_workout_route r
          JOIN watch_tower_connectors.wearable_record w
            ON (r.subject_id,r.provider,r.kind,r.source,r.source_id)=
               (w.subject_id,w.provider,w.kind,w.source,w.source_id)
         WHERE w.started_at < p_now-(SELECT retention FROM watch_tower.series_profile WHERE (domain_id,kind)=('health','wearable.gps'))
         ORDER BY w.started_at LIMIT 2000 FOR UPDATE OF r SKIP LOCKED
    ) DELETE FROM watch_tower_connectors.wearable_workout_route r USING expired e WHERE r.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT t.ctid FROM watch_tower_connectors.google_workout_tcx t
          JOIN watch_tower_connectors.wearable_record w
            ON (t.subject_id,t.provider,t.kind,t.source,t.source_id)=
               (w.subject_id,w.provider,w.kind,w.source,w.source_id)
         WHERE t.route_points IS NOT NULL
           AND w.started_at < p_now-(SELECT retention FROM watch_tower.series_profile WHERE (domain_id,kind)=('health','wearable.gps'))
         ORDER BY w.started_at LIMIT 2000 FOR UPDATE OF t SKIP LOCKED
    ) UPDATE watch_tower_connectors.google_workout_tcx t SET route_points=NULL FROM expired e WHERE t.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT f.ctid FROM watch_tower_connectors.wearable_fit f
          JOIN watch_tower_connectors.wearable_record w
            ON w.subject_id=f.subject_id AND w.provider=f.provider
           AND w.kind='workout' AND w.source_id=f.activity_id
         WHERE w.ended_at < p_now-(SELECT retention FROM watch_tower.series_profile WHERE (domain_id,kind)=('health','wearable.gps'))
         ORDER BY w.ended_at LIMIT 2000 FOR UPDATE OF f SKIP LOCKED
    ) DELETE FROM watch_tower_connectors.wearable_fit f USING expired e WHERE f.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT s.ctid FROM watch_tower_connectors.garmin_workout_samples s
          JOIN watch_tower_connectors.wearable_record w
            ON w.subject_id=s.subject_id AND w.provider=s.provider AND w.kind=s.kind
           AND w.source=s.source AND w.source_id=s.source_id
         WHERE w.ended_at < p_now-(SELECT retention FROM watch_tower.series_profile WHERE (domain_id,kind)=('health','wearable.gps'))
         ORDER BY w.ended_at LIMIT 2000 FOR UPDATE OF s SKIP LOCKED
    ) DELETE FROM watch_tower_connectors.garmin_workout_samples s USING expired e WHERE s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    RETURN affected;
END $$;


--
-- Name: purge_workout_gps_derivatives(text, text, text, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.purge_workout_gps_derivatives(p_subject text, p_provider text, p_source text, p_source_id text) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    DELETE FROM watch_tower_connectors.wearable_series_dirty_bucket
    WHERE (subject_id,series_kind,provider,source,source_id)=(p_subject,'gps',p_provider,p_source,p_source_id);
    DELETE FROM watch_tower_connectors.wearable_series_summary
    WHERE (subject_id,series_kind,provider,source,source_id)=(p_subject,'gps',p_provider,p_source,p_source_id);
    DELETE FROM watch_tower_connectors.wearable_series_bucket_revision
    WHERE (subject_id,series_kind,provider,source,source_id)=(p_subject,'gps',p_provider,p_source,p_source_id);
    DELETE FROM watch_tower_connectors.wearable_series_state_outbox
    WHERE (subject_id,series_kind,provider,source,source_id)=(p_subject,'gps',p_provider,p_source,p_source_id);
END $$;


--
-- Name: rebuild_wearable_series_bucket(text, text, text, text, text, timestamp with time zone); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.rebuild_wearable_series_bucket(p_subject text, p_kind text, p_provider text, p_source text, p_source_id text, p_bucket timestamp with time zone) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    bucket_width integer := CASE p_kind WHEN 'heart_rate' THEN 300 WHEN 'hrv' THEN 3600 ELSE 300 END;
    count_value integer; min_value numeric; max_value numeric; avg_value numeric;
    distance_value double precision; first_at timestamptz; last_at timestamptz; next_revision bigint;
BEGIN
    IF p_kind IN ('heart_rate','hrv') THEN
        SELECT count(*)::integer,min(measurement),max(measurement),avg(measurement),min(occurred_at),max(occurred_at)
          INTO count_value,min_value,max_value,avg_value,first_at,last_at
          FROM watch_tower.series_sample
          CROSS JOIN LATERAL (VALUES (
              CASE p_kind WHEN 'heart_rate' THEN value::numeric ELSE (value->>'value_ms')::numeric END
          )) AS sample(measurement)
         WHERE (subject_id,domain_id,kind,source_id)=
               (p_subject,'health','wearable.'||p_kind,watch_tower_connectors.series_source_key(p_provider,p_source,p_source_id))
           AND occurred_at >= p_bucket AND occurred_at < p_bucket + make_interval(secs=>bucket_width);
    ELSE
        WITH points AS (
            SELECT occurred_at AS sampled_at,sample_key::integer AS point_index,
                   (value->>'latitude')::double precision AS latitude,
                   (value->>'longitude')::double precision AS longitude,
                   (value->>'accuracy_m')::double precision AS accuracy_m
              FROM watch_tower.series_sample
             WHERE (subject_id,domain_id,kind,source_id)=
                   (p_subject,'health','wearable.gps',watch_tower_connectors.series_source_key(p_provider,p_source,p_source_id))
               AND occurred_at < p_bucket + make_interval(secs=>bucket_width)
        ), ordered AS (
            SELECT sampled_at,point_index,latitude,longitude,accuracy_m,
                   lag(sampled_at) OVER (ORDER BY sampled_at,point_index) AS prev_at,
                   lag(latitude) OVER (ORDER BY sampled_at,point_index) AS prev_lat,
                   lag(longitude) OVER (ORDER BY sampled_at,point_index) AS prev_lon,
                   lag(accuracy_m) OVER (ORDER BY sampled_at,point_index) AS prev_accuracy
              FROM points
        ), segments AS (
            SELECT *, 2*6371000*asin(sqrt(least(1.0,
                     power(sin(radians(latitude-prev_lat)/2),2)+cos(radians(prev_lat))*cos(radians(latitude))*
                     power(sin(radians(longitude-prev_lon)/2),2)))) AS segment_m
              FROM ordered
             WHERE sampled_at >= p_bucket
        )
        SELECT count(*)::integer,NULL::numeric,NULL::numeric,NULL::numeric,
               coalesce(sum(segment_m) FILTER (
                   WHERE prev_at IS NOT NULL
                     AND sampled_at-prev_at <= interval '120 seconds'
                     AND (accuracy_m IS NULL OR accuracy_m <= 50)
                     AND (prev_accuracy IS NULL OR prev_accuracy <= 50)
                     AND segment_m > greatest(5.0,coalesce(accuracy_m,0)+coalesce(prev_accuracy,0))
                     AND segment_m / greatest(extract(epoch FROM sampled_at-prev_at),1) <= 15
               ),0),min(sampled_at),max(sampled_at)
          INTO count_value,min_value,max_value,avg_value,distance_value,first_at,last_at
          FROM segments;
    END IF;

    INSERT INTO watch_tower_connectors.wearable_series_bucket_revision
        (subject_id,series_kind,provider,source,source_id,bucket_start,revision)
    VALUES(p_subject,p_kind,p_provider,p_source,p_source_id,p_bucket,1)
    ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start)
    DO UPDATE SET revision=watch_tower_connectors.wearable_series_bucket_revision.revision+1
    RETURNING revision INTO next_revision;

    IF count_value=0 THEN
        DELETE FROM watch_tower_connectors.wearable_series_summary
         WHERE subject_id=p_subject AND series_kind=p_kind AND provider=p_provider AND source=p_source
           AND source_id=p_source_id AND bucket_start=p_bucket;
    ELSE
        INSERT INTO watch_tower_connectors.wearable_series_summary
            (subject_id,series_kind,provider,source,source_id,bucket_start,bucket_seconds,sample_count,
             min_value,max_value,average_value,distance_m,first_sample_at,last_sample_at,revision,updated_at)
        VALUES(p_subject,p_kind,p_provider,p_source,p_source_id,p_bucket,bucket_width,count_value,
             min_value,max_value,avg_value,distance_value,first_at,last_at,next_revision,now())
        ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start) DO UPDATE SET
             sample_count=excluded.sample_count,min_value=excluded.min_value,max_value=excluded.max_value,
             average_value=excluded.average_value,distance_m=excluded.distance_m,
             first_sample_at=excluded.first_sample_at,last_sample_at=excluded.last_sample_at,
             revision=excluded.revision,updated_at=now();
    END IF;

    DELETE FROM watch_tower_connectors.wearable_series_state_outbox
     WHERE subject_id=p_subject AND series_kind=p_kind AND provider=p_provider AND source=p_source
       AND source_id=p_source_id AND bucket_start=p_bucket AND delivered_at IS NULL;
    INSERT INTO watch_tower_connectors.wearable_series_state_outbox
        (event_id,subject_id,series_kind,provider,source,source_id,bucket_start,revision)
    VALUES('series:'||length(p_subject)||':'||p_subject||':'||p_kind||':'||length(p_provider)||':'||p_provider||':'||
           length(p_source)||':'||p_source||':'||length(p_source_id)||':'||p_source_id||':'||
           extract(epoch from p_bucket)::bigint||':'||next_revision,
           p_subject,p_kind,p_provider,p_source,p_source_id,p_bucket,next_revision)
    ON CONFLICT(event_id) DO NOTHING;
END $$;


--
-- Name: samsung_record_scope(text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.samsung_record_scope(record_kind text, payload jsonb) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT CASE WHEN record_kind = 'metric' THEN 'metric:' || (payload->>'metric') ELSE record_kind END
$$;


--
-- Name: samsung_record_uid(text, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.samsung_record_uid(record_kind text, source_id text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $_$
    SELECT CASE
        WHEN record_kind = 'heart_rate' THEN source_id
        WHEN starts_with(record_kind, 'metric:') THEN
            CASE WHEN right(source_id, char_length(record_kind) - 6) = substring(record_kind FROM 7)
                THEN left(source_id, char_length(source_id) - char_length(record_kind) + 6)
            END
        ELSE substring(source_id FROM '^(.*):[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:[.][0-9]+)?Z$')
    END
$_$;


--
-- Name: series_source_key(text, text, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.series_source_key(provider text, source text, original_id text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT 'wearable:'||encode(sha256(convert_to(jsonb_build_array(provider,source,original_id)::text,'UTF8')),'hex');
$$;


--
-- Name: skip_erased_wearable_session(); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.skip_erased_wearable_session() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF watch_tower_connectors.wearable_session_is_erased(NEW.subject_id,NEW.provider,NEW.kind,NEW.source,NEW.source_id)
    THEN RETURN NULL; END IF;
    RETURN NEW;
END $$;


--
-- Name: sync_batch_source_key(jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.sync_batch_source_key(p_key jsonb) RETURNS bytea
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT sha256(convert_to(p_key::text, 'UTF8'));
$$;


--
-- Name: sync_batch_source_permitted(text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.sync_batch_source_permitted(p_subject text, p_stream jsonb) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (
        SELECT
        FROM watch_tower_connectors.sync_batch_source_scope s
        JOIN watch_tower_connectors.device_connection c ON c.subject_id=s.subject_id
        WHERE s.subject_id=p_subject AND s.sequence=(p_stream->>'sequence')::bigint
          AND c.provider=p_stream->'fact'->>'provider' AND c.state='synced'
          AND cardinality(c.grants)>0 AND s.required_grants <@ c.grants
          AND (cardinality(s.source_key_hashes)=0 OR NOT EXISTS (
              SELECT unnest(s.source_key_hashes)
              EXCEPT
              SELECT watch_tower_connectors.sync_batch_source_key(
                  jsonb_build_array(r.kind,r.source,r.source_id,r.payload->'metric'))
              FROM watch_tower_connectors.wearable_record r
              WHERE (r.subject_id,r.provider)=(c.subject_id,c.provider)
                AND r.kind=ANY(c.grants)
                AND r.started_at >= (p_stream->'fact'->>'window_start')::timestamptz
                AND r.started_at < (p_stream->'fact'->>'window_end')::timestamptz
          ))
    );
$$;


--
-- Name: sync_gps_document(text, text, text, text, jsonb, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.sync_gps_document(p_subject text, p_provider text, p_source text, p_source_id text, p_points jsonb, p_encoding text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    series_key text := watch_tower_connectors.series_source_key(p_provider,p_source,p_source_id);
    samples jsonb;
BEGIN
    IF p_points IS NULL OR jsonb_typeof(p_points)<>'array' THEN
        DELETE FROM watch_tower.series_sample
        WHERE (subject_id,domain_id,kind,source_id)=(p_subject,'health','wearable.gps',series_key);
        RETURN;
    END IF;
    WITH points AS (
        SELECT (ordinality-1)::text AS sample_key,
               to_timestamp((point->>0)::double precision/1000) AS occurred_at,
               jsonb_build_object('latitude',point->1,'longitude',point->2,
                                  'altitude_m',point->3,'accuracy_m',point->4) AS value
        FROM jsonb_array_elements(p_points) WITH ORDINALITY AS raw(point,ordinality)
        WHERE p_encoding='tuple' AND jsonb_typeof(point)='array' AND jsonb_array_length(point)>=3
        UNION ALL
        SELECT (ordinality-1)::text,
               to_timestamp((point->>'timestamp_ms')::double precision/1000),
               jsonb_build_object('latitude',point->'latitude','longitude',point->'longitude',
                                  'altitude_m',nullif(point->>'altitude','')::double precision)
        FROM jsonb_array_elements(p_points) WITH ORDINALITY AS raw(point,ordinality)
        WHERE p_encoding<>'tuple' AND point ? 'timestamp_ms' AND point ? 'latitude' AND point ? 'longitude'
    )
    SELECT coalesce(jsonb_agg(to_jsonb(points)),'[]'::jsonb) INTO samples
    FROM points,watch_tower.series_profile profile
    WHERE (profile.domain_id,profile.kind)=('health','wearable.gps')
      AND points.occurred_at>=now()-profile.retention;
    PERFORM watch_tower.write_series_samples(p_subject,'health','wearable.gps',series_key,samples,
        jsonb_build_object('provider',p_provider,'source',p_source,'source_id',p_source_id,'received_at',now()));
END $$;


--
-- Name: sync_wearable_source_connection(); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.sync_wearable_source_connection() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        INSERT INTO watch_tower.source_connection(subject_id,connection_type,connection_key)
        VALUES (NEW.subject_id,'wearable-device',NEW.provider);
    ELSIF TG_OP='DELETE' THEN
        DELETE FROM watch_tower.source_connection
        WHERE (subject_id,connection_type,connection_key)=(OLD.subject_id,'wearable-device',OLD.provider);
    ELSIF (OLD.subject_id,OLD.provider) IS DISTINCT FROM (NEW.subject_id,NEW.provider) THEN
        UPDATE watch_tower.source_connection
           SET subject_id=NEW.subject_id,connection_key=NEW.provider
         WHERE (subject_id,connection_type,connection_key)=(OLD.subject_id,'wearable-device',OLD.provider);
    END IF;
    RETURN NULL;
END $$;


--
-- Name: sync_wearable_session_to_common_record(); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.normalize_wearable_nutrition(p_provider text,p_metric text,p_data jsonb,p_at timestamptz)
RETURNS jsonb LANGUAGE sql STABLE AS $$
    WITH device AS (
        SELECT nullif(lower(btrim(p_data->>'title')),'') AS title,
               p_data->'value' AS value, p_data->>'unit' AS unit,
               p_data->'nutrients_g' AS grams, p_data->'nutrients' AS nutrients
    ), facts AS (
        SELECT title,
               CASE WHEN unit='kcal' THEN value END AS kcal,
               coalesce(grams->'protein',nutrients->'protein_g') AS protein_g,
               coalesce(grams->'totalCarbohydrate',grams->'carbohydrates',nutrients->'carbs_g') AS carbs_g,
               coalesce(grams->'totalFat',grams->'fat',nutrients->'fat_g') AS fat_g
        FROM device
        WHERE p_provider IN ('health_connect','samsung_health') AND p_metric='nutrition'
        UNION ALL
        SELECT NULL,
               CASE WHEN p_metric='dietary_energy' AND unit='kcal' THEN value END,
               CASE WHEN p_metric='dietary_protein' AND unit='g' THEN value END,
               CASE WHEN p_metric='dietary_carbohydrate' AND unit='g' THEN value END,
               CASE WHEN p_metric='dietary_fat' AND unit='g' THEN value END
        FROM device
        WHERE p_provider='healthkit'
          AND p_metric IN ('dietary_energy','dietary_protein','dietary_carbohydrate','dietary_fat')
    ), nutrients AS (
        SELECT facts.title,
               coalesce(jsonb_object_agg(f.key,f.value) FILTER (
                   WHERE CASE WHEN jsonb_typeof(f.value)='number' THEN (f.value#>>'{}')::numeric>=0 ELSE false END
               ),'{}'::jsonb) AS info
        FROM facts CROSS JOIN LATERAL jsonb_each(to_jsonb(facts)-'title') f
        GROUP BY facts.title
    )
    SELECT jsonb_strip_nulls(jsonb_build_object(
        'title',title,'nutrients',info,
        'meal_count',CASE WHEN p_metric IN ('nutrition','dietary_energy') THEN 1 ELSE 0 END,
        'unresolved_meal',p_metric='nutrition' AND info='{}'::jsonb,
        'source_group',CASE WHEN title IS NOT NULL THEN jsonb_build_array(extract(epoch FROM p_at),title) END,
        'source_quality',(SELECT count(*) FROM jsonb_object_keys(info))
    )) FROM nutrients;
$$;

CREATE FUNCTION watch_tower_connectors.sync_wearable_session_to_common_record() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    mapped_id text;
    record_type text;
    fact jsonb := '{}'::jsonb;
BEGIN
    IF TG_OP='DELETE' THEN
        PERFORM watch_tower.withdraw_record_source_snapshot(OLD.subject_id,'health',
            'wearable:'||OLD.provider||':'||OLD.kind||':'||OLD.source||':'||OLD.source_id,
            'service:connector-wearable');
        RETURN OLD;
    END IF;
    mapped_id := 'wearable:'||NEW.provider||':'||NEW.kind||':'||NEW.source||':'||NEW.source_id;
    record_type := CASE NEW.kind WHEN 'workout' THEN 'exercise' WHEN 'sleep' THEN 'sleep' END;
    IF NEW.kind='metric' THEN
        fact := watch_tower_connectors.normalize_wearable_nutrition(
            NEW.provider,NEW.payload->>'metric',NEW.payload->'provider_data',NEW.started_at);
        IF fact IS NOT NULL THEN record_type := 'nutrition.observation'; END IF;
    END IF;
    IF record_type IS NULL THEN
        IF TG_OP='UPDATE' THEN
            PERFORM watch_tower.withdraw_record_source_snapshot(NEW.subject_id,'health',mapped_id,'service:connector-wearable');
        END IF;
        RETURN NEW;
    END IF;

    PERFORM watch_tower.write_record_source_snapshot(
        NEW.subject_id,'health',mapped_id,record_type,
        NEW.started_at,NEW.started_at,NEW.ended_at,NEW.provider||':'||NEW.source,NEW.source_id,mapped_id,
        fact||jsonb_strip_nulls(jsonb_build_object(
            'provider',NEW.provider,'provider_kind',NEW.kind,'source',NEW.source,'source_id',NEW.source_id,
            'metric',NEW.payload->>'metric')),
        'service:connector-wearable'
    );
    RETURN NEW;
END $$;


--
-- Name: sync_workout_gps_trigger(); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.sync_workout_gps_trigger() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE r record; points jsonb;
BEGIN
    r := CASE WHEN TG_OP='DELETE' THEN OLD ELSE NEW END;
    IF TG_TABLE_NAME='wearable_workout_route' THEN
        points := CASE WHEN TG_OP='DELETE' THEN NULL ELSE r.points END;
        PERFORM watch_tower_connectors.sync_gps_document(r.subject_id,r.provider,r.source,r.source_id,points,'tuple');
    ELSE
        points := CASE WHEN TG_OP='DELETE' THEN NULL ELSE r.route_points END;
        PERFORM watch_tower_connectors.sync_gps_document(r.subject_id,'google_health',r.source,r.source_id,points,'object');
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;


--
-- Name: try_lock_gps_source(text, text, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.try_lock_gps_source(p_subject text, p_kind text, p_provider text) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_kind<>'gps' THEN RETURN true; END IF;
    -- Workers already hold a queue row. Never wait for its provider lock:
    -- source disposal takes that lock before touching any queue rows.
    RETURN pg_try_advisory_xact_lock(hashtext(p_subject),hashtext(p_provider));
END $$;


--
-- Name: visible_connector_state(text, text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.visible_connector_state(p_subject text, p_domain text, p_state jsonb) RETURNS jsonb
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE
    state jsonb := p_state - ARRAY['records','streams','source_facts'];
    visible jsonb;
    facts jsonb := '{}'::jsonb;
    domain_key text := encode(convert_to(p_domain,'UTF8'),'hex');
BEGIN
    IF jsonb_typeof(p_state->'records')='object' THEN
        SELECT coalesce(jsonb_object_agg(key,value),'{}'::jsonb) INTO visible
          FROM jsonb_each(p_state->'records')
         WHERE watch_tower_connectors.connector_state_record_permitted(p_subject,p_domain,key,
                   value->'deleted'='true'::jsonb AND value->'fact'='null'::jsonb);
        state := state||jsonb_build_object('records',visible);
    END IF;
    IF p_domain='health' THEN
        IF jsonb_typeof(p_state#>'{source_facts,series}')='object' THEN
            SELECT coalesce(jsonb_object_agg(key,value),'{}'::jsonb) INTO visible
              FROM jsonb_each(p_state#>'{source_facts,series}')
             WHERE watch_tower_connectors.connector_state_series_permitted(p_subject,value#>'{value,fact}');
            facts := facts||jsonb_build_object('series',visible);
        END IF;
    END IF;
    IF facts<>'{}'::jsonb THEN
        state := state||jsonb_build_object('source_facts',facts);
    END IF;
    IF jsonb_typeof(p_state->'streams')='object' THEN
        SELECT coalesce(jsonb_object_agg(key,value),'{}'::jsonb) INTO visible
          FROM jsonb_each(p_state->'streams')
         WHERE CASE key
             WHEN 'record_revision_applied:'||domain_key THEN
                 watch_tower_connectors.connector_state_record_permitted(p_subject,p_domain,value->>'source_ref',
                     value#>'{fact,deleted}'='true'::jsonb AND value#>'{fact,fact}'='null'::jsonb)
             WHEN 'source_fact_changed:series' THEN
                 p_domain='health' AND watch_tower_connectors.connector_state_series_permitted(p_subject,value->'fact'->'fact')
             WHEN 'normalized_observation_batch_committed' THEN
                 p_domain='health' AND watch_tower_connectors.sync_batch_source_permitted(p_subject,value)
             WHEN 'acute_signal_evaluated' THEN p_domain='health'
             ELSE false
         END;
        state := state||jsonb_build_object('streams',visible);
    END IF;
    RETURN state;
END $$;


--
-- Name: visible_connector_state(jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.visible_connector_state(p_input jsonb) RETURNS jsonb
    LANGUAGE sql STABLE
    AS $$
    SELECT watch_tower_connectors.visible_connector_state(p_input->>'subject_id',p_input->>'domain_id',p_input->'state');
$$;


--
-- Name: wearable_gps_write_allowed(text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_gps_write_allowed(text, text, text, jsonb) RETURNS boolean
    LANGUAGE sql STABLE
    AS $_$
    SELECT NOT coalesce(watch_tower_connectors.wearable_session_is_erased(
        $1,$4->'provenance'->>'provider','workout',
        $4->'provenance'->>'source',$4->'provenance'->>'source_id'
    ),false);
$_$;


--
-- Name: wearable_projection_identity(text, text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_projection_identity(p_id text, p_type text, p_payload jsonb) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT CASE WHEN (p_type,p_payload->>'provider_kind') IN (('exercise','workout'),('sleep','sleep'),('nutrition.observation','metric'))
          AND p_id='wearable:'||(p_payload->>'provider')||':'||(p_payload->>'provider_kind')||
                   ':'||(p_payload->>'source')||':'||(p_payload->>'source_id')
    THEN watch_tower_connectors.wearable_session_identity(p_payload->>'provider',p_payload->>'provider_kind',
                                             p_payload->>'source',p_payload->>'source_id') END;
$$;


--
-- Name: wearable_provider_timestamp(text, boolean); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_provider_timestamp(stamp text, is_instant boolean) RETURNS timestamp with time zone
    LANGUAGE plpgsql STABLE STRICT
    AS $$
BEGIN
    IF is_instant THEN
        RETURN stamp::timestamptz;
    END IF;
    RETURN stamp::timestamp AT TIME ZONE 'UTC';
EXCEPTION
    WHEN invalid_datetime_format OR datetime_field_overflow OR invalid_time_zone_displacement_value THEN
        RETURN NULL;
END;
$$;


--
-- Name: wearable_record_access(text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_record_access(p_subject text, p_domain text, p_record text, p_payload jsonb) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT watch_tower_connectors.wearable_session_permitted(p_subject,p_record,p_payload);
$$;


--
-- Name: wearable_record_erasure_identity(watch_tower.record); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_record_erasure_identity(p_record watch_tower.record) RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT CASE WHEN p_record.domain_id='health'
           THEN watch_tower_connectors.wearable_projection_identity(p_record.id,p_record.record_type,p_record.payload) END;
$$;


--
-- Name: wearable_series_permitted(text, text, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_series_permitted(p_subject text, p_provider text, p_kind text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (
        SELECT FROM watch_tower_connectors.device_connection c
        LEFT JOIN watch_tower_connectors.wearable_oauth_connection o USING(subject_id,provider)
        WHERE (c.subject_id,c.provider)=(p_subject,p_provider) AND c.state='synced'
          AND ((p_kind='heart_rate' AND 'heart_rate'=ANY(c.grants))
            OR (p_kind='hrv' AND ('heart_rate'=ANY(c.grants) OR 'metric'=ANY(c.grants)
                OR (c.provider='garmin' AND coalesce((o.garmin_permissions & 1)<>0,false))))
            OR (p_kind='gps' AND 'workout'=ANY(c.grants)
                AND (c.provider<>'google_health' OR coalesce(o.google_location_granted,false))))
    );
$$;


--
-- Name: wearable_series_source_access(text, text, text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_series_source_access(p_subject text, p_domain text, p_source text, p_context jsonb) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT watch_tower_connectors.wearable_series_permitted(
        p_subject,p_context->'provenance'->>'provider',substr(p_context->>'kind',length('wearable.')+1)
    );
$$;


--
-- Name: wearable_session_identity(text, text, text, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_session_identity(p_provider text, p_kind text, p_source text, p_source_id text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
    AS $$
    SELECT 'wearable-session:'||jsonb_build_array(p_provider,p_kind,p_source,p_source_id)::text;
$$;


--
-- Name: wearable_session_is_erased(text, text, text, text, text); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_session_is_erased(p_subject text, p_provider text, p_kind text, p_source text, p_source_id text) RETURNS boolean
    LANGUAGE plpgsql STABLE STRICT
    AS $$
DECLARE
    record_id text := 'wearable:'||p_provider||':'||p_kind||':'||p_source||':'||p_source_id;
BEGIN
    IF p_kind NOT IN ('workout','sleep','metric') THEN RETURN false; END IF;
    RETURN EXISTS (
        SELECT FROM watch_tower.record_erasure_tombstone t
        WHERE t.record_hash IN (
            watch_tower.record_scope_hash(p_subject,'health',record_id),
            watch_tower.record_source_scope_hash(p_subject,'health',
                watch_tower_connectors.wearable_session_identity(p_provider,p_kind,p_source,p_source_id))
        )
    );
END $$;




--
-- Name: wearable_session_permitted(text, text, jsonb); Type: FUNCTION; Schema: watch_tower_connectors; Owner: -
--

CREATE FUNCTION watch_tower_connectors.wearable_session_permitted(p_subject text, p_id text, p_payload jsonb) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT CASE WHEN p_id LIKE 'wearable:%' THEN EXISTS (
        SELECT FROM watch_tower_connectors.wearable_record w
        JOIN watch_tower_connectors.device_connection c USING(subject_id,provider)
        WHERE (w.subject_id,w.provider,w.kind,w.source,w.source_id)=
              (p_subject,p_payload->>'provider',p_payload->>'provider_kind',
                         p_payload->>'source',p_payload->>'source_id')
          AND p_id='wearable:'||w.provider||':'||w.kind||':'||w.source||':'||w.source_id
          AND (w.kind IN ('sleep','workout') OR (w.kind='metric'
               AND w.payload->>'metric'=p_payload->>'metric'
               AND watch_tower_connectors.normalize_wearable_nutrition(w.provider,w.payload->>'metric',
                        w.payload->'provider_data',w.started_at) IS NOT NULL))
          AND c.state='synced' AND w.kind=ANY(c.grants)
    ) ELSE true END;
$$;


--
-- Name: device_connection; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.device_connection (
    subject_id text NOT NULL,
    provider text NOT NULL,
    generation bigint DEFAULT 1 NOT NULL,
    state text DEFAULT 'pending'::text NOT NULL,
    last_synced_at timestamp with time zone,
    grants text[] DEFAULT '{}'::text[] NOT NULL,
    lease_hash bytea,
    lease_expires_at timestamp with time zone,
    samsung_activity_granted boolean DEFAULT false NOT NULL,
    CONSTRAINT device_connection_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'synced'::text, 'revoked'::text])))
);


--
-- Name: garmin_workout_samples; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.garmin_workout_samples (
    subject_id text NOT NULL,
    provider text DEFAULT 'garmin'::text NOT NULL,
    kind text DEFAULT 'metric'::text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    modified_at timestamp with time zone NOT NULL,
    points jsonb NOT NULL,
    CONSTRAINT garmin_workout_samples_kind_check CHECK ((kind = 'metric'::text)),
    CONSTRAINT garmin_workout_samples_provider_check CHECK ((provider = 'garmin'::text))
);


--
-- Name: google_workout_tcx; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.google_workout_tcx (
    subject_id text NOT NULL,
    provider text DEFAULT 'google_health'::text NOT NULL,
    kind text DEFAULT 'workout'::text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    data bytea,
    byte_count integer GENERATED ALWAYS AS (octet_length(data)) STORED,
    sha256 bytea GENERATED ALWAYS AS (sha256(data)) STORED,
    route_points jsonb,
    telemetry_points jsonb,
    CONSTRAINT google_workout_tcx_kind_check CHECK ((kind = 'workout'::text)),
    CONSTRAINT google_workout_tcx_provider_check CHECK ((provider = 'google_health'::text))
);


--
-- Name: samsung_goals; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.samsung_goals (
    subject_id text NOT NULL,
    provider text DEFAULT 'samsung_health'::text NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    timezone text NOT NULL,
    targets jsonb NOT NULL,
    CONSTRAINT samsung_goals_provider_check CHECK ((provider = 'samsung_health'::text)),
    CONSTRAINT samsung_goals_targets_check CHECK ((jsonb_typeof(targets) = 'array'::text))
);


--
-- Name: samsung_session_revision; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.samsung_session_revision (
    subject_id text NOT NULL,
    provider text DEFAULT 'samsung_health'::text NOT NULL,
    uid text NOT NULL,
    changed_at timestamp with time zone NOT NULL,
    deleted boolean NOT NULL,
    kind text NOT NULL,
    CONSTRAINT samsung_session_revision_kind_check CHECK (((kind = ANY (ARRAY['sleep'::text, 'workout'::text, 'heart_rate'::text])) OR (kind ~ '^metric:[a-z][a-z0-9_]*$'::text))),
    CONSTRAINT samsung_sleep_revision_provider_check CHECK ((provider = 'samsung_health'::text))
);


--
-- Name: snapshot_write_receipt; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.snapshot_write_receipt (
    subject_id text NOT NULL,
    provider text NOT NULL,
    lease_hash bytea NOT NULL,
    request_sha256 text NOT NULL,
    result jsonb NOT NULL,
    committed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT snapshot_write_receipt_request_sha256_check CHECK ((request_sha256 ~ '^[0-9a-f]{64}$'::text))
);


--
-- Name: sync_batch_source_scope; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.sync_batch_source_scope (
    subject_id text NOT NULL,
    domain_id text NOT NULL DEFAULT 'health' CHECK (domain_id='health'),
    machine_id text NOT NULL DEFAULT 'connector-observations' CHECK (machine_id='connector-observations'),
    sequence bigint NOT NULL,
    required_grants text[] NOT NULL,
    source_key_hashes bytea[] NOT NULL
);


--
-- Name: watch_tower_record_outbox; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.watch_tower_record_outbox (
    id bigint NOT NULL,
    subject_id text NOT NULL,
    provider text NOT NULL,
    request_sha256 text NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    lease_owner text,
    lease_until timestamp with time zone,
    delivered_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    run_id uuid,
    CONSTRAINT watch_tower_record_outbox_attempts_check CHECK ((attempts >= 0)),
    CONSTRAINT watch_tower_record_outbox_request_sha256_check CHECK ((request_sha256 ~ '^[0-9a-f]{64}$'::text))
);


--
-- Name: watch_tower_record_outbox_id_seq; Type: SEQUENCE; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE watch_tower_connectors.watch_tower_record_outbox ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME watch_tower_connectors.watch_tower_record_outbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: wearable_record; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_record (
    subject_id text NOT NULL,
    provider text NOT NULL,
    kind text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    started_at timestamp with time zone NOT NULL,
    ended_at timestamp with time zone NOT NULL,
    modified_at timestamp with time zone NOT NULL,
    payload jsonb NOT NULL,
    CONSTRAINT wearable_record_check CHECK ((ended_at >= started_at)),
    CONSTRAINT wearable_record_kind_v2_check CHECK ((kind = ANY (ARRAY['steps'::text, 'heart_rate'::text, 'sleep'::text, 'workout'::text, 'metric'::text])))
);


--
-- Name: wearable_apple_workout_weather; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_apple_workout_weather AS
 SELECT w.subject_id,
    w.provider,
    'metric'::text AS kind,
    w.source,
    ((w.source_id || ':'::text) || weather.metric) AS source_id,
    w.started_at,
    w.ended_at,
    w.modified_at,
    jsonb_build_object('metric', weather.metric, 'provider_data', jsonb_build_object('value', weather.value, 'unit', weather.unit, 'workout_id', w.source_id)) AS payload,
    weather.metric AS metric_name
   FROM (watch_tower_connectors.wearable_record w
     CROSS JOIN LATERAL ( VALUES ('weather_temperature'::text,(w.payload -> 'weather_temperature_c'::text),'째C'::text), ('weather_humidity'::text,(w.payload -> 'weather_humidity_percent'::text),'%'::text)) weather(metric, value, unit))
  WHERE ((w.provider = 'healthkit'::text) AND (w.kind = 'workout'::text) AND (jsonb_typeof(weather.value) = 'number'::text));


--
-- Name: wearable_coros_day_source; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_coros_day_source AS
 SELECT DISTINCT ON (subject_id, source, started_at) subject_id,
    provider,
    source,
    started_at,
    modified_at,
    (payload -> 'provider_data'::text) AS detail
   FROM watch_tower_connectors.wearable_record
  WHERE ((provider = 'coros'::text) AND (kind = 'metric'::text) AND ((payload ->> 'metric'::text) = 'daily_summary'::text))
  ORDER BY subject_id, source, started_at, modified_at DESC, source_id DESC;


--
-- Name: wearable_coros_daily_energy; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_coros_daily_energy AS
 SELECT subject_id,
    provider,
    'activity'::text AS kind,
    source,
    to_char((started_at AT TIME ZONE 'UTC'::text), 'YYYY-MM-DD'::text) AS local_day,
    ''::text AS timezone,
    'provider'::text AS calculated_by,
    jsonb_build_object('total_energy_kcal', (detail -> 'calorie'::text)) AS stats,
    modified_at
   FROM watch_tower_connectors.wearable_coros_day_source
  WHERE
        CASE
            WHEN (jsonb_typeof((detail -> 'calorie'::text)) = 'number'::text) THEN (((detail -> 'calorie'::text))::numeric >= (0)::numeric)
            ELSE false
        END;


--
-- Name: wearable_coros_daily_metrics; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_coros_daily_metrics AS
 SELECT wearable_coros_day_source.subject_id,
    wearable_coros_day_source.provider,
    'metric'::text AS kind,
    wearable_coros_day_source.source,
    ((metric.name || ':'::text) || to_char((wearable_coros_day_source.started_at AT TIME ZONE 'UTC'::text), 'YYYY-MM-DD'::text)) AS source_id,
    wearable_coros_day_source.started_at,
    wearable_coros_day_source.started_at AS ended_at,
    wearable_coros_day_source.modified_at,
    jsonb_build_object('metric', metric.name, 'time_precision', 'provider_calendar_date', 'provider_data', jsonb_strip_nulls(jsonb_build_object('date', to_char((wearable_coros_day_source.started_at AT TIME ZONE 'UTC'::text), 'YYYY-MM-DD'::text), 'value',
        CASE
            WHEN (metric.unit = 's'::text) THEN (value.number * (60)::numeric)
            ELSE value.number
        END, 'unit', metric.unit))) AS payload
   FROM ((watch_tower_connectors.wearable_coros_day_source
     CROSS JOIN ( VALUES ('sleepDuration'::text,'coros_daily_sleep_duration'::text,'s'::text,0,1440), ('ppgHrv'::text,'coros_overnight_hrv'::text,NULL::text,1,NULL::integer)) metric(field, name, unit, minimum, maximum))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (jsonb_typeof((wearable_coros_day_source.detail -> metric.field)) = 'number'::text) THEN ((wearable_coros_day_source.detail -> metric.field))::numeric
                    ELSE NULL::numeric
                END AS number) value)
  WHERE ((value.number = trunc(value.number)) AND (value.number >= (metric.minimum)::numeric) AND ((metric.maximum IS NULL) OR (value.number <= (metric.maximum)::numeric)));


--
-- Name: wearable_daily; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_daily (
    subject_id text NOT NULL,
    provider text NOT NULL,
    kind text NOT NULL,
    source text NOT NULL,
    local_day text NOT NULL,
    timezone text NOT NULL,
    calculated_by text NOT NULL,
    stats jsonb NOT NULL,
    modified_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT wearable_daily_calculated_by_check CHECK ((calculated_by = ANY (ARRAY['provider'::text, 'connector'::text]))),
    CONSTRAINT wearable_daily_kind_check CHECK ((kind = ANY (ARRAY['steps'::text, 'heart_rate'::text, 'activity'::text])))
);


--
-- Name: wearable_oura_polar_daily_energy; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_oura_polar_daily_energy AS
 WITH summaries AS (
         SELECT wearable_record.subject_id,
            wearable_record.provider,
            wearable_record.source,
            wearable_record.source_id,
            wearable_record.modified_at,
            raw.detail,
                CASE
                    WHEN (wearable_record.provider = 'oura'::text) THEN (raw.detail ->> 'day'::text)
                    ELSE COALESCE((raw.detail ->> 'date'::text), "left"((raw.detail ->> 'end_time'::text), 10))
                END AS local_day
           FROM (watch_tower_connectors.wearable_record
             CROSS JOIN LATERAL ( SELECT (wearable_record.payload -> 'provider_data'::text) AS detail) raw)
          WHERE ((wearable_record.provider = ANY (ARRAY['oura'::text, 'polar'::text])) AND (wearable_record.kind = 'metric'::text) AND ((wearable_record.payload ->> 'metric'::text) = 'daily_activity'::text))
        ), latest AS (
         SELECT DISTINCT ON (summaries.subject_id, summaries.provider, summaries.source, summaries.local_day) summaries.subject_id,
            summaries.provider,
            summaries.source,
            summaries.local_day,
            summaries.modified_at,
            summaries.detail
           FROM summaries
          WHERE (summaries.local_day ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'::text)
          ORDER BY summaries.subject_id, summaries.provider, summaries.source, summaries.local_day, summaries.modified_at DESC, summaries.source_id DESC
        )
 SELECT latest.subject_id,
    latest.provider,
    'activity'::text AS kind,
    latest.source,
    latest.local_day,
    ''::text AS timezone,
    'provider'::text AS calculated_by,
    (metrics.stats ||
        CASE
            WHEN (((metrics.stats ->> 'total_energy_kcal'::text))::numeric >= ((metrics.stats ->> 'active_energy_kcal'::text))::numeric) THEN jsonb_build_object('basal_energy_kcal', (((metrics.stats ->> 'total_energy_kcal'::text))::numeric - ((metrics.stats ->> 'active_energy_kcal'::text))::numeric))
            ELSE '{}'::jsonb
        END) AS stats,
    latest.modified_at
   FROM (latest
     CROSS JOIN LATERAL ( SELECT jsonb_object_agg(fields.key, parsed.measurement) AS stats
           FROM (( VALUES (
                        CASE
                            WHEN (latest.provider = 'oura'::text) THEN 'total_calories'::text
                            ELSE 'calories'::text
                        END,'total_energy_kcal'::text,false), ('active_calories'::text,'active_energy_kcal'::text,false), ('distance_from_steps'::text,'step_distance_meters'::text,false), ('inactivity_alert_count'::text,'inactivity_alert_count'::text,false), ('daily_activity'::text,'activity_goal_percent'::text,false), ('active_duration'::text,'active_seconds'::text,true), ('inactive_duration'::text,'inactive_seconds'::text,true)) fields(field, key, is_duration)
             CROSS JOIN LATERAL ( SELECT
                        CASE
                            WHEN (fields.is_duration AND ((latest.detail ->> fields.field) ~ '^(P1D|PT(?=[0-9])([0-9]{1,2}H)?([0-9]{1,2}M)?([0-9]{1,2}(\.[0-9]{1,6})?S)?)$'::text)) THEN EXTRACT(epoch FROM ((latest.detail ->> fields.field))::interval)
                            WHEN ((NOT fields.is_duration) AND (jsonb_typeof((latest.detail -> fields.field)) = 'number'::text)) THEN ((latest.detail -> fields.field))::numeric
                            ELSE NULL::numeric
                        END AS measurement) parsed)
          WHERE (((latest.provider = 'polar'::text) OR (fields.key = ANY (ARRAY['total_energy_kcal'::text, 'active_energy_kcal'::text]))) AND (parsed.measurement >= (0)::numeric) AND ((NOT fields.is_duration) OR (parsed.measurement <= (86400)::numeric)) AND ((fields.key <> 'inactivity_alert_count'::text) OR (parsed.measurement = trunc(parsed.measurement))))) metrics)
  WHERE (metrics.stats IS NOT NULL);


--
-- Name: wearable_daily_energy; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_daily_energy AS
 SELECT wearable_oura_polar_daily_energy.subject_id,
    wearable_oura_polar_daily_energy.provider,
    wearable_oura_polar_daily_energy.kind,
    wearable_oura_polar_daily_energy.source,
    wearable_oura_polar_daily_energy.local_day,
    wearable_oura_polar_daily_energy.timezone,
    wearable_oura_polar_daily_energy.calculated_by,
    wearable_oura_polar_daily_energy.stats,
    wearable_oura_polar_daily_energy.modified_at
   FROM watch_tower_connectors.wearable_oura_polar_daily_energy
UNION ALL
 SELECT wearable_record.subject_id,
    wearable_record.provider,
    'activity'::text AS kind,
    wearable_record.source,
    (data.detail ->> 'local_day'::text) AS local_day,
        CASE
            WHEN ((count(DISTINCT (data.detail ->> 'timezone'::text)) = 1) AND (count((data.detail ->> 'timezone'::text)) = count(*))) THEN min((data.detail ->> 'timezone'::text))
            ELSE ''::text
        END AS timezone,
    'connector'::text AS calculated_by,
    jsonb_build_object('total_energy_kcal', sum(sample.energy), 'cycle_count', count(*), 'day_basis', 'cycle_midpoint') AS stats,
    max(wearable_record.modified_at) AS modified_at
   FROM ((watch_tower_connectors.wearable_record
     CROSS JOIN LATERAL ( SELECT (wearable_record.payload -> 'provider_data'::text) AS detail) data)
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (jsonb_typeof((data.detail -> 'value'::text)) = 'number'::text) THEN ((data.detail -> 'value'::text))::numeric
                    ELSE NULL::numeric
                END AS energy) sample)
  WHERE ((wearable_record.provider = 'whoop'::text) AND (wearable_record.kind = 'metric'::text) AND ((wearable_record.payload ->> 'metric'::text) = 'total_energy'::text) AND ((data.detail ->> 'unit'::text) = 'kcal'::text) AND (sample.energy > (0)::numeric) AND ((data.detail ->> 'local_day'::text) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'::text))
  GROUP BY wearable_record.subject_id, wearable_record.provider, wearable_record.source, (data.detail ->> 'local_day'::text);


--
-- Name: wearable_suunto_daily_energy; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_suunto_daily_energy AS
 SELECT DISTINCT ON (wearable_record.subject_id, wearable_record.source, recorded.local_day) wearable_record.subject_id,
    wearable_record.provider,
    'activity'::text AS kind,
    wearable_record.source,
    recorded.local_day,
    COALESCE((data.detail ->> 'timezone'::text), ''::text) AS timezone,
    'provider'::text AS calculated_by,
    jsonb_build_object('active_energy_kcal', (data.detail -> 'value'::text)) AS stats,
    wearable_record.modified_at
   FROM ((watch_tower_connectors.wearable_record
     CROSS JOIN LATERAL ( SELECT (wearable_record.payload -> 'provider_data'::text) AS detail) data)
     CROSS JOIN LATERAL ( SELECT (data.detail ->> 'date'::text) AS local_day) recorded)
  WHERE ((wearable_record.provider = 'suunto'::text) AND (wearable_record.kind = 'metric'::text) AND ((wearable_record.payload ->> 'metric'::text) = 'daily_energyconsumption'::text) AND (recorded.local_day ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'::text) AND ((data.detail ->> 'unit'::text) = 'kcal'::text) AND
        CASE
            WHEN (jsonb_typeof((data.detail -> 'value'::text)) = 'number'::text) THEN (((data.detail -> 'value'::text))::numeric >= (0)::numeric)
            ELSE false
        END)
  ORDER BY wearable_record.subject_id, wearable_record.source, recorded.local_day, wearable_record.modified_at DESC, wearable_record.started_at DESC, wearable_record.source_id DESC;


--
-- Name: wearable_daily_activity_projection; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_daily_activity_projection AS
 SELECT wearable_daily_energy.subject_id,
    wearable_daily_energy.provider,
    wearable_daily_energy.kind,
    wearable_daily_energy.source,
    wearable_daily_energy.local_day,
    wearable_daily_energy.timezone,
    wearable_daily_energy.calculated_by,
    wearable_daily_energy.stats,
    wearable_daily_energy.modified_at
   FROM watch_tower_connectors.wearable_daily_energy
UNION ALL
 SELECT wearable_suunto_daily_energy.subject_id,
    wearable_suunto_daily_energy.provider,
    wearable_suunto_daily_energy.kind,
    wearable_suunto_daily_energy.source,
    wearable_suunto_daily_energy.local_day,
    wearable_suunto_daily_energy.timezone,
    wearable_suunto_daily_energy.calculated_by,
    wearable_suunto_daily_energy.stats,
    wearable_suunto_daily_energy.modified_at
   FROM watch_tower_connectors.wearable_suunto_daily_energy
UNION ALL
 SELECT latest.subject_id,
    latest.provider,
    'activity'::text AS kind,
    latest.source,
    latest.local_day,
    COALESCE((latest.detail ->> 'timezone'::text), ''::text) AS timezone,
    'provider'::text AS calculated_by,
    (measurements.stats ||
        CASE
            WHEN (energy.total >= energy.active) THEN jsonb_build_object('passive_energy_kcal', (energy.total - energy.active))
            ELSE '{}'::jsonb
        END) AS stats,
    latest.modified_at
   FROM ((( SELECT DISTINCT ON (wearable_record.subject_id, wearable_record.source, dated.local_day) wearable_record.subject_id,
            wearable_record.provider,
            wearable_record.source,
            dated.local_day,
            data.detail,
            wearable_record.modified_at
           FROM ((watch_tower_connectors.wearable_record
             CROSS JOIN LATERAL ( SELECT (wearable_record.payload -> 'provider_data'::text) AS detail) data)
             CROSS JOIN LATERAL ( SELECT (data.detail ->> 'date'::text) AS local_day) dated)
          WHERE ((wearable_record.provider = 'withings'::text) AND (wearable_record.kind = 'metric'::text) AND ((wearable_record.payload ->> 'metric'::text) = 'daily_activity'::text) AND (dated.local_day ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'::text))
          ORDER BY wearable_record.subject_id, wearable_record.source, dated.local_day, wearable_record.modified_at DESC, wearable_record.started_at DESC, wearable_record.source_id DESC) latest
     CROSS JOIN LATERAL ( SELECT jsonb_object_agg(fields.key, (latest.detail -> fields.field)) AS stats
           FROM ( VALUES ('distance'::text,'distance_meters'::text), ('elevation'::text,'floors_climbed'::text), ('active'::text,'active_seconds'::text), ('soft'::text,'light_intensity_seconds'::text), ('moderate'::text,'moderate_intensity_seconds'::text), ('intense'::text,'vigorous_intensity_seconds'::text), ('calories'::text,'active_energy_kcal'::text), ('totalcalories'::text,'total_energy_kcal'::text)) fields(field, key)
          WHERE
                CASE
                    WHEN (jsonb_typeof((latest.detail -> fields.field)) = 'number'::text) THEN (((latest.detail -> fields.field))::numeric >= (0)::numeric)
                    ELSE false
                END) measurements)
     CROSS JOIN LATERAL ( SELECT ((measurements.stats ->> 'total_energy_kcal'::text))::numeric AS total,
            ((measurements.stats ->> 'active_energy_kcal'::text))::numeric AS active) energy)
  WHERE (measurements.stats IS NOT NULL);


--
-- Name: wearable_deleted_document; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_deleted_document (
    subject_id text NOT NULL,
    provider text NOT NULL,
    kind text NOT NULL,
    source_id text NOT NULL,
    CONSTRAINT wearable_deleted_document_provider_check CHECK ((provider = ANY (ARRAY['oura'::text, 'whoop'::text, 'strava'::text])))
);


--
-- Name: wearable_fit; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_fit (
    subject_id text NOT NULL,
    provider text NOT NULL,
    activity_id text NOT NULL,
    data bytea NOT NULL,
    sha256 bytea NOT NULL,
    captured_at timestamp with time zone DEFAULT now() NOT NULL,
    part smallint DEFAULT 0 NOT NULL,
    detail_state text DEFAULT 'pending'::text NOT NULL,
    detail jsonb,
    events_parsed boolean DEFAULT false NOT NULL,
    developer_fields_parsed boolean DEFAULT false NOT NULL,
    devices_parsed boolean DEFAULT false NOT NULL,
    hrv_parsed boolean DEFAULT false NOT NULL,
    compressed_heart_rate_parsed boolean DEFAULT false NOT NULL,
    strength_parsed boolean DEFAULT false NOT NULL,
    splits_parsed boolean DEFAULT false NOT NULL,
    cycling_dynamics_parsed boolean DEFAULT false NOT NULL,
    respiration_parsed boolean DEFAULT false NOT NULL,
    CONSTRAINT wearable_fit_data_check CHECK (((octet_length(data) >= 14) AND (octet_length(data) <= 12582912))),
    CONSTRAINT wearable_fit_detail_state_check CHECK ((detail_state = ANY (ARRAY['pending'::text, 'ready'::text, 'unavailable'::text]))),
    CONSTRAINT wearable_fit_part_check CHECK (((part >= 0) AND (part <= 16))),
    CONSTRAINT wearable_fit_sha256_check CHECK ((octet_length(sha256) = 32))
);


--
-- Name: wearable_oauth_connection; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_oauth_connection (
    subject_id text NOT NULL,
    provider text NOT NULL,
    generation uuid DEFAULT gen_random_uuid() NOT NULL,
    sealed_tokens bytea NOT NULL,
    provider_account_hash bytea,
    garmin_permissions smallint DEFAULT 0 NOT NULL,
    garmin_permissions_observed_at timestamp with time zone,
    garmin_daily_projected boolean DEFAULT false NOT NULL,
    google_location_granted boolean DEFAULT false NOT NULL,
    withings_notify_config bytea,
    withings_notify_state text DEFAULT 'pending'::text NOT NULL,
    withings_notify_next timestamp with time zone DEFAULT now() NOT NULL,
    garmin_retry_after timestamp with time zone,
    linked_at timestamp with time zone DEFAULT clock_timestamp(),
    intervals_activity_granted boolean,
    CONSTRAINT wearable_oauth_connection_garmin_permissions_check CHECK (((garmin_permissions >= 0) AND (garmin_permissions <= 3))),
    CONSTRAINT wearable_oauth_connection_withings_notify_state_check CHECK ((withings_notify_state = ANY (ARRAY['pending'::text, 'active'::text, 'retrying'::text, 'no_scope'::text])))
);


--
-- Name: wearable_oauth_state; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_oauth_state (
    state_hash bytea NOT NULL,
    subject_id text NOT NULL,
    provider text NOT NULL,
    verifier text NOT NULL,
    claimed_at timestamp with time zone,
    expires_at timestamp with time zone NOT NULL
);


--
-- Name: wearable_oura_activity_met; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_oura_activity_met AS
 SELECT r.subject_id,
    r.provider,
    r.kind,
    r.source,
    ((('activity_met:'::text || r.source_id) || ':'::text) || (point.ordinal - 1)) AS source_id,
    sample.at AS started_at,
    sample.at AS ended_at,
    r.modified_at,
    jsonb_build_object('metric', 'activity_met', 'provider_data', jsonb_build_object('date', (raw.detail -> 'day'::text), 'value', point.value, 'unit', 'MET', 'document_id', (raw.detail -> 'id'::text), 'sample_index', (point.ordinal - 1), 'interval_seconds', clock.interval_seconds, 'series_start', (raw.detail #> '{met,timestamp}'::text[]))) AS payload
   FROM ((((watch_tower_connectors.wearable_record r
     CROSS JOIN LATERAL ( SELECT (r.payload -> 'provider_data'::text) AS detail) raw)
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN ((raw.detail #>> '{met,timestamp}'::text[]) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})$'::text) THEN watch_tower_connectors.wearable_provider_timestamp((raw.detail #>> '{met,timestamp}'::text[]), true)
                    ELSE NULL::timestamp with time zone
                END AS at,
                CASE
                    WHEN (jsonb_typeof((raw.detail #> '{met,interval}'::text[])) = 'number'::text) THEN ((raw.detail #> '{met,interval}'::text[]))::numeric
                    ELSE NULL::numeric
                END AS interval_seconds) clock)
     CROSS JOIN LATERAL jsonb_array_elements(
        CASE
            WHEN (jsonb_typeof((raw.detail #> '{met,items}'::text[])) = 'array'::text) THEN (raw.detail #> '{met,items}'::text[])
            ELSE '[]'::jsonb
        END) WITH ORDINALITY point(value, ordinal))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN ((clock.interval_seconds >= 0.000001) AND (clock.interval_seconds <= (86400)::numeric)) THEN (clock.at + make_interval(secs => ((((point.ordinal - 1))::numeric * clock.interval_seconds))::double precision))
                    ELSE NULL::timestamp with time zone
                END AS at) sample)
  WHERE ((r.provider = 'oura'::text) AND (r.kind = 'metric'::text) AND ((r.payload ->> 'metric'::text) = 'daily_activity'::text) AND (sample.at IS NOT NULL) AND
        CASE
            WHEN (jsonb_typeof(point.value) = 'number'::text) THEN ((point.value)::numeric >= (0)::numeric)
            ELSE false
        END);


--
-- Name: wearable_oura_blood_oxygen; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_oura_blood_oxygen AS
 SELECT r.subject_id,
    r.provider,
    r.kind,
    r.source,
    ((metric.name || ':'::text) || r.source_id) AS source_id,
    r.started_at,
    r.ended_at,
    r.modified_at,
    jsonb_build_object('metric', metric.name, 'time_precision', 'provider_calendar_date', 'provider_data', jsonb_build_object('date', (detail.value -> 'day'::text), 'value', sample.number, 'unit', metric.unit, 'document_id', (detail.value -> 'id'::text))) AS payload
   FROM (((watch_tower_connectors.wearable_record r
     CROSS JOIN LATERAL ( SELECT (r.payload -> 'provider_data'::text) AS value) detail)
     CROSS JOIN LATERAL ( VALUES ('oxygen_saturation'::text,'%'::text,(detail.value #> '{spo2_percentage,average}'::text[]),100), ('breathing_disturbance_index'::text,'index'::text,(detail.value -> 'breathing_disturbance_index'::text),NULL::integer)) metric(name, unit, value, maximum))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (jsonb_typeof(metric.value) = 'number'::text) THEN (metric.value)::numeric
                    ELSE NULL::numeric
                END AS number) sample)
  WHERE ((r.provider = 'oura'::text) AND (r.kind = 'metric'::text) AND ((r.payload ->> 'metric'::text) = 'daily_spo2'::text) AND ((detail.value ->> 'day'::text) = to_char((r.started_at AT TIME ZONE 'UTC'::text), 'YYYY-MM-DD'::text)) AND (sample.number >= (0)::numeric) AND ((metric.maximum IS NULL) OR (sample.number <= (metric.maximum)::numeric)));


--
-- Name: wearable_oura_daily_indicators; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_oura_daily_indicators AS
 SELECT r.subject_id,
    r.provider,
    r.kind,
    r.source,
    ((metric.name || ':'::text) || r.source_id) AS source_id,
    local_day.at AS started_at,
    local_day.at AS ended_at,
    r.modified_at,
    jsonb_build_object('metric', metric.name, 'time_precision', 'provider_calendar_date', 'provider_data', jsonb_strip_nulls(jsonb_build_object('date', (detail.value -> 'day'::text), 'value', reading.number, 'unit', metric.unit, 'document_id', (detail.value -> 'id'::text), 'provider_timestamp', (detail.value -> 'timestamp'::text), 'provider_field', metric.field, 'measurement_context', metric.document))) AS payload,
    metric.name AS metric_name
   FROM ((((watch_tower_connectors.wearable_record r
     JOIN ( VALUES ('daily_readiness'::text,'score'::text,'readiness_score'::text,'score'::text,0,100,true), ('daily_readiness'::text,'temperature_deviation'::text,'skin_temperature_deviation'::text,'celsius'::text,NULL::integer,NULL::integer,false), ('daily_readiness'::text,'temperature_trend_deviation'::text,'skin_temperature_trend_deviation'::text,'celsius'::text,NULL::integer,NULL::integer,false), ('daily_stress'::text,'stress_high'::text,'high_stress_duration'::text,'s'::text,0,NULL::integer,true), ('daily_stress'::text,'recovery_high'::text,'high_recovery_duration'::text,'s'::text,0,NULL::integer,true), ('daily_cardiovascular_age'::text,'vascular_age'::text,'vascular_age'::text,'years'::text,18,100,true), ('daily_cardiovascular_age'::text,'pulse_wave_velocity'::text,'pulse_wave_velocity'::text,'m/s'::text,0,NULL::integer,false)) metric(document, field, name, unit, minimum, maximum, whole_number) ON (((r.payload ->> 'metric'::text) = metric.document)))
     CROSS JOIN LATERAL ( SELECT (r.payload -> 'provider_data'::text) AS value) detail)
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN ((detail.value ->> 'day'::text) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'::text) THEN watch_tower_connectors.wearable_provider_timestamp((detail.value ->> 'day'::text), false)
                    ELSE NULL::timestamp with time zone
                END AS at) local_day)
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (jsonb_typeof((detail.value -> metric.field)) = 'number'::text) THEN ((detail.value -> metric.field))::numeric
                    ELSE NULL::numeric
                END AS number) reading)
  WHERE ((r.provider = 'oura'::text) AND (r.kind = 'metric'::text) AND (local_day.at IS NOT NULL) AND (reading.number IS NOT NULL) AND ((metric.minimum IS NULL) OR (reading.number >= (metric.minimum)::numeric)) AND ((metric.maximum IS NULL) OR (reading.number <= (metric.maximum)::numeric)) AND ((NOT metric.whole_number) OR (reading.number = trunc(reading.number))));


--
-- Name: wearable_oura_sleep_samples; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_oura_sleep_samples AS
 SELECT r.subject_id,
    r.provider,
    'metric'::text AS kind,
    r.source,
    ((((series.name || ':'::text) || r.source_id) || ':'::text) || (point.ordinal - 1)) AS source_id,
    sample.at AS started_at,
    sample.at AS ended_at,
    r.modified_at,
    jsonb_build_object('metric', series.name, 'provider_data', jsonb_build_object('value', reading.value, 'unit', series.unit, 'sleep_id', r.source_id, 'sample_index', (point.ordinal - 1), 'interval_seconds', clock.interval_seconds, 'series_start', (series.detail ->> 'timestamp'::text))) AS payload,
    r.started_at AS sleep_started_at,
    r.ended_at AS sleep_ended_at
   FROM (((((watch_tower_connectors.wearable_record r
     CROSS JOIN LATERAL ( VALUES ('sleep_heart_rate'::text,'bpm'::text,(r.payload #> '{provider_data,heart_rate}'::text[]),1,350), ('hrv_rmssd'::text,'ms'::text,(r.payload #> '{provider_data,hrv}'::text[]),0,NULL::integer)) series(name, unit, detail, minimum, maximum))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN ((series.detail ->> 'timestamp'::text) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})$'::text) THEN watch_tower_connectors.wearable_provider_timestamp((series.detail ->> 'timestamp'::text), true)
                    ELSE NULL::timestamp with time zone
                END AS at,
                CASE
                    WHEN (jsonb_typeof((series.detail -> 'interval'::text)) = 'number'::text) THEN ((series.detail -> 'interval'::text))::numeric
                    ELSE NULL::numeric
                END AS interval_seconds) clock)
     CROSS JOIN LATERAL jsonb_array_elements(
        CASE
            WHEN (jsonb_typeof((series.detail -> 'items'::text)) = 'array'::text) THEN (series.detail -> 'items'::text)
            ELSE '[]'::jsonb
        END) WITH ORDINALITY point(item, ordinal))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (jsonb_typeof(point.item) = 'number'::text) THEN (point.item)::numeric
                    ELSE NULL::numeric
                END AS value) reading)
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN ((clock.interval_seconds >= 0.000001) AND (clock.interval_seconds <= (86400)::numeric)) THEN (clock.at + make_interval(secs => ((((point.ordinal - 1))::numeric * clock.interval_seconds))::double precision))
                    ELSE NULL::timestamp with time zone
                END AS at) sample)
  WHERE ((r.provider = 'oura'::text) AND (r.kind = 'sleep'::text) AND (sample.at >= r.started_at) AND (sample.at < r.ended_at) AND (reading.value >= (series.minimum)::numeric) AND ((series.maximum IS NULL) OR (reading.value <= (series.maximum)::numeric)));


--
-- Name: wearable_polar_activity_zones; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_polar_activity_zones AS
 WITH latest AS (
         SELECT DISTINCT ON (r.subject_id, r.source, (data.detail ->> 'date'::text)) r.subject_id,
            r.provider,
            r.source,
            r.modified_at,
            data.detail
           FROM (watch_tower_connectors.wearable_record r
             CROSS JOIN LATERAL ( SELECT (r.payload -> 'provider_data'::text) AS detail) data)
          WHERE ((r.provider = 'polar'::text) AND (r.kind = 'metric'::text) AND ((r.payload ->> 'metric'::text) = 'activity_samples'::text) AND ((data.detail ->> 'date'::text) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'::text))
          ORDER BY r.subject_id, r.source, (data.detail ->> 'date'::text), r.modified_at DESC, r.source_id DESC
        ), points AS (
         SELECT latest.subject_id,
            latest.provider,
            latest.source,
            latest.modified_at,
            latest.detail,
            zone.sample,
            zone.ordinal,
            (zone.sample ->> 'timestamp'::text) AS stamp
           FROM (latest
             CROSS JOIN LATERAL jsonb_array_elements(
                CASE
                    WHEN (jsonb_typeof((latest.detail #> '{activity_zones,samples}'::text[])) = 'array'::text) THEN (latest.detail #> '{activity_zones,samples}'::text[])
                    ELSE '[]'::jsonb
                END) WITH ORDINALITY zone(sample, ordinal))
          WHERE ((zone.sample ->> 'zone'::text) = ANY (ARRAY['SEDENTARY'::text, 'LIGHT'::text, 'SLEEP'::text, 'MODERATE'::text, 'VIGOROUS'::text]))
        )
 SELECT DISTINCT ON (points.subject_id, points.source, parsed.at, clock."precision") points.subject_id,
    points.provider,
    'metric'::text AS kind,
    points.source,
    ((('polar_activity_zone:'::text || clock."precision") || ':'::text) || to_char((parsed.at AT TIME ZONE 'UTC'::text), 'YYYY-MM-DD"T"HH24:MI:SS.US'::text)) AS source_id,
    parsed.at AS started_at,
    parsed.at AS ended_at,
    points.modified_at,
    jsonb_build_object('metric', 'polar_activity_zone', 'time_precision', clock."precision", 'provider_data', jsonb_build_object('zone', (points.sample ->> 'zone'::text), 'timestamp', points.stamp, 'provider_day', (points.detail ->> 'date'::text))) AS payload
   FROM ((points
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (points.stamp ~ '(Z|[+-][0-9]{2}:[0-9]{2})$'::text) THEN 'instant'::text
                    ELSE 'provider_civil_time'::text
                END AS "precision") clock)
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (points.stamp !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]{1,9})?)?(Z|[+-][0-9]{2}:[0-9]{2})?$'::text) THEN NULL::timestamp with time zone
                    ELSE watch_tower_connectors.wearable_provider_timestamp(points.stamp, (clock."precision" = 'instant'::text))
                END AS at) parsed)
  WHERE (parsed.at IS NOT NULL)
  ORDER BY points.subject_id, points.source, parsed.at, clock."precision", points.modified_at DESC, points.ordinal DESC;


--
-- Name: wearable_profile; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_profile (
    subject_id text NOT NULL,
    read_hash bytea NOT NULL,
    control_hash bytea NOT NULL,
    CONSTRAINT wearable_profile_check CHECK ((read_hash <> control_hash))
);


--
-- Name: wearable_series_bucket_revision; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_series_bucket_revision (
    subject_id text NOT NULL,
    series_kind text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    bucket_start timestamp with time zone NOT NULL,
    revision bigint NOT NULL,
    CONSTRAINT wearable_series_bucket_revision_revision_check CHECK ((revision > 0))
);


--
-- Name: wearable_series_dirty_bucket; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_series_dirty_bucket (
    subject_id text NOT NULL,
    series_kind text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    bucket_start timestamp with time zone NOT NULL,
    queued_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT wearable_series_dirty_bucket_series_kind_check CHECK ((series_kind = ANY (ARRAY['heart_rate'::text, 'hrv'::text, 'gps'::text])))
);


--
-- Name: wearable_series_state_outbox; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_series_state_outbox (
    event_id text NOT NULL,
    subject_id text NOT NULL,
    series_kind text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    bucket_start timestamp with time zone NOT NULL,
    revision bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    delivered_at timestamp with time zone
);


--
-- Name: wearable_series_summary; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_series_summary (
    subject_id text NOT NULL,
    series_kind text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    bucket_start timestamp with time zone NOT NULL,
    bucket_seconds integer NOT NULL,
    sample_count integer NOT NULL,
    min_value numeric,
    max_value numeric,
    average_value numeric,
    distance_m double precision,
    first_sample_at timestamp with time zone,
    last_sample_at timestamp with time zone,
    revision bigint DEFAULT 1 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT wearable_series_summary_bucket_seconds_check CHECK ((bucket_seconds > 0)),
    CONSTRAINT wearable_series_summary_sample_count_check CHECK ((sample_count >= 0)),
    CONSTRAINT wearable_series_summary_series_kind_check CHECK ((series_kind = ANY (ARRAY['heart_rate'::text, 'hrv'::text, 'gps'::text])))
);


--
-- Name: wearable_suunto_sleep_metrics; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_suunto_sleep_metrics AS
 SELECT r.subject_id,
    r.provider,
    'metric'::text AS kind,
    r.source,
    ((metric.name || ':'::text) || r.source_id) AS source_id,
    r.started_at,
    r.ended_at,
    r.modified_at,
    jsonb_build_object('metric', metric.name, 'provider_data', jsonb_build_object('value',
        CASE
            WHEN ((metric.unit = '%'::text) AND (value.number <= (1)::numeric)) THEN (value.number * (100)::numeric)
            ELSE value.number
        END, 'unit', metric.unit, 'statistic', metric.statistic, 'sleep_source_id', r.source_id, 'nap', ((r.payload -> 'provider_data'::text) -> 'IsNap'::text), 'interval_start', ((r.payload -> 'provider_data'::text) -> 'BedtimeStart'::text), 'interval_end', ((r.payload -> 'provider_data'::text) -> 'BedtimeEnd'::text))) AS payload
   FROM ((watch_tower_connectors.wearable_record r
     CROSS JOIN ( VALUES ('HRMin'::text,'suunto_sleep_min_heart_rate'::text,'bpm'::text,'min'::text,350), ('HRAvg'::text,'suunto_sleep_average_heart_rate'::text,'bpm'::text,'average'::text,350), ('AvgHRV'::text,'suunto_sleep_hrv_rmssd'::text,'ms'::text,'average'::text,NULL::integer), ('MaxSpo2'::text,'suunto_sleep_max_spo2'::text,'%'::text,'max'::text,100)) metric(field, name, unit, statistic, maximum))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (jsonb_typeof(((r.payload -> 'provider_data'::text) -> metric.field)) = 'number'::text) THEN (((r.payload -> 'provider_data'::text) ->> metric.field))::numeric
                    ELSE NULL::numeric
                END AS number) value)
  WHERE ((r.provider = 'suunto'::text) AND (r.kind = 'sleep'::text) AND (value.number > (0)::numeric) AND ((metric.maximum IS NULL) OR (value.number <= (metric.maximum)::numeric)) AND ((metric.unit <> 'bpm'::text) OR (value.number >= (1)::numeric)));


--
-- Name: wearable_ultrahuman_daily; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_ultrahuman_daily AS
 WITH snapshots AS (
         SELECT wearable_record.subject_id,
            wearable_record.provider,
            wearable_record.source,
            wearable_record.source_id,
            wearable_record.modified_at,
            to_char((wearable_record.started_at AT TIME ZONE 'UTC'::text), 'YYYY-MM-DD'::text) AS local_day,
            (wearable_record.payload ->> 'metric'::text) AS metric,
                CASE
                    WHEN ((wearable_record.payload ->> 'metric'::text) = 'steps'::text) THEN (wearable_record.payload #> '{provider_data,total}'::text[])
                    ELSE (wearable_record.payload #> '{provider_data,value}'::text[])
                END AS measurement
           FROM watch_tower_connectors.wearable_record
          WHERE ((wearable_record.provider = 'ultrahuman'::text) AND (wearable_record.kind = 'metric'::text) AND ((wearable_record.payload ->> 'metric'::text) = ANY (ARRAY['steps'::text, 'active_minutes'::text, 'calories_burned'::text])))
        ), latest AS (
         SELECT DISTINCT ON (snapshots.subject_id, snapshots.source, snapshots.local_day, snapshots.metric) snapshots.subject_id,
            snapshots.provider,
            snapshots.source,
            snapshots.local_day,
            snapshots.metric,
            snapshots.modified_at,
                CASE
                    WHEN (jsonb_typeof(snapshots.measurement) = 'number'::text) THEN (snapshots.measurement)::numeric
                    ELSE NULL::numeric
                END AS value
           FROM snapshots
          ORDER BY snapshots.subject_id, snapshots.source, snapshots.local_day, snapshots.metric, snapshots.modified_at DESC, snapshots.source_id DESC
        )
 SELECT latest.subject_id,
    latest.provider,
    'steps'::text AS kind,
    latest.source,
    latest.local_day,
    ''::text AS timezone,
    'provider'::text AS calculated_by,
    jsonb_build_object('total', latest.value, 'unit', 'steps') AS stats,
    latest.modified_at
   FROM latest
  WHERE ((latest.metric = 'steps'::text) AND ((latest.value >= (0)::numeric) AND (latest.value <= (1000000)::numeric)) AND (latest.value = trunc(latest.value)))
UNION ALL
 SELECT latest.subject_id,
    latest.provider,
    'activity'::text AS kind,
    latest.source,
    latest.local_day,
    ''::text AS timezone,
    'provider'::text AS calculated_by,
    jsonb_object_agg(
        CASE latest.metric
            WHEN 'active_minutes'::text THEN 'exercise_seconds'::text
            ELSE 'total_energy_kcal'::text
        END,
        CASE latest.metric
            WHEN 'active_minutes'::text THEN (latest.value * (60)::numeric)
            ELSE latest.value
        END) AS stats,
    max(latest.modified_at) AS modified_at
   FROM latest
  WHERE (((latest.metric = 'active_minutes'::text) AND ((latest.value >= (0)::numeric) AND (latest.value <= (1440)::numeric))) OR ((latest.metric = 'calories_burned'::text) AND (latest.value >= (0)::numeric)))
  GROUP BY latest.subject_id, latest.provider, latest.source, latest.local_day;


--
-- Name: wearable_withings_intraday_samples; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_withings_intraday_samples AS
 SELECT r.subject_id,
    r.provider,
    r.kind,
    r.source,
    ((metric.name || ':'::text) || r.source_id) AS source_id,
    r.started_at,
    r.ended_at,
    r.modified_at,
    jsonb_build_object('metric', metric.name, 'provider_data', jsonb_build_object('value', sample.number, 'unit', metric.unit, 'measurement_context', 'intraday_activity', 'provider_field', metric.field, 'raw_record_id', r.source_id)) AS payload,
    metric.name AS metric_name
   FROM ((watch_tower_connectors.wearable_record r
     CROSS JOIN ( VALUES ('steps'::text,'step_count'::text,'count'::text,0,NULL::integer), ('elevation'::text,'floors_climbed'::text,'count'::text,0,NULL::integer), ('calories'::text,'active_energy'::text,'kcal'::text,0,NULL::integer), ('distance'::text,'activity_distance'::text,'m'::text,0,NULL::integer), ('stroke'::text,'swimming_stroke_count'::text,'count'::text,0,NULL::integer), ('pool_lap'::text,'swimming_lap_count'::text,'count'::text,0,NULL::integer), ('duration'::text,'activity_duration'::text,'s'::text,0,NULL::integer), ('spo2_auto'::text,'oxygen_saturation'::text,'%'::text,0,100), ('rmssd'::text,'hrv_rmssd'::text,'ms'::text,0,NULL::integer), ('sdnn1'::text,'hrv_sdnn'::text,'ms'::text,0,NULL::integer), ('hrv_quality'::text,'hrv_quality'::text,'score'::text,0,NULL::integer), ('core_body_temperature'::text,'core_body_temperature'::text,'celsius'::text,NULL::integer,NULL::integer), ('rr'::text,'respiratory_rate'::text,'breaths/min'::text,0,NULL::integer), ('chest_movement_rate'::text,'chest_movement_rate'::text,'events/min'::text,0,NULL::integer)) metric(field, name, unit, minimum, maximum))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (jsonb_typeof(((r.payload -> 'provider_data'::text) -> metric.field)) = 'number'::text) THEN (((r.payload -> 'provider_data'::text) -> metric.field))::numeric
                    ELSE NULL::numeric
                END AS number) sample)
  WHERE ((r.provider = 'withings'::text) AND (r.kind = 'metric'::text) AND ((r.payload ->> 'metric'::text) = 'intraday_activity'::text) AND (sample.number IS NOT NULL) AND ((metric.minimum IS NULL) OR (sample.number >= (metric.minimum)::numeric)) AND ((metric.maximum IS NULL) OR (sample.number <= (metric.maximum)::numeric)));


--
-- Name: wearable_withings_sleep_samples; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_withings_sleep_samples AS
 SELECT DISTINCT ON (r.subject_id, r.source, r.source_id, metric.name, sample.at, model.id) r.subject_id,
    r.provider,
    'metric'::text AS kind,
    r.source,
    ((((((metric.name || ':'::text) || r.source_id) || ':'::text) || model.id) || ':'::text) || point.stamp) AS source_id,
    sample.at AS started_at,
    sample.at AS ended_at,
    r.modified_at,
    jsonb_build_object('metric', metric.name, 'provider_data', jsonb_strip_nulls(jsonb_build_object('value', reading.value, 'unit', metric.unit, 'sleep_id', r.source_id, 'model_id', (s.segment -> 'model_id'::text), 'provider_field', metric.field))) AS payload,
    r.started_at AS sleep_started_at,
    r.ended_at AS sleep_ended_at
   FROM ((((((watch_tower_connectors.wearable_record r
     CROSS JOIN LATERAL jsonb_array_elements(
        CASE
            WHEN (jsonb_typeof((r.payload -> 'provider_sleep_segments'::text)) = 'array'::text) THEN (r.payload -> 'provider_sleep_segments'::text)
            ELSE '[]'::jsonb
        END) WITH ORDINALITY s(segment, ordinal))
     CROSS JOIN ( VALUES ('hr'::text,'sleep_heart_rate'::text,'bpm'::text,1,350), ('rr'::text,'respiratory_rate'::text,'breaths/min'::text,0,NULL::integer), ('rmssd'::text,'hrv_rmssd'::text,'ms'::text,0,NULL::integer), ('sdnn_1'::text,'hrv_sdnn'::text,'ms'::text,0,NULL::integer), ('snoring'::text,'snoring_duration'::text,'s'::text,0,NULL::integer), ('hrv_quality'::text,'hrv_quality'::text,'score'::text,0,NULL::integer), ('mvt_score'::text,'bed_movement_score'::text,'score'::text,0,255), ('chest_movement_rate'::text,'chest_movement_rate'::text,'events/min'::text,0,NULL::integer), ('withings_index'::text,'withings_breathing_index'::text,'events/hour'::text,0,NULL::integer), ('breathing_sounds'::text,'breathing_sound_duration'::text,'s'::text,0,NULL::integer)) metric(field, name, unit, minimum, maximum))
     CROSS JOIN LATERAL jsonb_each(
        CASE
            WHEN (jsonb_typeof((s.segment -> metric.field)) = 'object'::text) THEN (s.segment -> metric.field)
            ELSE '{}'::jsonb
        END) point(stamp, value))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (point.stamp ~ '^(0|[1-9][0-9]{0,10})$'::text) THEN to_timestamp(((point.stamp)::bigint)::double precision)
                    ELSE NULL::timestamp with time zone
                END AS at) sample)
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN (jsonb_typeof(point.value) = 'number'::text) THEN (point.value)::numeric
                    ELSE NULL::numeric
                END AS value) reading)
     CROSS JOIN LATERAL ( SELECT COALESCE((s.segment ->> 'model_id'::text), 'unknown'::text) AS id) model)
  WHERE ((r.provider = 'withings'::text) AND (r.kind = 'sleep'::text) AND (sample.at >= r.started_at) AND (sample.at < r.ended_at) AND (reading.value >= (metric.minimum)::numeric) AND ((metric.maximum IS NULL) OR (reading.value <= (metric.maximum)::numeric)))
  ORDER BY r.subject_id, r.source, r.source_id, metric.name, sample.at, model.id, s.ordinal DESC;


--
-- Name: wearable_withings_urine_biomarkers; Type: VIEW; Schema: watch_tower_connectors; Owner: -
--

CREATE VIEW watch_tower_connectors.wearable_withings_urine_biomarkers AS
 SELECT DISTINCT ON (r.subject_id, r.source, r.source_id, metric.name) r.subject_id,
    r.provider,
    r.kind,
    r.source,
    ((r.source_id || ':'::text) || metric.name) AS source_id,
    r.started_at,
    r.ended_at,
    r.modified_at,
    jsonb_build_object('metric', metric.name, 'provider_data', jsonb_build_object('unit', metric.unit, 'value', (reading.mantissa * power((10)::numeric, (reading.exponent)::numeric)), 'measurement', point.value, 'raw_record_id', r.source_id)) AS payload,
    metric.name AS metric_name
   FROM (((watch_tower_connectors.wearable_record r
     CROSS JOIN LATERAL jsonb_array_elements(
        CASE
            WHEN (jsonb_typeof((r.payload #> '{provider_data,measures}'::text[])) = 'array'::text) THEN (r.payload #> '{provider_data,measures}'::text[])
            ELSE '[]'::jsonb
        END) WITH ORDINALITY point(value, ordinal))
     JOIN ( VALUES ('147'::text,'urinary_ph'::text,'pH'::text), ('148'::text,'urine_specific_gravity'::text,'ratio'::text), ('151'::text,'urinary_nitrites'::text,'쨉mol/L'::text), ('204'::text,'urinary_ketones'::text,'mmol/L'::text), ('205'::text,'urinary_vitamin_c'::text,'mmol/L'::text), ('248'::text,'urinary_calcium'::text,'mmol/L'::text), ('249'::text,'urinary_creatinine'::text,'mmol/L'::text), ('251'::text,'urinary_calcium_creatinine_ratio'::text,'mmol/mmol'::text)) metric(code, name, unit) ON (((point.value ->> 'type'::text) = metric.code)))
     CROSS JOIN LATERAL ( SELECT
                CASE
                    WHEN ((jsonb_typeof((point.value -> 'value'::text)) = 'number'::text) AND ((point.value ->> 'value'::text) ~ '^[0-9]{1,19}$'::text)) THEN ((point.value -> 'value'::text))::numeric
                    ELSE NULL::numeric
                END AS mantissa,
                CASE
                    WHEN ((jsonb_typeof((point.value -> 'unit'::text)) = 'number'::text) AND ((point.value ->> 'unit'::text) ~ '^-?([0-9]|1[0-2])$'::text)) THEN ((point.value ->> 'unit'::text))::integer
                    ELSE NULL::integer
                END AS exponent) reading)
  WHERE ((r.provider = 'withings'::text) AND (r.kind = 'metric'::text) AND ((r.payload ->> 'metric'::text) = 'measurements'::text) AND (jsonb_typeof((point.value -> 'type'::text)) = 'number'::text) AND (reading.mantissa IS NOT NULL) AND (reading.exponent IS NOT NULL))
  ORDER BY r.subject_id, r.source, r.source_id, metric.name, point.ordinal;


--
-- Name: wearable_workout_route; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_workout_route (
    subject_id text NOT NULL,
    provider text DEFAULT 'samsung_health'::text NOT NULL,
    kind text DEFAULT 'workout'::text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    modified_at timestamp with time zone NOT NULL,
    source_point_count integer NOT NULL,
    points jsonb NOT NULL,
    CONSTRAINT samsung_workout_route_check CHECK (((jsonb_array_length(points) >= 1) AND (jsonb_array_length(points) <= 2000) AND (source_point_count >= jsonb_array_length(points)))),
    CONSTRAINT samsung_workout_route_kind_check CHECK ((kind = 'workout'::text)),
    CONSTRAINT wearable_workout_route_provider_check CHECK ((provider = ANY (ARRAY['samsung_health'::text, 'health_connect'::text, 'healthkit'::text])))
);


--
-- Name: garmin_backfill; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.garmin_backfill (
    subject_id text NOT NULL,
    provider text DEFAULT 'garmin'::text NOT NULL,
    start_at timestamp with time zone NOT NULL,
    end_at timestamp with time zone NOT NULL,
    feed text NOT NULL,
    permission smallint NOT NULL,
    status text DEFAULT 'queued'::text NOT NULL,
    provider_status integer,
    attempts integer DEFAULT 0 NOT NULL,
    next_attempt timestamp with time zone DEFAULT now() NOT NULL,
    lease_until timestamp with time zone,
    job_id uuid,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT garmin_backfill_check CHECK ((start_at < end_at)),
    CONSTRAINT garmin_backfill_permission_check CHECK ((permission = ANY (ARRAY[1, 2]))),
    CONSTRAINT garmin_backfill_provider_check CHECK ((provider = 'garmin'::text)),
    CONSTRAINT garmin_backfill_status_check CHECK ((status = ANY (ARRAY['queued'::text, 'accepted'::text, 'duplicate'::text, 'failed'::text, 'permission_removed'::text])))
);


--
-- Name: garmin_pull_job; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.garmin_pull_job (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    subject_id text NOT NULL,
    provider text DEFAULT 'garmin'::text NOT NULL,
    feed text NOT NULL,
    permission smallint NOT NULL,
    request_hash bytea NOT NULL,
    sealed_source bytea,
    status text DEFAULT 'pending'::text NOT NULL,
    attempts smallint DEFAULT 0 NOT NULL,
    received_at timestamp with time zone DEFAULT now() NOT NULL,
    next_attempt timestamp with time zone DEFAULT now() NOT NULL,
    lease_until timestamp with time zone,
    lease uuid,
    CONSTRAINT garmin_pull_job_permission_check CHECK ((permission = ANY (ARRAY[1, 2]))),
    CONSTRAINT garmin_pull_job_provider_check CHECK ((provider = 'garmin'::text)),
    CONSTRAINT garmin_pull_job_request_hash_check CHECK ((octet_length(request_hash) = 32)),
    CONSTRAINT garmin_pull_job_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'stored'::text, 'unavailable'::text])))
);


--
-- Name: google_workout_tcx_queue; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.google_workout_tcx_queue (
    subject_id text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    fingerprint bytea NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    next_attempt timestamp with time zone DEFAULT now() NOT NULL,
    job_id uuid,
    leased_until timestamp with time zone,
    CONSTRAINT google_workout_tcx_queue_attempts_check CHECK ((attempts >= 0))
);


--
-- Name: wearable_etl_run; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_etl_run (
    subject_id text NOT NULL,
    run_id uuid NOT NULL,
    provider text NOT NULL,
    status text NOT NULL,
    failure_code text,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT wearable_etl_run_check CHECK ((((status = 'running'::text) AND (finished_at IS NULL) AND (failure_code IS NULL)) OR ((status = 'succeeded'::text) AND (finished_at IS NOT NULL) AND (failure_code IS NULL)) OR ((status = 'failed'::text) AND (finished_at IS NOT NULL) AND (failure_code IS NOT NULL)))),
    CONSTRAINT wearable_etl_run_failure_code_check CHECK (((failure_code IS NULL) OR (failure_code = ANY (ARRAY['provider_rate_limited'::text, 'collection_or_commit_failed'::text])))),
    CONSTRAINT wearable_etl_run_status_check CHECK ((status = ANY (ARRAY['running'::text, 'succeeded'::text, 'failed'::text])))
);


--
-- Name: wearable_fit_job; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_fit_job (
    subject_id text NOT NULL,
    provider text NOT NULL,
    activity_id text NOT NULL,
    exercise_type text,
    next_attempt timestamp with time zone DEFAULT now() NOT NULL,
    job_id uuid,
    leased_until timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    sealed_source bytea,
    CONSTRAINT wearable_fit_job_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'stored'::text, 'unavailable'::text])))
);


--
-- Name: wearable_sync_schedule; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_sync_schedule (
    subject_id text NOT NULL,
    provider text NOT NULL,
    next_sync timestamp with time zone DEFAULT now() NOT NULL,
    backfill_to timestamp with time zone DEFAULT now() NOT NULL,
    backfill_from timestamp with time zone NOT NULL,
    job_id uuid,
    job_until timestamp with time zone,
    failures integer DEFAULT 0 NOT NULL,
    last_error text,
    wake_requested boolean DEFAULT false NOT NULL,
    claimed_wake boolean DEFAULT false NOT NULL,
    throttled_until timestamp with time zone,
    next_live_sync timestamp with time zone DEFAULT (now() + '01:00:00'::interval) NOT NULL
);


--
-- Name: wearable_target_day; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_target_day (
    subject_id text NOT NULL,
    provider text NOT NULL,
    day date NOT NULL,
    revision uuid DEFAULT gen_random_uuid() NOT NULL,
    next_attempt timestamp with time zone DEFAULT now() NOT NULL,
    failures integer DEFAULT 0 NOT NULL
);


--
-- Name: wearable_webhook_document; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_webhook_document (
    subject_id text NOT NULL,
    provider text NOT NULL,
    data_type text NOT NULL,
    object_id text NOT NULL,
    generation uuid NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    next_attempt timestamp with time zone DEFAULT now() NOT NULL,
    job_id uuid,
    leased_until timestamp with time zone,
    delete_requested boolean DEFAULT false NOT NULL,
    event_at timestamp with time zone,
    completed_at timestamp with time zone,
    CONSTRAINT wearable_webhook_document_provider_check CHECK ((provider = ANY (ARRAY['oura'::text, 'whoop'::text, 'strava'::text, 'intervals_icu'::text, 'polar'::text])))
);


--
-- Name: wearable_webhook_receipt; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.wearable_webhook_receipt (
    provider text NOT NULL,
    event_hash bytea NOT NULL,
    received_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: withings_notify_cleanup; Type: TABLE; Schema: watch_tower_connectors; Owner: -
--

CREATE TABLE watch_tower_connectors.withings_notify_cleanup (
    subject_id text NOT NULL,
    account_hash bytea NOT NULL,
    generation uuid NOT NULL,
    sealed_cleanup bytea NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    next_attempt timestamp with time zone DEFAULT now() NOT NULL,
    job_id uuid,
    leased_until timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    CONSTRAINT withings_notify_cleanup_attempts_check CHECK ((attempts >= 0))
);


--
-- Name: device_connection device_connection_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.device_connection
    ADD CONSTRAINT device_connection_pkey PRIMARY KEY (subject_id, provider);


--
-- Name: garmin_workout_samples garmin_workout_samples_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.garmin_workout_samples
    ADD CONSTRAINT garmin_workout_samples_pkey PRIMARY KEY (subject_id, source, source_id);


--
-- Name: google_workout_tcx google_workout_tcx_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.google_workout_tcx
    ADD CONSTRAINT google_workout_tcx_pkey PRIMARY KEY (subject_id, source, source_id);


--
-- Name: samsung_goals samsung_goals_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.samsung_goals
    ADD CONSTRAINT samsung_goals_pkey PRIMARY KEY (subject_id);


--
-- Name: samsung_session_revision samsung_session_revision_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.samsung_session_revision
    ADD CONSTRAINT samsung_session_revision_pkey PRIMARY KEY (subject_id, kind, uid);


--
-- Name: wearable_workout_route samsung_workout_route_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_workout_route
    ADD CONSTRAINT samsung_workout_route_pkey PRIMARY KEY (subject_id, provider, kind, source, source_id);


--
-- Name: snapshot_write_receipt snapshot_write_receipt_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.snapshot_write_receipt
    ADD CONSTRAINT snapshot_write_receipt_pkey PRIMARY KEY (subject_id, provider, lease_hash);


--
-- Name: sync_batch_source_scope sync_batch_source_scope_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.sync_batch_source_scope
    ADD CONSTRAINT sync_batch_source_scope_pkey PRIMARY KEY (subject_id, sequence);


--
-- Name: watch_tower_record_outbox watch_tower_record_outbox_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.watch_tower_record_outbox
    ADD CONSTRAINT watch_tower_record_outbox_pkey PRIMARY KEY (id);


--
-- Name: watch_tower_record_outbox watch_tower_record_outbox_subject_id_provider_request_sha25_key; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.watch_tower_record_outbox
    ADD CONSTRAINT watch_tower_record_outbox_subject_id_provider_request_sha25_key UNIQUE (subject_id, provider, request_sha256);


--
-- Name: wearable_daily wearable_daily_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_daily
    ADD CONSTRAINT wearable_daily_pkey PRIMARY KEY (subject_id, provider, kind, source, local_day, timezone, calculated_by);


--
-- Name: wearable_deleted_document wearable_deleted_document_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_deleted_document
    ADD CONSTRAINT wearable_deleted_document_pkey PRIMARY KEY (subject_id, provider, kind, source_id);


--
-- Name: wearable_fit wearable_fit_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_fit
    ADD CONSTRAINT wearable_fit_pkey PRIMARY KEY (subject_id, provider, activity_id, part);


--
-- Name: wearable_oauth_connection wearable_oauth_connection_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_oauth_connection
    ADD CONSTRAINT wearable_oauth_connection_pkey PRIMARY KEY (subject_id, provider);


--
-- Name: wearable_oauth_state wearable_oauth_state_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_oauth_state
    ADD CONSTRAINT wearable_oauth_state_pkey PRIMARY KEY (state_hash);


--
-- Name: wearable_oauth_state wearable_oauth_state_subject_id_provider_key; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_oauth_state
    ADD CONSTRAINT wearable_oauth_state_subject_id_provider_key UNIQUE (subject_id, provider);


--
-- Name: wearable_profile wearable_profile_control_hash_key; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_profile
    ADD CONSTRAINT wearable_profile_control_hash_key UNIQUE (control_hash);


--
-- Name: wearable_profile wearable_profile_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_profile
    ADD CONSTRAINT wearable_profile_pkey PRIMARY KEY (subject_id);


--
-- Name: wearable_profile wearable_profile_read_hash_key; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_profile
    ADD CONSTRAINT wearable_profile_read_hash_key UNIQUE (read_hash);


--
-- Name: wearable_record wearable_record_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_record
    ADD CONSTRAINT wearable_record_pkey PRIMARY KEY (subject_id, provider, kind, source, source_id);


--
-- Name: wearable_series_bucket_revision wearable_series_bucket_revision_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_series_bucket_revision
    ADD CONSTRAINT wearable_series_bucket_revision_pkey PRIMARY KEY (subject_id, series_kind, provider, source, source_id, bucket_start);


--
-- Name: wearable_series_dirty_bucket wearable_series_dirty_bucket_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_series_dirty_bucket
    ADD CONSTRAINT wearable_series_dirty_bucket_pkey PRIMARY KEY (subject_id, series_kind, provider, source, source_id, bucket_start);


--
-- Name: wearable_series_state_outbox wearable_series_state_outbox_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_series_state_outbox
    ADD CONSTRAINT wearable_series_state_outbox_pkey PRIMARY KEY (event_id);


--
-- Name: wearable_series_summary wearable_series_summary_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_series_summary
    ADD CONSTRAINT wearable_series_summary_pkey PRIMARY KEY (subject_id, series_kind, provider, source, source_id, bucket_start);


--
-- Name: garmin_backfill garmin_backfill_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.garmin_backfill
    ADD CONSTRAINT garmin_backfill_pkey PRIMARY KEY (subject_id, start_at, end_at, feed);


--
-- Name: garmin_pull_job garmin_pull_job_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.garmin_pull_job
    ADD CONSTRAINT garmin_pull_job_pkey PRIMARY KEY (id);


--
-- Name: garmin_pull_job garmin_pull_job_subject_id_feed_request_hash_key; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.garmin_pull_job
    ADD CONSTRAINT garmin_pull_job_subject_id_feed_request_hash_key UNIQUE (subject_id, feed, request_hash);


--
-- Name: google_workout_tcx_queue google_workout_tcx_queue_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.google_workout_tcx_queue
    ADD CONSTRAINT google_workout_tcx_queue_pkey PRIMARY KEY (subject_id, source, source_id);


--
-- Name: wearable_etl_run wearable_etl_run_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_etl_run
    ADD CONSTRAINT wearable_etl_run_pkey PRIMARY KEY (subject_id, run_id);


--
-- Name: wearable_fit_job wearable_fit_job_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_fit_job
    ADD CONSTRAINT wearable_fit_job_pkey PRIMARY KEY (subject_id, provider, activity_id);


--
-- Name: wearable_sync_schedule wearable_sync_schedule_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_sync_schedule
    ADD CONSTRAINT wearable_sync_schedule_pkey PRIMARY KEY (subject_id, provider);


--
-- Name: wearable_target_day wearable_target_day_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_target_day
    ADD CONSTRAINT wearable_target_day_pkey PRIMARY KEY (subject_id, provider, day);


--
-- Name: wearable_webhook_document wearable_webhook_document_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_webhook_document
    ADD CONSTRAINT wearable_webhook_document_pkey PRIMARY KEY (subject_id, provider, data_type, object_id);


--
-- Name: wearable_webhook_receipt wearable_webhook_receipt_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_webhook_receipt
    ADD CONSTRAINT wearable_webhook_receipt_pkey PRIMARY KEY (provider, event_hash);


--
-- Name: withings_notify_cleanup withings_notify_cleanup_pkey; Type: CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.withings_notify_cleanup
    ADD CONSTRAINT withings_notify_cleanup_pkey PRIMARY KEY (subject_id, account_hash);


--
-- Name: garmin_nap_parent; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX garmin_nap_parent ON watch_tower_connectors.wearable_record USING btree (subject_id, source, ((payload ->> 'garmin_parent_sleep_id'::text))) WHERE ((provider = 'garmin'::text) AND (kind = 'sleep'::text) AND (payload ? 'garmin_parent_sleep_id'::text));


--
-- Name: connector_wearable_record_window; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX connector_wearable_record_window ON watch_tower_connectors.wearable_record USING btree (subject_id, kind, started_at, provider, source, source_id);


--
-- Name: watch_tower_record_outbox_pending_idx; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX watch_tower_record_outbox_pending_idx ON watch_tower_connectors.watch_tower_record_outbox USING btree (id) WHERE (delivered_at IS NULL);


--
-- Name: wearable_fit_detail_queue; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_fit_detail_queue ON watch_tower_connectors.wearable_fit USING btree (captured_at) WHERE ((NOT developer_fields_parsed) OR (NOT devices_parsed) OR (NOT hrv_parsed) OR (NOT compressed_heart_rate_parsed) OR (NOT strength_parsed) OR (NOT splits_parsed) OR (NOT cycling_dynamics_parsed) OR (NOT respiration_parsed));


--
-- Name: wearable_garmin_account_owner; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE UNIQUE INDEX wearable_garmin_account_owner ON watch_tower_connectors.wearable_oauth_connection USING btree (provider_account_hash) WHERE ((provider = 'garmin'::text) AND (provider_account_hash IS NOT NULL));


--
-- Name: wearable_health_connect_intensity_window; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_health_connect_intensity_window ON watch_tower_connectors.wearable_record USING btree (subject_id, started_at, ended_at) WHERE ((provider = 'health_connect'::text) AND (kind = 'metric'::text) AND ((payload ->> 'metric'::text) = 'activity_intensity'::text));


--
-- Name: wearable_oauth_provider_account; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_oauth_provider_account ON watch_tower_connectors.wearable_oauth_connection USING btree (provider, provider_account_hash);


--
-- Name: wearable_record_garmin_activity_details; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_record_garmin_activity_details ON watch_tower_connectors.wearable_record USING btree (subject_id, source, source_id) WHERE ((provider = 'garmin'::text) AND (kind = 'metric'::text) AND ((payload ->> 'metric'::text) = 'activityDetails'::text));


--
-- Name: wearable_record_garmin_summary; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_record_garmin_summary ON watch_tower_connectors.wearable_record USING btree (subject_id, source, ((payload ->> 'garmin_summary_id'::text)), ((payload ->> 'metric'::text))) WHERE ((provider = 'garmin'::text) AND (kind = 'metric'::text) AND (payload ? 'garmin_summary_id'::text));


--
-- Name: wearable_record_health_connect_source_id; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_record_health_connect_source_id ON watch_tower_connectors.wearable_record USING btree (subject_id, source_id) WHERE (provider = 'health_connect'::text);


--
-- Name: wearable_record_healthkit_source_id; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_record_healthkit_source_id ON watch_tower_connectors.wearable_record USING btree (subject_id, lower(source_id)) WHERE (provider = 'healthkit'::text);


--
-- Name: wearable_series_dirty_bucket_queued_idx; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_series_dirty_bucket_queued_idx ON watch_tower_connectors.wearable_series_dirty_bucket USING btree (queued_at);


--
-- Name: wearable_series_state_outbox_pending_idx; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_series_state_outbox_pending_idx ON watch_tower_connectors.wearable_series_state_outbox USING btree (created_at) WHERE (delivered_at IS NULL);


--
-- Name: wearable_series_summary_window_idx; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_series_summary_window_idx ON watch_tower_connectors.wearable_series_summary USING btree (subject_id, bucket_start, series_kind);


--
-- Name: wearable_withings_notify_due; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_withings_notify_due ON watch_tower_connectors.wearable_oauth_connection USING btree (withings_notify_next) WHERE ((provider = 'withings'::text) AND (provider_account_hash IS NOT NULL));


--
-- Name: garmin_backfill_ready; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX garmin_backfill_ready ON watch_tower_connectors.garmin_backfill USING btree (next_attempt) WHERE (status = 'queued'::text);


--
-- Name: garmin_pull_ready; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX garmin_pull_ready ON watch_tower_connectors.garmin_pull_job USING btree (next_attempt) WHERE (status = 'pending'::text);


--
-- Name: google_workout_tcx_queue_due; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX google_workout_tcx_queue_due ON watch_tower_connectors.google_workout_tcx_queue USING btree (next_attempt);


--
-- Name: oura_webhook_document_due; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX oura_webhook_document_due ON watch_tower_connectors.wearable_webhook_document USING btree (next_attempt) WHERE ((completed_at IS NULL) AND (attempts < 6));


--
-- Name: series_provider_source; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_provider_source ON ONLY watch_tower.series_sample USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: series_sample_0_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_0_subject_id_kind_expr_expr1_expr2_occurred_a_idx ON watch_tower.series_sample_0 USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: series_sample_1_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_1_subject_id_kind_expr_expr1_expr2_occurred_a_idx ON watch_tower.series_sample_1 USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: series_sample_2_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_2_subject_id_kind_expr_expr1_expr2_occurred_a_idx ON watch_tower.series_sample_2 USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: series_sample_3_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_3_subject_id_kind_expr_expr1_expr2_occurred_a_idx ON watch_tower.series_sample_3 USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: series_sample_4_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_4_subject_id_kind_expr_expr1_expr2_occurred_a_idx ON watch_tower.series_sample_4 USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: series_sample_5_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_5_subject_id_kind_expr_expr1_expr2_occurred_a_idx ON watch_tower.series_sample_5 USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: series_sample_6_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_6_subject_id_kind_expr_expr1_expr2_occurred_a_idx ON watch_tower.series_sample_6 USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: series_sample_7_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX series_sample_7_subject_id_kind_expr_expr1_expr2_occurred_a_idx ON watch_tower.series_sample_7 USING btree (subject_id, kind, ((provenance ->> 'provider'::text)), ((provenance ->> 'source'::text)), ((provenance ->> 'source_id'::text)), occurred_at) WHERE (provenance IS NOT NULL);


--
-- Name: wearable_etl_run_subject_recent_idx; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX wearable_etl_run_subject_recent_idx ON watch_tower_connectors.wearable_etl_run USING btree (subject_id, started_at DESC);


--
-- Name: wearable_fit_due; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX wearable_fit_due ON watch_tower_connectors.wearable_fit_job USING btree (next_attempt) WHERE (status = 'pending'::text);


--
-- Name: wearable_sync_due; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX wearable_sync_due ON watch_tower_connectors.wearable_sync_schedule USING btree (next_sync);


--
-- Name: wearable_webhook_time; Type: INDEX; Schema: watch_tower; Owner: -
--

CREATE INDEX wearable_webhook_time ON watch_tower_connectors.wearable_webhook_receipt USING btree (received_at);


--
-- Name: withings_notify_cleanup_claimable; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX withings_notify_cleanup_claimable ON watch_tower_connectors.withings_notify_cleanup USING btree (next_attempt, expires_at);


--
-- Name: withings_notify_cleanup_due; Type: INDEX; Schema: watch_tower_connectors; Owner: -
--

CREATE INDEX withings_notify_cleanup_due ON watch_tower_connectors.withings_notify_cleanup USING btree (next_attempt);


--
-- Name: series_sample_0_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_provider_source ATTACH PARTITION watch_tower.series_sample_0_subject_id_kind_expr_expr1_expr2_occurred_a_idx;


--
-- Name: series_sample_1_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_provider_source ATTACH PARTITION watch_tower.series_sample_1_subject_id_kind_expr_expr1_expr2_occurred_a_idx;


--
-- Name: series_sample_2_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_provider_source ATTACH PARTITION watch_tower.series_sample_2_subject_id_kind_expr_expr1_expr2_occurred_a_idx;


--
-- Name: series_sample_3_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_provider_source ATTACH PARTITION watch_tower.series_sample_3_subject_id_kind_expr_expr1_expr2_occurred_a_idx;


--
-- Name: series_sample_4_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_provider_source ATTACH PARTITION watch_tower.series_sample_4_subject_id_kind_expr_expr1_expr2_occurred_a_idx;


--
-- Name: series_sample_5_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_provider_source ATTACH PARTITION watch_tower.series_sample_5_subject_id_kind_expr_expr1_expr2_occurred_a_idx;


--
-- Name: series_sample_6_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_provider_source ATTACH PARTITION watch_tower.series_sample_6_subject_id_kind_expr_expr1_expr2_occurred_a_idx;


--
-- Name: series_sample_7_subject_id_kind_expr_expr1_expr2_occurred_a_idx; Type: INDEX ATTACH; Schema: watch_tower; Owner: -
--

ALTER INDEX watch_tower.series_provider_source ATTACH PARTITION watch_tower.series_sample_7_subject_id_kind_expr_expr1_expr2_occurred_a_idx;


--
-- Name: google_workout_tcx google_route_series_sync; Type: TRIGGER; Schema: watch_tower_connectors; Owner: -
--

CREATE TRIGGER google_route_series_sync AFTER DELETE OR UPDATE OF route_points ON watch_tower_connectors.google_workout_tcx FOR EACH ROW EXECUTE FUNCTION watch_tower_connectors.sync_workout_gps_trigger();


--
-- Name: wearable_workout_route samsung_route_series_sync; Type: TRIGGER; Schema: watch_tower_connectors; Owner: -
--

CREATE TRIGGER samsung_route_series_sync AFTER INSERT OR DELETE OR UPDATE ON watch_tower_connectors.wearable_workout_route FOR EACH ROW EXECUTE FUNCTION watch_tower_connectors.sync_workout_gps_trigger();


--
-- Name: wearable_record skip_erased_wearable_session; Type: TRIGGER; Schema: watch_tower_connectors; Owner: -
--

CREATE TRIGGER skip_erased_wearable_session BEFORE INSERT OR UPDATE ON watch_tower_connectors.wearable_record FOR EACH ROW WHEN ((new.kind = ANY (ARRAY['sleep'::text, 'workout'::text]))) EXECUTE FUNCTION watch_tower_connectors.skip_erased_wearable_session();


--
-- Name: device_connection sync_wearable_source_connection; Type: TRIGGER; Schema: watch_tower_connectors; Owner: -
--

CREATE TRIGGER sync_wearable_source_connection AFTER INSERT OR DELETE OR UPDATE OF subject_id, provider ON watch_tower_connectors.device_connection FOR EACH ROW EXECUTE FUNCTION watch_tower_connectors.sync_wearable_source_connection();


--
-- Name: wearable_record wearable_record_series_delete; Type: TRIGGER; Schema: watch_tower_connectors; Owner: -
--

CREATE TRIGGER wearable_record_series_delete AFTER DELETE ON watch_tower_connectors.wearable_record FOR EACH ROW EXECUTE FUNCTION watch_tower_connectors.delete_wearable_series_with_record();


--
-- Name: wearable_record wearable_session_common_record; Type: TRIGGER; Schema: watch_tower_connectors; Owner: -
--

CREATE TRIGGER wearable_session_common_record AFTER INSERT OR DELETE OR UPDATE ON watch_tower_connectors.wearable_record FOR EACH ROW EXECUTE FUNCTION watch_tower_connectors.sync_wearable_session_to_common_record();


--
-- Name: device_connection device_connection_subject_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.device_connection
    ADD CONSTRAINT device_connection_subject_id_fkey FOREIGN KEY (subject_id) REFERENCES watch_tower.subject(id);


--
-- Name: garmin_workout_samples garmin_workout_samples_subject_id_provider_kind_source_sou_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.garmin_workout_samples
    ADD CONSTRAINT garmin_workout_samples_subject_id_provider_kind_source_sou_fkey FOREIGN KEY (subject_id, provider, kind, source, source_id) REFERENCES watch_tower_connectors.wearable_record(subject_id, provider, kind, source, source_id) ON DELETE CASCADE;


--
-- Name: google_workout_tcx google_workout_tcx_subject_id_provider_kind_source_source__fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.google_workout_tcx
    ADD CONSTRAINT google_workout_tcx_subject_id_provider_kind_source_source__fkey FOREIGN KEY (subject_id, provider, kind, source, source_id) REFERENCES watch_tower_connectors.wearable_record(subject_id, provider, kind, source, source_id) ON DELETE CASCADE;


--
-- Name: wearable_deleted_document oura_deleted_document_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_deleted_document
    ADD CONSTRAINT oura_deleted_document_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.wearable_oauth_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: samsung_goals samsung_goals_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.samsung_goals
    ADD CONSTRAINT samsung_goals_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.device_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: samsung_session_revision samsung_sleep_revision_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.samsung_session_revision
    ADD CONSTRAINT samsung_sleep_revision_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.device_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: wearable_workout_route samsung_workout_route_subject_id_provider_kind_source_sour_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_workout_route
    ADD CONSTRAINT samsung_workout_route_subject_id_provider_kind_source_sour_fkey FOREIGN KEY (subject_id, provider, kind, source, source_id) REFERENCES watch_tower_connectors.wearable_record(subject_id, provider, kind, source, source_id) ON DELETE CASCADE;


--
-- Name: snapshot_write_receipt snapshot_write_receipt_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.snapshot_write_receipt
    ADD CONSTRAINT snapshot_write_receipt_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.device_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: sync_batch_source_scope sync_batch_source_scope_subject_id_sequence_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.sync_batch_source_scope
    ADD CONSTRAINT sync_batch_source_scope_subject_id_sequence_fkey FOREIGN KEY (subject_id,domain_id,machine_id,sequence) REFERENCES watch_tower.state_machine_journal(subject_id,domain_id,machine_id,sequence) ON DELETE CASCADE;


--
-- Name: wearable_daily wearable_daily_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_daily
    ADD CONSTRAINT wearable_daily_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.device_connection(subject_id, provider);


--
-- Name: wearable_fit wearable_fit_subject_id_provider_activity_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_fit
    ADD CONSTRAINT wearable_fit_subject_id_provider_activity_id_fkey FOREIGN KEY (subject_id, provider, activity_id) REFERENCES watch_tower_connectors.wearable_fit_job(subject_id, provider, activity_id) ON DELETE CASCADE;


--
-- Name: wearable_oauth_connection wearable_oauth_connection_subject_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_oauth_connection
    ADD CONSTRAINT wearable_oauth_connection_subject_id_fkey FOREIGN KEY (subject_id) REFERENCES watch_tower.subject(id);


--
-- Name: wearable_oauth_connection wearable_oauth_connection_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_oauth_connection
    ADD CONSTRAINT wearable_oauth_connection_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.device_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: wearable_oauth_state wearable_oauth_state_subject_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_oauth_state
    ADD CONSTRAINT wearable_oauth_state_subject_id_fkey FOREIGN KEY (subject_id) REFERENCES watch_tower_connectors.wearable_profile(subject_id);


--
-- Name: wearable_profile wearable_profile_subject_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_profile
    ADD CONSTRAINT wearable_profile_subject_id_fkey FOREIGN KEY (subject_id) REFERENCES watch_tower.subject(id);


--
-- Name: wearable_record wearable_record_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_record
    ADD CONSTRAINT wearable_record_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.device_connection(subject_id, provider);


--
-- Name: garmin_backfill garmin_backfill_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.garmin_backfill
    ADD CONSTRAINT garmin_backfill_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.wearable_oauth_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: garmin_pull_job garmin_pull_job_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.garmin_pull_job
    ADD CONSTRAINT garmin_pull_job_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.wearable_oauth_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: wearable_webhook_document oura_webhook_document_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_webhook_document
    ADD CONSTRAINT oura_webhook_document_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.wearable_oauth_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: wearable_fit_job wearable_fit_job_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_fit_job
    ADD CONSTRAINT wearable_fit_job_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.device_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: wearable_sync_schedule wearable_sync_schedule_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_sync_schedule
    ADD CONSTRAINT wearable_sync_schedule_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.device_connection(subject_id, provider) ON DELETE CASCADE;


--
-- Name: wearable_target_day wearable_target_day_subject_id_provider_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.wearable_target_day
    ADD CONSTRAINT wearable_target_day_subject_id_provider_fkey FOREIGN KEY (subject_id, provider) REFERENCES watch_tower_connectors.wearable_sync_schedule(subject_id, provider) ON DELETE CASCADE;


--
-- Name: withings_notify_cleanup withings_notify_cleanup_subject_id_fkey; Type: FK CONSTRAINT; Schema: watch_tower_connectors; Owner: -
--

ALTER TABLE ONLY watch_tower_connectors.withings_notify_cleanup
    ADD CONSTRAINT withings_notify_cleanup_subject_id_fkey FOREIGN KEY (subject_id) REFERENCES watch_tower.subject(id);


--
--

CREATE OR REPLACE FUNCTION watch_tower_connectors.sync_wearable_source_connection() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        INSERT INTO watch_tower.source_connection(subject_id,connection_type,connection_key)
        VALUES (NEW.subject_id,'wearable-device',NEW.provider);
    ELSIF TG_OP='DELETE' THEN
        DELETE FROM watch_tower.source_connection
        WHERE (subject_id,connection_type,connection_key)=(OLD.subject_id,'wearable-device',OLD.provider);
    ELSIF (OLD.subject_id,OLD.provider) IS DISTINCT FROM (NEW.subject_id,NEW.provider) THEN
        UPDATE watch_tower.source_connection
           SET subject_id=NEW.subject_id,connection_key=NEW.provider
         WHERE (subject_id,connection_type,connection_key)=(OLD.subject_id,'wearable-device',OLD.provider);
    ELSIF (OLD.state,OLD.grants) IS DISTINCT FROM (NEW.state,NEW.grants) THEN
        UPDATE watch_tower.source_connection SET connection_key=connection_key
        WHERE (subject_id,connection_type,connection_key)=(NEW.subject_id,'wearable-device',NEW.provider);
    END IF;
    RETURN NULL;
END $$;

DROP TRIGGER sync_wearable_source_connection ON watch_tower_connectors.device_connection;
CREATE TRIGGER sync_wearable_source_connection
AFTER INSERT OR DELETE OR UPDATE OF subject_id,provider,state,grants ON watch_tower_connectors.device_connection
FOR EACH ROW EXECUTE FUNCTION watch_tower_connectors.sync_wearable_source_connection();

CREATE FUNCTION watch_tower_connectors.touch_series_oauth_access() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE watch_tower.source_connection SET connection_key=connection_key
    WHERE (subject_id,connection_type,connection_key)=
          (coalesce(NEW.subject_id,OLD.subject_id),'wearable-device',coalesce(NEW.provider,OLD.provider));
    RETURN NULL;
END $$;

CREATE TRIGGER touch_series_oauth_access
AFTER INSERT OR DELETE OR UPDATE OF garmin_permissions,google_location_granted
ON watch_tower_connectors.wearable_oauth_connection FOR EACH ROW EXECUTE FUNCTION watch_tower_connectors.touch_series_oauth_access();

-- A mixed-age cached bucket stays hidden until cleanup rebuilds it.
CREATE FUNCTION watch_tower_connectors.wearable_series_visible(
    p_subject text,p_kind text,p_provider text,p_source text,p_source_id text,p_time timestamptz
) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM watch_tower.series_profile p
        WHERE (p.domain_id,p.kind)=('health','wearable.'||p_kind)
          AND p_time>=watch_tower.series_retention_cutoff(p.retention)
    ) AND watch_tower.series_source_access_allowed(
        p_subject,'health','wearable.'||p_kind,watch_tower_connectors.series_source_key(p_provider,p_source,p_source_id),
        jsonb_build_object('provider',p_provider,'source',p_source,'source_id',p_source_id)
    );
$$;

CREATE OR REPLACE FUNCTION watch_tower_connectors.connector_state_series_permitted(p_subject text,p_fact jsonb)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT watch_tower_connectors.wearable_series_visible(
        p_subject,p_fact->>'series_kind',p_fact->>'provider',p_fact->>'source',p_fact->>'source_id',
        (p_fact->>'first_sample_at')::timestamptz
    ) AND NOT coalesce(p_fact->>'series_kind'='gps' AND watch_tower_connectors.wearable_session_is_erased(
        p_subject,p_fact->>'provider','workout',p_fact->>'source',p_fact->>'source_id'
    ),false);
$$;

CREATE OR REPLACE FUNCTION watch_tower_connectors.purge_expired_wearable_series(p_now timestamp with time zone DEFAULT now()) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
DECLARE affected bigint := 0; deleted bigint;
BEGIN
    WITH expired AS (
        SELECT r.ctid FROM watch_tower_connectors.wearable_workout_route r
          JOIN watch_tower_connectors.wearable_record w
            ON (r.subject_id,r.provider,r.kind,r.source,r.source_id)=
               (w.subject_id,w.provider,w.kind,w.source,w.source_id)
         WHERE w.started_at < watch_tower.series_retention_cutoff((SELECT retention FROM watch_tower.series_profile WHERE (domain_id,kind)=('health','wearable.gps')),p_now)
         ORDER BY w.started_at LIMIT 2000 FOR UPDATE OF r SKIP LOCKED
    ) DELETE FROM watch_tower_connectors.wearable_workout_route r USING expired e WHERE r.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT t.ctid FROM watch_tower_connectors.google_workout_tcx t
          JOIN watch_tower_connectors.wearable_record w
            ON (t.subject_id,t.provider,t.kind,t.source,t.source_id)=
               (w.subject_id,w.provider,w.kind,w.source,w.source_id)
         WHERE t.route_points IS NOT NULL
           AND w.started_at < watch_tower.series_retention_cutoff((SELECT retention FROM watch_tower.series_profile WHERE (domain_id,kind)=('health','wearable.gps')),p_now)
         ORDER BY w.started_at LIMIT 2000 FOR UPDATE OF t SKIP LOCKED
    ) UPDATE watch_tower_connectors.google_workout_tcx t SET route_points=NULL FROM expired e WHERE t.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT f.ctid FROM watch_tower_connectors.wearable_fit f
          JOIN watch_tower_connectors.wearable_record w
            ON w.subject_id=f.subject_id AND w.provider=f.provider
           AND w.kind='workout' AND w.source_id=f.activity_id
         WHERE w.ended_at < watch_tower.series_retention_cutoff((SELECT retention FROM watch_tower.series_profile WHERE (domain_id,kind)=('health','wearable.gps')),p_now)
         ORDER BY w.ended_at LIMIT 2000 FOR UPDATE OF f SKIP LOCKED
    ) DELETE FROM watch_tower_connectors.wearable_fit f USING expired e WHERE f.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT s.ctid FROM watch_tower_connectors.garmin_workout_samples s
          JOIN watch_tower_connectors.wearable_record w
            ON w.subject_id=s.subject_id AND w.provider=s.provider AND w.kind=s.kind
           AND w.source=s.source AND w.source_id=s.source_id
         WHERE w.ended_at < watch_tower.series_retention_cutoff((SELECT retention FROM watch_tower.series_profile WHERE (domain_id,kind)=('health','wearable.gps')),p_now)
         ORDER BY w.ended_at LIMIT 2000 FOR UPDATE OF s SKIP LOCKED
    ) DELETE FROM watch_tower_connectors.garmin_workout_samples s USING expired e WHERE s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    RETURN affected;
END $$;

INSERT INTO watch_tower.subject_erasure_schema (schema_name, owner_column, owner_binding_type)
VALUES ('watch_tower_connectors', NULL, NULL);
