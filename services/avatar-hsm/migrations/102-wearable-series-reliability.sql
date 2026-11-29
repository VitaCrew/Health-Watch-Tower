-- Coalesce high-volume sample changes before rebuilding summaries. A bulk
-- import therefore pays for one aggregation per dirty bucket, not per row.
CREATE TABLE IF NOT EXISTS avatar_hsm.wearable_series_dirty_bucket (
    subject_id text NOT NULL,
    series_kind text NOT NULL CHECK (series_kind IN ('heart_rate','hrv','gps')),
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    bucket_start timestamptz NOT NULL,
    queued_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(subject_id,series_kind,provider,source,source_id,bucket_start)
);

CREATE TABLE IF NOT EXISTS avatar_hsm.wearable_series_bucket_revision (
    subject_id text NOT NULL,
    series_kind text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    bucket_start timestamptz NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    PRIMARY KEY(subject_id,series_kind,provider,source,source_id,bucket_start)
);
INSERT INTO avatar_hsm.wearable_series_bucket_revision
    (subject_id,series_kind,provider,source,source_id,bucket_start,revision)
SELECT subject_id,series_kind,provider,source,source_id,bucket_start,max(revision)
  FROM (
        SELECT subject_id,series_kind,provider,source,source_id,bucket_start,revision
          FROM avatar_hsm.wearable_series_summary
        UNION ALL
        SELECT subject_id,series_kind,provider,source,source_id,bucket_start,revision
          FROM avatar_hsm.wearable_series_state_outbox
  ) known
 GROUP BY subject_id,series_kind,provider,source,source_id,bucket_start
ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start)
DO UPDATE SET revision=greatest(avatar_hsm.wearable_series_bucket_revision.revision,excluded.revision);

CREATE OR REPLACE FUNCTION avatar_hsm.rebuild_wearable_series_bucket(
    p_subject text,p_kind text,p_provider text,p_source text,p_source_id text,p_bucket timestamptz
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    bucket_width integer := CASE p_kind WHEN 'heart_rate' THEN 300 WHEN 'hrv' THEN 3600 ELSE 300 END;
    count_value integer; min_value numeric; max_value numeric; avg_value numeric;
    distance_value double precision; first_at timestamptz; last_at timestamptz; next_revision bigint;
BEGIN
    IF p_kind='heart_rate' THEN
        SELECT count(*)::integer,min(bpm)::numeric,max(bpm)::numeric,avg(bpm),min(sampled_at),max(sampled_at)
          INTO count_value,min_value,max_value,avg_value,first_at,last_at
          FROM avatar_hsm.heart_rate_sample
         WHERE subject_id=p_subject AND provider=p_provider AND source=p_source AND source_id=p_source_id
           AND sampled_at >= p_bucket AND sampled_at < p_bucket + make_interval(secs=>bucket_width);
    ELSIF p_kind='hrv' THEN
        SELECT count(*)::integer,min(value_ms),max(value_ms),avg(value_ms),min(sampled_at),max(sampled_at)
          INTO count_value,min_value,max_value,avg_value,first_at,last_at
          FROM avatar_hsm.hrv_sample
         WHERE subject_id=p_subject AND provider=p_provider AND source=p_source AND source_id=p_source_id
           AND sampled_at >= p_bucket AND sampled_at < p_bucket + make_interval(secs=>bucket_width);
    ELSE
        WITH ordered AS (
            SELECT sampled_at,point_index,latitude,longitude,accuracy_m,
                   lag(sampled_at) OVER (ORDER BY sampled_at,point_index) AS prev_at,
                   lag(latitude) OVER (ORDER BY sampled_at,point_index) AS prev_lat,
                   lag(longitude) OVER (ORDER BY sampled_at,point_index) AS prev_lon,
                   lag(accuracy_m) OVER (ORDER BY sampled_at,point_index) AS prev_accuracy
              FROM avatar_hsm.gps_point
             WHERE subject_id=p_subject AND provider=p_provider AND source=p_source AND source_id=p_source_id
               AND sampled_at < p_bucket + make_interval(secs=>bucket_width)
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

    INSERT INTO avatar_hsm.wearable_series_bucket_revision
        (subject_id,series_kind,provider,source,source_id,bucket_start,revision)
    VALUES(p_subject,p_kind,p_provider,p_source,p_source_id,p_bucket,1)
    ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start)
    DO UPDATE SET revision=avatar_hsm.wearable_series_bucket_revision.revision+1
    RETURNING revision INTO next_revision;

    IF count_value=0 THEN
        DELETE FROM avatar_hsm.wearable_series_summary
         WHERE subject_id=p_subject AND series_kind=p_kind AND provider=p_provider AND source=p_source
           AND source_id=p_source_id AND bucket_start=p_bucket;
    ELSE
        INSERT INTO avatar_hsm.wearable_series_summary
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

    DELETE FROM avatar_hsm.wearable_series_state_outbox
     WHERE subject_id=p_subject AND series_kind=p_kind AND provider=p_provider AND source=p_source
       AND source_id=p_source_id AND bucket_start=p_bucket AND delivered_at IS NULL;
    INSERT INTO avatar_hsm.wearable_series_state_outbox
        (event_id,subject_id,series_kind,provider,source,source_id,bucket_start,revision)
    VALUES('series:'||length(p_subject)||':'||p_subject||':'||p_kind||':'||length(p_provider)||':'||p_provider||':'||
           length(p_source)||':'||p_source||':'||length(p_source_id)||':'||p_source_id||':'||
           extract(epoch from p_bucket)::bigint||':'||next_revision,
           p_subject,p_kind,p_provider,p_source,p_source_id,p_bucket,next_revision)
    ON CONFLICT(event_id) DO NOTHING;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.wearable_series_sample_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE old_bucket timestamptz; new_bucket timestamptz; kind_name text;
BEGIN
    kind_name := CASE TG_TABLE_NAME WHEN 'heart_rate_sample' THEN 'heart_rate' WHEN 'hrv_sample' THEN 'hrv' ELSE 'gps' END;
    IF TG_OP <> 'INSERT' THEN
        old_bucket := to_timestamp(floor(extract(epoch FROM OLD.sampled_at) /
            CASE kind_name WHEN 'hrv' THEN 3600 ELSE 300 END) * CASE kind_name WHEN 'hrv' THEN 3600 ELSE 300 END);
        INSERT INTO avatar_hsm.wearable_series_dirty_bucket
            (subject_id,series_kind,provider,source,source_id,bucket_start)
        VALUES(OLD.subject_id,kind_name,OLD.provider,OLD.source,OLD.source_id,old_bucket)
        ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start)
        DO NOTHING;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        new_bucket := to_timestamp(floor(extract(epoch FROM NEW.sampled_at) /
            CASE kind_name WHEN 'hrv' THEN 3600 ELSE 300 END) * CASE kind_name WHEN 'hrv' THEN 3600 ELSE 300 END);
        IF TG_OP='INSERT' OR (OLD.subject_id,OLD.provider,OLD.source,OLD.source_id,old_bucket)
             IS DISTINCT FROM (NEW.subject_id,NEW.provider,NEW.source,NEW.source_id,new_bucket) THEN
            INSERT INTO avatar_hsm.wearable_series_dirty_bucket
                (subject_id,series_kind,provider,source,source_id,bucket_start)
            VALUES(NEW.subject_id,kind_name,NEW.provider,NEW.source,NEW.source_id,new_bucket)
            ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start)
            DO NOTHING;
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.process_dirty_wearable_series(p_limit integer DEFAULT 500)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE item record; processed integer := 0;
BEGIN
    FOR item IN
        SELECT subject_id,series_kind,provider,source,source_id,bucket_start
          FROM avatar_hsm.wearable_series_dirty_bucket
         ORDER BY queued_at
         LIMIT greatest(1,least(p_limit,5000))
         FOR UPDATE SKIP LOCKED
    LOOP
        DELETE FROM avatar_hsm.wearable_series_dirty_bucket
         WHERE subject_id=item.subject_id AND series_kind=item.series_kind AND provider=item.provider
           AND source=item.source AND source_id=item.source_id AND bucket_start=item.bucket_start;
        PERFORM avatar_hsm.rebuild_wearable_series_bucket(
            item.subject_id,item.series_kind,item.provider,item.source,item.source_id,item.bucket_start);
        processed := processed+1;
    END LOOP;
    RETURN processed;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.purge_expired_wearable_series(p_now timestamptz DEFAULT now())
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE affected bigint := 0; deleted bigint;
BEGIN
    WITH expired AS (
        SELECT ctid FROM avatar_hsm.heart_rate_sample s
          WHERE s.sampled_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='heart_rate')
          ORDER BY sampled_at LIMIT 2000 FOR UPDATE SKIP LOCKED
    ) DELETE FROM avatar_hsm.heart_rate_sample s USING expired e WHERE s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT ctid FROM avatar_hsm.hrv_sample s
          WHERE s.sampled_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='hrv')
          ORDER BY sampled_at LIMIT 2000 FOR UPDATE SKIP LOCKED
    ) DELETE FROM avatar_hsm.hrv_sample s USING expired e WHERE s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT ctid FROM avatar_hsm.gps_point s
          WHERE s.sampled_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
          ORDER BY sampled_at LIMIT 2000 FOR UPDATE SKIP LOCKED
    ) DELETE FROM avatar_hsm.gps_point s USING expired e WHERE s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    DELETE FROM avatar_hsm.wearable_workout_route r
     USING avatar_hsm.wearable_record w
     WHERE (r.subject_id,r.provider,r.kind,r.source,r.source_id)=
           (w.subject_id,w.provider,w.kind,w.source,w.source_id)
       AND w.started_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps');
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    DELETE FROM avatar_hsm.apple_export_workout_route r
     USING avatar_hsm.wearable_record w
     WHERE (r.subject_id,r.provider,r.kind,r.source,r.source_id)=
           (w.subject_id,w.provider,w.kind,w.source,w.source_id)
       AND w.started_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps');
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    UPDATE avatar_hsm.google_workout_tcx t SET route_points=NULL
      FROM avatar_hsm.wearable_record w
     WHERE (t.subject_id,t.provider,t.kind,t.source,t.source_id)=
           (w.subject_id,w.provider,w.kind,w.source,w.source_id)
       AND t.route_points IS NOT NULL
       AND w.started_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps');
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT f.ctid FROM avatar_hsm.wearable_fit f
          JOIN avatar_hsm.wearable_record w
            ON w.subject_id=f.subject_id AND w.provider=f.provider
           AND w.kind='workout' AND w.source_id=f.activity_id
         WHERE w.ended_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
         LIMIT 2000 FOR UPDATE OF f SKIP LOCKED
    ) DELETE FROM avatar_hsm.wearable_fit f USING expired e WHERE f.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT s.ctid FROM avatar_hsm.garmin_workout_samples s
          JOIN avatar_hsm.wearable_record w
            ON w.subject_id=s.subject_id AND w.provider=s.provider AND w.kind=s.kind
           AND w.source=s.source AND w.source_id=s.source_id
         WHERE w.ended_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
         LIMIT 2000 FOR UPDATE OF s SKIP LOCKED
    ) DELETE FROM avatar_hsm.garmin_workout_samples s USING expired e WHERE s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    RETURN affected;
END $$;

-- Recompute historical GPS buckets with the corrected distance filter.
INSERT INTO avatar_hsm.wearable_series_dirty_bucket
    (subject_id,series_kind,provider,source,source_id,bucket_start)
SELECT DISTINCT subject_id,'gps',provider,source,source_id,
       to_timestamp(floor(extract(epoch FROM sampled_at)/300)*300)
  FROM avatar_hsm.gps_point
ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start)
DO NOTHING;
INSERT INTO avatar_hsm.wearable_series_dirty_bucket
    (subject_id,series_kind,provider,source,source_id,bucket_start)
SELECT subject_id,series_kind,provider,source,source_id,bucket_start
  FROM avatar_hsm.wearable_series_summary WHERE series_kind='gps'
ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start)
DO NOTHING;
