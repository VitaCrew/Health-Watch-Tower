-- High-volume samples live outside the common personal event ledger. These
-- tables remain in the same PostgreSQL database and retain provider lineage.
CREATE TABLE IF NOT EXISTS avatar_hsm.heart_rate_sample (
    subject_id text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    sample_key text NOT NULL,
    sampled_at timestamptz NOT NULL,
    bpm smallint NOT NULL CHECK (bpm BETWEEN 1 AND 350),
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(subject_id,provider,source,source_id,sample_key),
    FOREIGN KEY(subject_id,provider) REFERENCES avatar_hsm.device_connection(subject_id,provider) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS heart_rate_sample_window_idx ON avatar_hsm.heart_rate_sample(subject_id,sampled_at,provider);
CREATE INDEX IF NOT EXISTS heart_rate_sample_retention_idx ON avatar_hsm.heart_rate_sample(sampled_at);

CREATE TABLE IF NOT EXISTS avatar_hsm.hrv_sample (
    subject_id text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    sample_key text NOT NULL,
    sampled_at timestamptz NOT NULL,
    value_ms numeric(9,3) NOT NULL CHECK (value_ms > 0 AND value_ms <= 10000),
    metric text NOT NULL DEFAULT 'hrv',
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(subject_id,provider,source,source_id,sample_key),
    FOREIGN KEY(subject_id,provider) REFERENCES avatar_hsm.device_connection(subject_id,provider) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS hrv_sample_window_idx ON avatar_hsm.hrv_sample(subject_id,sampled_at,provider);
CREATE INDEX IF NOT EXISTS hrv_sample_retention_idx ON avatar_hsm.hrv_sample(sampled_at);

CREATE TABLE IF NOT EXISTS avatar_hsm.gps_point (
    subject_id text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    point_index integer NOT NULL CHECK (point_index >= 0),
    sampled_at timestamptz NOT NULL,
    latitude double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    altitude_m double precision,
    accuracy_m double precision CHECK (accuracy_m IS NULL OR accuracy_m >= 0),
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(subject_id,provider,source,source_id,point_index),
    FOREIGN KEY(subject_id,provider) REFERENCES avatar_hsm.device_connection(subject_id,provider) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS gps_point_window_idx ON avatar_hsm.gps_point(subject_id,sampled_at,provider);
CREATE INDEX IF NOT EXISTS gps_point_retention_idx ON avatar_hsm.gps_point(sampled_at);

CREATE TABLE IF NOT EXISTS avatar_hsm.wearable_series_summary (
    subject_id text NOT NULL,
    series_kind text NOT NULL CHECK (series_kind IN ('heart_rate','hrv','gps')),
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    bucket_start timestamptz NOT NULL,
    bucket_seconds integer NOT NULL CHECK (bucket_seconds > 0),
    sample_count integer NOT NULL CHECK (sample_count >= 0),
    min_value numeric,
    max_value numeric,
    average_value numeric,
    distance_m double precision,
    first_sample_at timestamptz,
    last_sample_at timestamptz,
    revision bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(subject_id,series_kind,provider,source,source_id,bucket_start)
);
CREATE INDEX IF NOT EXISTS wearable_series_summary_window_idx
    ON avatar_hsm.wearable_series_summary(subject_id,bucket_start,series_kind);

CREATE TABLE IF NOT EXISTS avatar_hsm.wearable_series_retention (
    series_kind text PRIMARY KEY CHECK (series_kind IN ('heart_rate','hrv','gps')),
    retention interval NOT NULL CHECK (retention > interval '0'),
    updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO avatar_hsm.wearable_series_retention(series_kind,retention) VALUES
    ('heart_rate',interval '90 days'),('hrv',interval '365 days'),('gps',interval '30 days')
ON CONFLICT(series_kind) DO NOTHING;

CREATE TABLE IF NOT EXISTS avatar_hsm.wearable_series_state_outbox (
    event_id text PRIMARY KEY,
    subject_id text NOT NULL,
    series_kind text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    bucket_start timestamptz NOT NULL,
    revision bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz
);
CREATE INDEX IF NOT EXISTS wearable_series_state_outbox_pending_idx
    ON avatar_hsm.wearable_series_state_outbox(created_at) WHERE delivered_at IS NULL;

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
        WITH points AS (
            SELECT sampled_at,latitude,longitude,
                   lag(latitude) OVER (ORDER BY point_index) AS prev_lat,
                   lag(longitude) OVER (ORDER BY point_index) AS prev_lon
              FROM avatar_hsm.gps_point
             WHERE subject_id=p_subject AND provider=p_provider AND source=p_source AND source_id=p_source_id
               AND sampled_at >= p_bucket AND sampled_at < p_bucket + make_interval(secs=>bucket_width)
        )
        SELECT count(*)::integer,NULL::numeric,NULL::numeric,NULL::numeric,
               coalesce(sum(2*6371000*asin(sqrt(least(1.0,
                   power(sin(radians(latitude-prev_lat)/2),2)+cos(radians(prev_lat))*cos(radians(latitude))*
                   power(sin(radians(longitude-prev_lon)/2),2))))),0),min(sampled_at),max(sampled_at)
          INTO count_value,min_value,max_value,avg_value,distance_value,first_at,last_at FROM points;
    END IF;
    IF count_value=0 THEN
        DELETE FROM avatar_hsm.wearable_series_summary
         WHERE subject_id=p_subject AND series_kind=p_kind AND provider=p_provider AND source=p_source
           AND source_id=p_source_id AND bucket_start=p_bucket;
        SELECT coalesce(max(revision),0)+1 INTO next_revision FROM avatar_hsm.wearable_series_state_outbox
         WHERE subject_id=p_subject AND series_kind=p_kind AND provider=p_provider AND source=p_source
           AND source_id=p_source_id AND bucket_start=p_bucket;
    ELSE
        INSERT INTO avatar_hsm.wearable_series_summary
            (subject_id,series_kind,provider,source,source_id,bucket_start,bucket_seconds,sample_count,
             min_value,max_value,average_value,distance_m,first_sample_at,last_sample_at,revision,updated_at)
        VALUES(p_subject,p_kind,p_provider,p_source,p_source_id,p_bucket,bucket_width,count_value,
             min_value,max_value,avg_value,distance_value,first_at,last_at,1,now())
        ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start) DO UPDATE SET
             sample_count=excluded.sample_count,min_value=excluded.min_value,max_value=excluded.max_value,
             average_value=excluded.average_value,distance_m=excluded.distance_m,
             first_sample_at=excluded.first_sample_at,last_sample_at=excluded.last_sample_at,
             revision=avatar_hsm.wearable_series_summary.revision+1,updated_at=now()
        RETURNING revision INTO next_revision;
    END IF;
    DELETE FROM avatar_hsm.wearable_series_state_outbox
     WHERE subject_id=p_subject AND series_kind=p_kind AND provider=p_provider AND source=p_source
       AND source_id=p_source_id AND bucket_start=p_bucket AND delivered_at IS NULL;
    INSERT INTO avatar_hsm.wearable_series_state_outbox(event_id,subject_id,series_kind,provider,source,source_id,bucket_start,revision)
    VALUES('series:'||p_kind||':'||length(p_provider)||':'||p_provider||':'||length(p_source)||':'||p_source||':'||length(p_source_id)||':'||p_source_id||':'||extract(epoch from p_bucket)::bigint||':'||next_revision,
           p_subject,p_kind,p_provider,p_source,p_source_id,p_bucket,next_revision)
    ON CONFLICT(event_id) DO NOTHING;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.wearable_series_sample_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE old_row record; new_row record; old_bucket timestamptz; new_bucket timestamptz; kind_name text;
BEGIN
    kind_name := CASE TG_TABLE_NAME WHEN 'heart_rate_sample' THEN 'heart_rate' WHEN 'hrv_sample' THEN 'hrv' ELSE 'gps' END;
    IF TG_OP <> 'INSERT' THEN
        old_row := OLD;
        old_bucket := to_timestamp(floor(extract(epoch FROM OLD.sampled_at) /
            CASE kind_name WHEN 'hrv' THEN 3600 ELSE 300 END) * CASE kind_name WHEN 'hrv' THEN 3600 ELSE 300 END);
        PERFORM avatar_hsm.rebuild_wearable_series_bucket(OLD.subject_id,kind_name,OLD.provider,OLD.source,OLD.source_id,old_bucket);
    END IF;
    IF TG_OP <> 'DELETE' THEN
        new_row := NEW;
        new_bucket := to_timestamp(floor(extract(epoch FROM NEW.sampled_at) /
            CASE kind_name WHEN 'hrv' THEN 3600 ELSE 300 END) * CASE kind_name WHEN 'hrv' THEN 3600 ELSE 300 END);
        IF TG_OP='INSERT' OR (OLD.subject_id,OLD.provider,OLD.source,OLD.source_id,old_bucket)
             IS DISTINCT FROM (NEW.subject_id,NEW.provider,NEW.source,NEW.source_id,new_bucket) THEN
            PERFORM avatar_hsm.rebuild_wearable_series_bucket(NEW.subject_id,kind_name,NEW.provider,NEW.source,NEW.source_id,new_bucket);
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;
CREATE OR REPLACE FUNCTION avatar_hsm.delete_wearable_series_with_record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.kind='heart_rate' THEN
        DELETE FROM avatar_hsm.heart_rate_sample
         WHERE subject_id=OLD.subject_id AND provider=OLD.provider AND source=OLD.source AND source_id=OLD.source_id;
    ELSIF OLD.kind='metric' AND OLD.payload->>'metric' IN ('hrv','hrv_sample','hrv_sdnn') THEN
        DELETE FROM avatar_hsm.hrv_sample
         WHERE subject_id=OLD.subject_id AND provider=OLD.provider AND source=OLD.source AND source_id=OLD.source_id;
    END IF;
    RETURN OLD;
END $$;
DROP TRIGGER IF EXISTS wearable_record_series_delete ON avatar_hsm.wearable_record;
CREATE TRIGGER wearable_record_series_delete AFTER DELETE ON avatar_hsm.wearable_record
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.delete_wearable_series_with_record();

-- Backfill current heart-rate envelopes and route documents once. Provider
-- detail remains queryable in its legacy session envelope during transition.
INSERT INTO avatar_hsm.heart_rate_sample(subject_id,provider,source,source_id,sample_key,sampled_at,bpm)
SELECT r.subject_id,r.provider,r.source,r.source_id,
       coalesce(s.value->>'at',s.value->>'timestamp','')||':'||s.ordinality,
       coalesce(s.value->>'at',s.value->>'timestamp')::timestamptz,round((s.value->>'bpm')::numeric)::smallint
  FROM avatar_hsm.wearable_record r
 CROSS JOIN LATERAL jsonb_array_elements(coalesce(r.payload->'samples','[]'::jsonb))
      WITH ORDINALITY AS s(value,ordinality)
 WHERE r.kind='heart_rate' AND (s.value->>'bpm')::numeric BETWEEN 1 AND 350
ON CONFLICT DO NOTHING;

DELETE FROM avatar_hsm.wearable_daily WHERE kind='heart_rate' AND calculated_by='hsm';
INSERT INTO avatar_hsm.wearable_daily
    (subject_id,provider,kind,source,local_day,timezone,calculated_by,stats)
SELECT sample.subject_id,sample.provider,'heart_rate',sample.source,
       (sample.sampled_at AT TIME ZONE s.timezone)::date::text,s.timezone,'hsm',
       jsonb_build_object('average',avg(sample.bpm),'min',min(sample.bpm),'max',max(sample.bpm),
                          'unit','bpm','sample_count',count(*))
  FROM avatar_hsm.heart_rate_sample sample
  JOIN avatar_hsm.subject s ON s.id=sample.subject_id
 GROUP BY sample.subject_id,sample.provider,sample.source,
          (sample.sampled_at AT TIME ZONE s.timezone)::date,s.timezone;
UPDATE avatar_hsm.wearable_record
   SET payload=payload-'samples'
 WHERE kind='heart_rate' AND payload ? 'samples';

CREATE OR REPLACE FUNCTION avatar_hsm.sync_gps_document(
    p_subject text,p_provider text,p_source text,p_source_id text,p_points jsonb,p_encoding text
) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM avatar_hsm.gps_point WHERE subject_id=p_subject AND provider=p_provider AND source=p_source AND source_id=p_source_id;
    IF p_points IS NULL OR jsonb_typeof(p_points)<>'array' THEN RETURN; END IF;
    IF p_encoding='tuple' THEN
        INSERT INTO avatar_hsm.gps_point(subject_id,provider,source,source_id,point_index,sampled_at,latitude,longitude,altitude_m,accuracy_m)
        SELECT p_subject,p_provider,p_source,p_source_id,(point.ordinality-1)::integer,
               to_timestamp((point.value->>0)::double precision/1000.0),
               (point.value->>1)::double precision,(point.value->>2)::double precision,
               nullif(point.value->>3,'null')::double precision,nullif(point.value->>4,'null')::double precision
          FROM jsonb_array_elements(p_points) WITH ORDINALITY AS point(value,ordinality)
         WHERE jsonb_typeof(point.value)='array' AND jsonb_array_length(point.value)>=3;
    ELSE
        INSERT INTO avatar_hsm.gps_point(subject_id,provider,source,source_id,point_index,sampled_at,latitude,longitude,altitude_m)
        SELECT p_subject,p_provider,p_source,p_source_id,(point.ordinality-1)::integer,
               to_timestamp((point.value->>'timestamp_ms')::double precision/1000.0),
               (point.value->>'latitude')::double precision,(point.value->>'longitude')::double precision,
               nullif(point.value->>'altitude','')::double precision
          FROM jsonb_array_elements(p_points) WITH ORDINALITY AS point(value,ordinality)
         WHERE point.value ? 'timestamp_ms' AND point.value ? 'latitude' AND point.value ? 'longitude';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.sync_workout_gps_trigger() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE r record; points jsonb;
BEGIN
    r := CASE WHEN TG_OP='DELETE' THEN OLD ELSE NEW END;
    IF TG_TABLE_NAME='wearable_workout_route' THEN
        points := CASE WHEN TG_OP='DELETE' THEN NULL ELSE r.points END;
        PERFORM avatar_hsm.sync_gps_document(r.subject_id,r.provider,r.source,r.source_id,points,'tuple');
    ELSIF TG_TABLE_NAME='apple_export_workout_route' THEN
        points := CASE WHEN TG_OP='DELETE' THEN NULL ELSE r.points END;
        PERFORM avatar_hsm.sync_gps_document(r.subject_id,'apple_health_export',r.source,r.source_id,points,'object');
    ELSE
        points := CASE WHEN TG_OP='DELETE' THEN NULL ELSE r.route_points END;
        PERFORM avatar_hsm.sync_gps_document(r.subject_id,'google_health',r.source,r.source_id,points,'object');
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;
-- Existing GPS rows are indexed by source session and survive no provider
-- permission checks here; the canonical route APIs still enforce those checks.
SELECT avatar_hsm.sync_gps_document(r.subject_id,r.provider,r.source,r.source_id,r.points,'tuple')
  FROM avatar_hsm.wearable_workout_route r;
SELECT avatar_hsm.sync_gps_document(r.subject_id,'apple_health_export',r.source,r.source_id,r.points,'object')
  FROM avatar_hsm.apple_export_workout_route r;
SELECT avatar_hsm.sync_gps_document(r.subject_id,'google_health',r.source,r.source_id,r.route_points,'object')
  FROM avatar_hsm.google_workout_tcx r WHERE r.route_points IS NOT NULL;

-- Rebuild each historical bucket once. The sample-level triggers below are
-- enabled only after backfill to avoid re-aggregating the same bucket for
-- every inserted sample.
SELECT avatar_hsm.rebuild_wearable_series_bucket(
           s.subject_id,'heart_rate',s.provider,s.source,s.source_id,s.bucket_start)
  FROM (SELECT DISTINCT subject_id,provider,source,source_id,
               to_timestamp(floor(extract(epoch FROM sampled_at)/300)*300) AS bucket_start
          FROM avatar_hsm.heart_rate_sample) s;
SELECT avatar_hsm.rebuild_wearable_series_bucket(
           s.subject_id,'gps',s.provider,s.source,s.source_id,s.bucket_start)
  FROM (SELECT DISTINCT subject_id,provider,source,source_id,
               to_timestamp(floor(extract(epoch FROM sampled_at)/300)*300) AS bucket_start
          FROM avatar_hsm.gps_point) s;

DROP TRIGGER IF EXISTS heart_rate_sample_rebuild ON avatar_hsm.heart_rate_sample;
CREATE TRIGGER heart_rate_sample_rebuild AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.heart_rate_sample
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.wearable_series_sample_changed();
DROP TRIGGER IF EXISTS hrv_sample_rebuild ON avatar_hsm.hrv_sample;
CREATE TRIGGER hrv_sample_rebuild AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.hrv_sample
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.wearable_series_sample_changed();
DROP TRIGGER IF EXISTS gps_point_rebuild ON avatar_hsm.gps_point;
CREATE TRIGGER gps_point_rebuild AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.gps_point
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.wearable_series_sample_changed();

DROP TRIGGER IF EXISTS samsung_route_series_sync ON avatar_hsm.wearable_workout_route;
CREATE TRIGGER samsung_route_series_sync AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.wearable_workout_route
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.sync_workout_gps_trigger();
DROP TRIGGER IF EXISTS apple_export_route_series_sync ON avatar_hsm.apple_export_workout_route;
CREATE TRIGGER apple_export_route_series_sync AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.apple_export_workout_route
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.sync_workout_gps_trigger();
DROP TRIGGER IF EXISTS google_route_series_sync ON avatar_hsm.google_workout_tcx;
CREATE TRIGGER google_route_series_sync AFTER UPDATE OF route_points OR DELETE ON avatar_hsm.google_workout_tcx
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.sync_workout_gps_trigger();

CREATE OR REPLACE FUNCTION avatar_hsm.purge_expired_wearable_series(p_now timestamptz DEFAULT now())
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE affected bigint := 0; deleted bigint;
BEGIN
    DELETE FROM avatar_hsm.heart_rate_sample s USING avatar_hsm.wearable_series_retention r
     WHERE r.series_kind='heart_rate' AND s.sampled_at < p_now-r.retention;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected := affected+deleted;
    DELETE FROM avatar_hsm.hrv_sample s USING avatar_hsm.wearable_series_retention r
     WHERE r.series_kind='hrv' AND s.sampled_at < p_now-r.retention;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected := affected+deleted;
    DELETE FROM avatar_hsm.gps_point s USING avatar_hsm.wearable_series_retention r
     WHERE r.series_kind='gps' AND s.sampled_at < p_now-r.retention;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected := affected+deleted;
    RETURN affected;
END $$;
