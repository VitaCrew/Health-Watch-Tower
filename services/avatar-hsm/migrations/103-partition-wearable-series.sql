-- Prepare partitioned shadow tables without blocking the live sample tables.
-- The HSM worker copies bounded batches while source-write triggers mirror
-- concurrent changes. A short, NOWAIT cutover happens only after catch-up.

CREATE TABLE avatar_hsm.heart_rate_sample_partitioned (
    subject_id text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    sample_key text NOT NULL,
    sampled_at timestamptz NOT NULL,
    bpm smallint NOT NULL CHECK (bpm BETWEEN 1 AND 350),
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(subject_id,provider,source,source_id,sample_key,sampled_at),
    FOREIGN KEY(subject_id,provider) REFERENCES avatar_hsm.device_connection(subject_id,provider) ON DELETE CASCADE
) PARTITION BY RANGE(sampled_at);

CREATE TABLE avatar_hsm.hrv_sample_partitioned (
    subject_id text NOT NULL,
    provider text NOT NULL,
    source text NOT NULL,
    source_id text NOT NULL,
    sample_key text NOT NULL,
    sampled_at timestamptz NOT NULL,
    value_ms numeric(9,3) NOT NULL CHECK (value_ms > 0 AND value_ms <= 10000),
    metric text NOT NULL DEFAULT 'hrv',
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(subject_id,provider,source,source_id,sample_key,sampled_at),
    FOREIGN KEY(subject_id,provider) REFERENCES avatar_hsm.device_connection(subject_id,provider) ON DELETE CASCADE
) PARTITION BY RANGE(sampled_at);

CREATE TABLE avatar_hsm.gps_point_partitioned (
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
    PRIMARY KEY(subject_id,provider,source,source_id,point_index,sampled_at),
    FOREIGN KEY(subject_id,provider) REFERENCES avatar_hsm.device_connection(subject_id,provider) ON DELETE CASCADE
) PARTITION BY RANGE(sampled_at);

CREATE TABLE avatar_hsm.wearable_series_partition_registry (
    series_kind text NOT NULL CHECK (series_kind IN ('heart_rate','hrv','gps')),
    child_table text NOT NULL UNIQUE,
    range_start timestamptz NOT NULL,
    range_end timestamptz NOT NULL,
    PRIMARY KEY(series_kind,range_start),
    CHECK (range_start < range_end)
);

DO $$
DECLARE
    item record;
    month_start timestamptz;
    month_end timestamptz;
    parent_table text;
    child_table text;
    prefix text;
    retention_start timestamptz;
BEGIN
    FOR item IN SELECT * FROM (VALUES
        ('heart_rate','heart_rate_sample','hrs'),
        ('hrv','hrv_sample','hrv'),
        ('gps','gps_point','gps')
    ) AS stores(series_kind,parent_table,prefix)
    LOOP
        SELECT date_trunc('month',(now()-r.retention) AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
          INTO retention_start
          FROM avatar_hsm.wearable_series_retention r
         WHERE r.series_kind=item.series_kind;
        IF retention_start IS NULL THEN
            RAISE EXCEPTION 'missing wearable retention policy for %',item.series_kind;
        END IF;
        month_start := retention_start;
        WHILE month_start < (date_trunc('month',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')+interval '25 months' LOOP
            month_end := month_start+interval '1 month';
            child_table := item.prefix||'_'||to_char(month_start,'YYYYMM');
            EXECUTE format('CREATE TABLE avatar_hsm.%I PARTITION OF avatar_hsm.%I FOR VALUES FROM (%L) TO (%L)',
                child_table,item.parent_table||'_partitioned',month_start,month_end);
            INSERT INTO avatar_hsm.wearable_series_partition_registry
                (series_kind,child_table,range_start,range_end)
            VALUES(item.series_kind,child_table,month_start,month_end);
            month_start := month_end;
        END LOOP;
        child_table := item.prefix||'_default';
        EXECUTE format('CREATE TABLE avatar_hsm.%I PARTITION OF avatar_hsm.%I DEFAULT',
            child_table,item.parent_table||'_partitioned');
    END LOOP;
END $$;

CREATE INDEX heart_rate_sample_partitioned_window_idx ON avatar_hsm.heart_rate_sample_partitioned(subject_id,sampled_at,provider);
CREATE INDEX heart_rate_sample_partitioned_retention_idx ON avatar_hsm.heart_rate_sample_partitioned(sampled_at);
CREATE INDEX hrv_sample_partitioned_window_idx ON avatar_hsm.hrv_sample_partitioned(subject_id,sampled_at,provider);
CREATE INDEX hrv_sample_partitioned_retention_idx ON avatar_hsm.hrv_sample_partitioned(sampled_at);
CREATE INDEX gps_point_partitioned_window_idx ON avatar_hsm.gps_point_partitioned(subject_id,sampled_at,provider);
CREATE INDEX gps_point_partitioned_retention_idx ON avatar_hsm.gps_point_partitioned(sampled_at);

CREATE TABLE avatar_hsm.wearable_series_partition_migration (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    status text NOT NULL CHECK (status IN ('staging','completed')),
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);
INSERT INTO avatar_hsm.wearable_series_partition_migration(singleton,status)
VALUES(true,'staging');

CREATE OR REPLACE FUNCTION avatar_hsm.mirror_heart_rate_sample_partition()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN
        DELETE FROM avatar_hsm.heart_rate_sample_partitioned
         WHERE subject_id=OLD.subject_id AND provider=OLD.provider AND source=OLD.source
           AND source_id=OLD.source_id AND sample_key=OLD.sample_key AND sampled_at=OLD.sampled_at;
    END IF;
    IF TG_OP<>'DELETE' THEN
        INSERT INTO avatar_hsm.heart_rate_sample_partitioned
            (subject_id,provider,source,source_id,sample_key,sampled_at,bpm,received_at)
        VALUES(NEW.subject_id,NEW.provider,NEW.source,NEW.source_id,NEW.sample_key,NEW.sampled_at,NEW.bpm,NEW.received_at)
        ON CONFLICT(subject_id,provider,source,source_id,sample_key,sampled_at)
        DO UPDATE SET bpm=excluded.bpm,received_at=excluded.received_at;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.mirror_hrv_sample_partition()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN
        DELETE FROM avatar_hsm.hrv_sample_partitioned
         WHERE subject_id=OLD.subject_id AND provider=OLD.provider AND source=OLD.source
           AND source_id=OLD.source_id AND sample_key=OLD.sample_key AND sampled_at=OLD.sampled_at;
    END IF;
    IF TG_OP<>'DELETE' THEN
        INSERT INTO avatar_hsm.hrv_sample_partitioned
            (subject_id,provider,source,source_id,sample_key,sampled_at,value_ms,metric,received_at)
        VALUES(NEW.subject_id,NEW.provider,NEW.source,NEW.source_id,NEW.sample_key,NEW.sampled_at,NEW.value_ms,NEW.metric,NEW.received_at)
        ON CONFLICT(subject_id,provider,source,source_id,sample_key,sampled_at)
        DO UPDATE SET value_ms=excluded.value_ms,metric=excluded.metric,received_at=excluded.received_at;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.mirror_gps_point_partition()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN
        DELETE FROM avatar_hsm.gps_point_partitioned
         WHERE subject_id=OLD.subject_id AND provider=OLD.provider AND source=OLD.source
           AND source_id=OLD.source_id AND point_index=OLD.point_index AND sampled_at=OLD.sampled_at;
    END IF;
    IF TG_OP<>'DELETE' THEN
        INSERT INTO avatar_hsm.gps_point_partitioned
            (subject_id,provider,source,source_id,point_index,sampled_at,latitude,longitude,altitude_m,accuracy_m,received_at)
        VALUES(NEW.subject_id,NEW.provider,NEW.source,NEW.source_id,NEW.point_index,NEW.sampled_at,NEW.latitude,NEW.longitude,NEW.altitude_m,NEW.accuracy_m,NEW.received_at)
        ON CONFLICT(subject_id,provider,source,source_id,point_index,sampled_at)
        DO UPDATE SET latitude=excluded.latitude,longitude=excluded.longitude,altitude_m=excluded.altitude_m,
                      accuracy_m=excluded.accuracy_m,received_at=excluded.received_at;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER wearable_series_partition_mirror_heart_rate
AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.heart_rate_sample
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.mirror_heart_rate_sample_partition();
CREATE TRIGGER wearable_series_partition_mirror_hrv
AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.hrv_sample
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.mirror_hrv_sample_partition();
CREATE TRIGGER wearable_series_partition_mirror_gps
AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.gps_point
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.mirror_gps_point_partition();

CREATE OR REPLACE FUNCTION avatar_hsm.validate_wearable_sample_time()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.sampled_at > now()+interval '1 day' THEN
        RAISE EXCEPTION 'wearable sample timestamp is more than one day in the future';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER heart_rate_sample_time_guard BEFORE INSERT OR UPDATE ON avatar_hsm.heart_rate_sample
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.validate_wearable_sample_time();
CREATE TRIGGER hrv_sample_time_guard BEFORE INSERT OR UPDATE ON avatar_hsm.hrv_sample
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.validate_wearable_sample_time();
CREATE TRIGGER gps_point_time_guard BEFORE INSERT OR UPDATE ON avatar_hsm.gps_point
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.validate_wearable_sample_time();

DROP FUNCTION avatar_hsm.purge_expired_wearable_series(timestamptz);

CREATE FUNCTION avatar_hsm.purge_expired_wearable_series_row_delete(p_now timestamptz DEFAULT now())
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE affected bigint := 0; deleted bigint;
BEGIN
    WITH expired AS (
        SELECT tableoid,ctid FROM avatar_hsm.heart_rate_sample s
          WHERE s.sampled_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='heart_rate')
          ORDER BY sampled_at LIMIT 2000 FOR UPDATE SKIP LOCKED
    ) DELETE FROM avatar_hsm.heart_rate_sample s USING expired e
       WHERE s.tableoid=e.tableoid AND s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT tableoid,ctid FROM avatar_hsm.hrv_sample s
          WHERE s.sampled_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='hrv')
          ORDER BY sampled_at LIMIT 2000 FOR UPDATE SKIP LOCKED
    ) DELETE FROM avatar_hsm.hrv_sample s USING expired e
       WHERE s.tableoid=e.tableoid AND s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT tableoid,ctid FROM avatar_hsm.gps_point s
          WHERE s.sampled_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
          ORDER BY sampled_at LIMIT 2000 FOR UPDATE SKIP LOCKED
    ) DELETE FROM avatar_hsm.gps_point s USING expired e
       WHERE s.tableoid=e.tableoid AND s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT r.ctid FROM avatar_hsm.wearable_workout_route r
          JOIN avatar_hsm.wearable_record w
            ON (r.subject_id,r.provider,r.kind,r.source,r.source_id)=
               (w.subject_id,w.provider,w.kind,w.source,w.source_id)
         WHERE w.started_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
         ORDER BY w.started_at LIMIT 2000 FOR UPDATE OF r SKIP LOCKED
    ) DELETE FROM avatar_hsm.wearable_workout_route r USING expired e WHERE r.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT r.ctid FROM avatar_hsm.apple_export_workout_route r
          JOIN avatar_hsm.wearable_record w
            ON (r.subject_id,r.provider,r.kind,r.source,r.source_id)=
               (w.subject_id,w.provider,w.kind,w.source,w.source_id)
         WHERE w.started_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
         ORDER BY w.started_at LIMIT 2000 FOR UPDATE OF r SKIP LOCKED
    ) DELETE FROM avatar_hsm.apple_export_workout_route r USING expired e WHERE r.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT t.ctid FROM avatar_hsm.google_workout_tcx t
          JOIN avatar_hsm.wearable_record w
            ON (t.subject_id,t.provider,t.kind,t.source,t.source_id)=
               (w.subject_id,w.provider,w.kind,w.source,w.source_id)
         WHERE t.route_points IS NOT NULL
           AND w.started_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
         ORDER BY w.started_at LIMIT 2000 FOR UPDATE OF t SKIP LOCKED
    ) UPDATE avatar_hsm.google_workout_tcx t SET route_points=NULL FROM expired e WHERE t.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT f.ctid FROM avatar_hsm.wearable_fit f
          JOIN avatar_hsm.wearable_record w
            ON w.subject_id=f.subject_id AND w.provider=f.provider
           AND w.kind='workout' AND w.source_id=f.activity_id
         WHERE w.ended_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
         ORDER BY w.ended_at LIMIT 2000 FOR UPDATE OF f SKIP LOCKED
    ) DELETE FROM avatar_hsm.wearable_fit f USING expired e WHERE f.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    WITH expired AS (
        SELECT s.ctid FROM avatar_hsm.garmin_workout_samples s
          JOIN avatar_hsm.wearable_record w
            ON w.subject_id=s.subject_id AND w.provider=s.provider AND w.kind=s.kind
           AND w.source=s.source AND w.source_id=s.source_id
         WHERE w.ended_at < p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
         ORDER BY w.ended_at LIMIT 2000 FOR UPDATE OF s SKIP LOCKED
    ) DELETE FROM avatar_hsm.garmin_workout_samples s USING expired e WHERE s.ctid=e.ctid;
    GET DIAGNOSTICS deleted=ROW_COUNT; affected:=affected+deleted;
    RETURN affected;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.drop_expired_wearable_series_partitions(p_now timestamptz DEFAULT now())
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE part record; dropped integer := 0;
BEGIN
    IF EXISTS (SELECT 1 FROM avatar_hsm.wearable_series_partition_migration WHERE status='staging') THEN
        RETURN 0;
    END IF;
    FOR part IN
        SELECT series_kind,child_table,range_start,range_end
          FROM avatar_hsm.wearable_series_partition_registry
         WHERE range_end <= p_now-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind=wearable_series_partition_registry.series_kind)
         ORDER BY range_start
    LOOP
        INSERT INTO avatar_hsm.wearable_series_dirty_bucket
            (subject_id,series_kind,provider,source,source_id,bucket_start)
        SELECT subject_id,series_kind,provider,source,source_id,bucket_start
          FROM avatar_hsm.wearable_series_summary
         WHERE series_kind=part.series_kind AND bucket_start>=part.range_start AND bucket_start<part.range_end
        ON CONFLICT(subject_id,series_kind,provider,source,source_id,bucket_start)
        DO NOTHING;
        EXECUTE format('DROP TABLE avatar_hsm.%I',part.child_table);
        DELETE FROM avatar_hsm.wearable_series_partition_registry WHERE child_table=part.child_table;
        dropped := dropped+1;
    END LOOP;
    RETURN dropped;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.ensure_wearable_series_partitions(p_now timestamptz DEFAULT now())
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE item record; month_start timestamptz; month_end timestamptz; horizon timestamptz;
        child_table text; created integer := 0;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('avatar_hsm.wearable_series_partitions'));
    horizon := (date_trunc('month',p_now AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')+interval '25 months';
    FOR item IN SELECT * FROM (VALUES
        ('heart_rate','heart_rate_sample','hrs'),('hrv','hrv_sample','hrv'),('gps','gps_point','gps')
    ) AS stores(series_kind,parent_table,prefix)
    LOOP
        month_start := date_trunc('month',p_now AT TIME ZONE 'UTC') AT TIME ZONE 'UTC';
        WHILE month_start < horizon LOOP
            month_end := month_start+interval '1 month';
            child_table := item.prefix||'_'||to_char(month_start,'YYYYMM');
            IF NOT EXISTS (SELECT 1 FROM avatar_hsm.wearable_series_partition_registry
                            WHERE series_kind=item.series_kind AND range_start=month_start) THEN
                EXECUTE format('CREATE TABLE avatar_hsm.%I PARTITION OF avatar_hsm.%I FOR VALUES FROM (%L) TO (%L)',
                    child_table,item.parent_table,month_start,month_end);
                INSERT INTO avatar_hsm.wearable_series_partition_registry
                    (series_kind,child_table,range_start,range_end)
                VALUES(item.series_kind,child_table,month_start,month_end);
                created := created+1;
            END IF;
            month_start := month_end;
        END LOOP;
    END LOOP;
    RETURN created;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.purge_expired_wearable_series(p_now timestamptz DEFAULT now())
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE deleted bigint;
BEGIN
    PERFORM avatar_hsm.ensure_wearable_series_partitions(p_now);
    PERFORM avatar_hsm.drop_expired_wearable_series_partitions(p_now);
    deleted := avatar_hsm.purge_expired_wearable_series_row_delete(p_now);
    RETURN deleted;
END $$;

CREATE OR REPLACE FUNCTION avatar_hsm.advance_wearable_series_partition_migration(p_batch integer DEFAULT 1000)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE copied integer := 0; affected integer; missing boolean; migration_status text;
BEGIN
    SELECT status INTO migration_status
      FROM avatar_hsm.wearable_series_partition_migration WHERE singleton;
    IF migration_status IS NULL THEN
        RETURN jsonb_build_object('status','not_required','copied',0,'completed_now',false);
    ELSIF migration_status='completed' THEN
        RETURN jsonb_build_object('status','completed','copied',0,'completed_now',false);
    END IF;

    p_batch := greatest(1,least(p_batch,5000));
    WITH batch AS (
        SELECT s.* FROM avatar_hsm.heart_rate_sample s
         WHERE s.sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='heart_rate')
           AND NOT EXISTS (SELECT 1 FROM avatar_hsm.heart_rate_sample_partitioned d
             WHERE (d.subject_id,d.provider,d.source,d.source_id,d.sample_key,d.sampled_at)=
                   (s.subject_id,s.provider,s.source,s.source_id,s.sample_key,s.sampled_at))
         ORDER BY s.sampled_at LIMIT p_batch FOR UPDATE OF s SKIP LOCKED
    )
    INSERT INTO avatar_hsm.heart_rate_sample_partitioned
        (subject_id,provider,source,source_id,sample_key,sampled_at,bpm,received_at)
    SELECT subject_id,provider,source,source_id,sample_key,sampled_at,bpm,received_at FROM batch
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS copied=ROW_COUNT;

    WITH batch AS (
        SELECT s.* FROM avatar_hsm.hrv_sample s
         WHERE s.sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='hrv')
           AND NOT EXISTS (SELECT 1 FROM avatar_hsm.hrv_sample_partitioned d
             WHERE (d.subject_id,d.provider,d.source,d.source_id,d.sample_key,d.sampled_at)=
                   (s.subject_id,s.provider,s.source,s.source_id,s.sample_key,s.sampled_at))
         ORDER BY s.sampled_at LIMIT p_batch FOR UPDATE OF s SKIP LOCKED
    )
    INSERT INTO avatar_hsm.hrv_sample_partitioned
        (subject_id,provider,source,source_id,sample_key,sampled_at,value_ms,metric,received_at)
    SELECT subject_id,provider,source,source_id,sample_key,sampled_at,value_ms,metric,received_at FROM batch
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS affected=ROW_COUNT;
    copied := copied+affected;

    WITH batch AS (
        SELECT s.* FROM avatar_hsm.gps_point s
         WHERE s.sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
           AND NOT EXISTS (SELECT 1 FROM avatar_hsm.gps_point_partitioned d
             WHERE (d.subject_id,d.provider,d.source,d.source_id,d.point_index,d.sampled_at)=
                   (s.subject_id,s.provider,s.source,s.source_id,s.point_index,s.sampled_at))
         ORDER BY s.sampled_at LIMIT p_batch FOR UPDATE OF s SKIP LOCKED
    )
    INSERT INTO avatar_hsm.gps_point_partitioned
        (subject_id,provider,source,source_id,point_index,sampled_at,latitude,longitude,altitude_m,accuracy_m,received_at)
    SELECT subject_id,provider,source,source_id,point_index,sampled_at,latitude,longitude,altitude_m,accuracy_m,received_at FROM batch
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS affected=ROW_COUNT;
    copied := copied+affected;

    SELECT EXISTS (
        SELECT 1 FROM avatar_hsm.heart_rate_sample s
         WHERE s.sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='heart_rate')
           AND NOT EXISTS (SELECT 1 FROM avatar_hsm.heart_rate_sample_partitioned d
             WHERE (d.subject_id,d.provider,d.source,d.source_id,d.sample_key,d.sampled_at)=
                   (s.subject_id,s.provider,s.source,s.source_id,s.sample_key,s.sampled_at))
        UNION ALL
        SELECT 1 FROM avatar_hsm.hrv_sample s
         WHERE s.sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='hrv')
           AND NOT EXISTS (SELECT 1 FROM avatar_hsm.hrv_sample_partitioned d
             WHERE (d.subject_id,d.provider,d.source,d.source_id,d.sample_key,d.sampled_at)=
                   (s.subject_id,s.provider,s.source,s.source_id,s.sample_key,s.sampled_at))
        UNION ALL
        SELECT 1 FROM avatar_hsm.gps_point s
         WHERE s.sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps')
           AND NOT EXISTS (SELECT 1 FROM avatar_hsm.gps_point_partitioned d
             WHERE (d.subject_id,d.provider,d.source,d.source_id,d.point_index,d.sampled_at)=
                   (s.subject_id,s.provider,s.source,s.source_id,s.point_index,s.sampled_at))
    ) INTO missing;
    IF missing THEN
        RETURN jsonb_build_object('status','staging','copied',copied,'completed_now',false);
    END IF;

    BEGIN
        LOCK TABLE avatar_hsm.heart_rate_sample,avatar_hsm.hrv_sample,avatar_hsm.gps_point
            IN ACCESS EXCLUSIVE MODE NOWAIT;
    EXCEPTION WHEN lock_not_available THEN
        RETURN jsonb_build_object('status','ready','copied',copied,'completed_now',false);
    END;

    -- The pre-lock check found no missing rows. Every concurrent source write
    -- commits its mirror in the same transaction; NOWAIT succeeds only after
    -- earlier source writers have committed, so no full-table scan is needed
    -- while ACCESS EXCLUSIVE is held.
    ALTER TABLE avatar_hsm.heart_rate_sample RENAME TO heart_rate_sample_before_partitioning;
    ALTER TABLE avatar_hsm.hrv_sample RENAME TO hrv_sample_before_partitioning;
    ALTER TABLE avatar_hsm.gps_point RENAME TO gps_point_before_partitioning;
    ALTER TABLE avatar_hsm.heart_rate_sample_partitioned RENAME TO heart_rate_sample;
    ALTER TABLE avatar_hsm.hrv_sample_partitioned RENAME TO hrv_sample;
    ALTER TABLE avatar_hsm.gps_point_partitioned RENAME TO gps_point;
    DROP TABLE avatar_hsm.heart_rate_sample_before_partitioning;
    DROP TABLE avatar_hsm.hrv_sample_before_partitioning;
    DROP TABLE avatar_hsm.gps_point_before_partitioning;

    ALTER INDEX avatar_hsm.heart_rate_sample_partitioned_window_idx RENAME TO heart_rate_sample_window_idx;
    ALTER INDEX avatar_hsm.heart_rate_sample_partitioned_retention_idx RENAME TO heart_rate_sample_retention_idx;
    ALTER INDEX avatar_hsm.hrv_sample_partitioned_window_idx RENAME TO hrv_sample_window_idx;
    ALTER INDEX avatar_hsm.hrv_sample_partitioned_retention_idx RENAME TO hrv_sample_retention_idx;
    ALTER INDEX avatar_hsm.gps_point_partitioned_window_idx RENAME TO gps_point_window_idx;
    ALTER INDEX avatar_hsm.gps_point_partitioned_retention_idx RENAME TO gps_point_retention_idx;

    CREATE TRIGGER heart_rate_sample_rebuild AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.heart_rate_sample
    FOR EACH ROW EXECUTE FUNCTION avatar_hsm.wearable_series_sample_changed();
    CREATE TRIGGER hrv_sample_rebuild AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.hrv_sample
    FOR EACH ROW EXECUTE FUNCTION avatar_hsm.wearable_series_sample_changed();
    CREATE TRIGGER gps_point_rebuild AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.gps_point
    FOR EACH ROW EXECUTE FUNCTION avatar_hsm.wearable_series_sample_changed();
    CREATE TRIGGER heart_rate_sample_time_guard BEFORE INSERT OR UPDATE ON avatar_hsm.heart_rate_sample
    FOR EACH ROW EXECUTE FUNCTION avatar_hsm.validate_wearable_sample_time();
    CREATE TRIGGER hrv_sample_time_guard BEFORE INSERT OR UPDATE ON avatar_hsm.hrv_sample
    FOR EACH ROW EXECUTE FUNCTION avatar_hsm.validate_wearable_sample_time();
    CREATE TRIGGER gps_point_time_guard BEFORE INSERT OR UPDATE ON avatar_hsm.gps_point
    FOR EACH ROW EXECUTE FUNCTION avatar_hsm.validate_wearable_sample_time();

    UPDATE avatar_hsm.wearable_series_partition_migration
       SET status='completed',completed_at=now() WHERE singleton AND status='staging';
    RETURN jsonb_build_object('status','completed','copied',copied,'completed_now',true);
END $$;
