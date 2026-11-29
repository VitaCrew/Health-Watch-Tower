-- Extend monthly partition coverage across each series' active retention
-- window. Do not relocate non-empty DEFAULT data here: that would turn a
-- minute worker into an unbounded backfill transaction. Existing DEFAULT
-- rows remain queryable and are cleaned in bounded retention batches.
CREATE TABLE IF NOT EXISTS avatar_hsm.wearable_series_partition_migration (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    status text NOT NULL CHECK (status IN ('staging','completed')),
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);
-- A database that already applied the former atomic partition migration has
-- partitioned tables but no staging marker. Treat that conversion as complete.
INSERT INTO avatar_hsm.wearable_series_partition_migration(singleton,status,completed_at)
VALUES(true,'completed',now()) ON CONFLICT(singleton) DO NOTHING;

CREATE OR REPLACE FUNCTION avatar_hsm.ensure_wearable_series_partitions(p_now timestamptz DEFAULT now())
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    item record;
    month_start timestamptz;
    month_end timestamptz;
    horizon timestamptz;
    child_table text;
    has_default_rows boolean;
    created integer := 0;
BEGIN
    IF EXISTS (SELECT 1 FROM avatar_hsm.wearable_series_partition_migration WHERE status='staging') THEN
        RETURN 0;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('avatar_hsm.wearable_series_partitions'));
    horizon := (date_trunc('month',p_now AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')+interval '25 months';
    FOR item IN SELECT * FROM (VALUES
        ('heart_rate','heart_rate_sample','hrs','hrs_default'),
        ('hrv','hrv_sample','hrv','hrv_default'),
        ('gps','gps_point','gps','gps_default')
    ) AS stores(series_kind,parent_table,prefix,default_table)
    LOOP
        SELECT date_trunc('month',(p_now-r.retention) AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
          INTO month_start
          FROM avatar_hsm.wearable_series_retention r
         WHERE r.series_kind=item.series_kind;
        IF month_start IS NULL THEN
            RAISE EXCEPTION 'missing wearable retention policy for %',item.series_kind;
        END IF;
        WHILE month_start < horizon LOOP
            month_end := month_start+interval '1 month';
            child_table := item.prefix||'_'||to_char(month_start,'YYYYMM');
            IF NOT EXISTS (
                SELECT 1 FROM avatar_hsm.wearable_series_partition_registry
                 WHERE series_kind=item.series_kind AND range_start=month_start
            ) THEN
                EXECUTE format(
                    'SELECT EXISTS(SELECT 1 FROM avatar_hsm.%I WHERE sampled_at >= $1 AND sampled_at < $2)',
                    item.default_table
                ) INTO has_default_rows USING month_start,month_end;
                IF NOT has_default_rows THEN
                    EXECUTE format(
                        'CREATE TABLE avatar_hsm.%I PARTITION OF avatar_hsm.%I FOR VALUES FROM (%L) TO (%L)',
                        child_table,item.parent_table,month_start,month_end
                    );
                    INSERT INTO avatar_hsm.wearable_series_partition_registry
                        (series_kind,child_table,range_start,range_end)
                    VALUES(item.series_kind,child_table,month_start,month_end);
                    created := created+1;
                END IF;
            END IF;
            month_start := month_end;
        END LOOP;
    END LOOP;
    RETURN created;
END $$;

SELECT avatar_hsm.ensure_wearable_series_partitions(now());
