CREATE TABLE IF NOT EXISTS watch_tower.record_source_priority (
    source_prefix text PRIMARY KEY,
    priority integer NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO watch_tower.record_source_priority(source_prefix,priority) VALUES
    ('hevy',10),('strong',10),('strava',20),('garmin',30),('oura',30),
    ('healthkit',80),('apple_health_export',80),('health_connect',80),
    ('samsung_health',80),('manual',50)
ON CONFLICT(source_prefix) DO NOTHING;

COMMENT ON TABLE watch_tower.record_source_priority IS
    'Tie-breaks exact-start/end workout and sleep candidates across provider record IDs. It never merges on time overlap alone; every source ID remains in the timeline provenance.';
