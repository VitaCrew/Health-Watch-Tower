CREATE TABLE watch_tower.mqtt_source_binding (
    route_id text PRIMARY KEY,
    source_hash bytea NOT NULL UNIQUE CHECK (octet_length(source_hash) = 32)
);
