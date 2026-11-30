ALTER TABLE watch_tower.mqtt_source_binding ADD COLUMN IF NOT EXISTS broker_requested boolean NOT NULL DEFAULT false;
ALTER TABLE watch_tower.mqtt_source_binding ADD COLUMN IF NOT EXISTS broker_removed boolean NOT NULL DEFAULT false;
