-- Keep bounded aggregation batches from sorting the full dirty queue during
-- large imports, and support a cheap oldest-item lag check in the worker.
CREATE INDEX IF NOT EXISTS wearable_series_dirty_bucket_queued_idx
    ON avatar_hsm.wearable_series_dirty_bucket(queued_at);
