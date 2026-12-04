ALTER TABLE watch_tower.record_file
    ADD COLUMN committed_offset bigint NOT NULL DEFAULT 0,
    ADD COLUMN original_file_id text,
    ADD COLUMN variant_role text,
    ADD COLUMN variant_version bigint,
    ADD FOREIGN KEY (subject_id, domain_id, record_id, original_file_id)
        REFERENCES watch_tower.record_file (subject_id, domain_id, record_id, id) ON DELETE CASCADE,
    ADD CHECK ((original_file_id IS NULL AND variant_role IS NULL AND variant_version IS NULL) OR
        (original_file_id IS NOT NULL AND original_file_id <> id AND record_id IS NOT NULL
         AND variant_role IS NOT NULL AND variant_role IN ('pdf_preview', 'video_poster', 'model_thumbnail', 'playback')
         AND variant_version IS NOT NULL AND variant_version > 0));

UPDATE watch_tower.record_file SET committed_offset=byte_count WHERE ready_at IS NOT NULL;

ALTER TABLE watch_tower.record_file ADD CHECK (
    committed_offset >= 0 AND committed_offset <= byte_count
    AND (ready_at IS NOT NULL) = (committed_offset = byte_count)
);

CREATE UNIQUE INDEX record_file_variant_version ON watch_tower.record_file (original_file_id, variant_role, variant_version)
    WHERE original_file_id IS NOT NULL;
CREATE INDEX record_file_variant_expiry ON watch_tower.record_file (expires_at)
    WHERE original_file_id IS NOT NULL AND ready_at IS NULL;
