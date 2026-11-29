ALTER TABLE watch_tower.followup_request
    ADD COLUMN IF NOT EXISTS superseded_by_revision bigint;
ALTER TABLE watch_tower.followup_request
    ADD COLUMN IF NOT EXISTS cancellation_requested_at timestamptz;
ALTER TABLE watch_tower.followup_request
    ADD COLUMN IF NOT EXISTS cancellation_acknowledged_at timestamptz;
ALTER TABLE watch_tower.followup_request
    ADD COLUMN IF NOT EXISTS cancellation_outcome text;
ALTER TABLE watch_tower.followup_request
    ADD COLUMN IF NOT EXISTS cancellation_reason text;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conrelid='watch_tower.followup_request'::regclass
           AND conname='followup_cancellation_outcome_check'
    ) THEN
        ALTER TABLE watch_tower.followup_request
            ADD CONSTRAINT followup_cancellation_outcome_check
            CHECK (cancellation_outcome IS NULL OR cancellation_outcome IN (
                'cancelled','completed_without_effect','compensation_required','compensation_completed'
            ));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conrelid='watch_tower.followup_request'::regclass
           AND conname='followup_cancellation_reason_check'
    ) THEN
        ALTER TABLE watch_tower.followup_request
            ADD CONSTRAINT followup_cancellation_reason_check
            CHECK (cancellation_reason IS NULL OR cancellation_reason IN ('record_corrected','record_erased'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conrelid='watch_tower.followup_request'::regclass
           AND conname='followup_superseded_revision_check'
    ) THEN
        ALTER TABLE watch_tower.followup_request
            ADD CONSTRAINT followup_superseded_revision_check
            CHECK (superseded_by_revision IS NULL OR superseded_by_revision > record_revision);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conrelid='watch_tower.followup_request'::regclass
           AND conname='followup_cancellation_ack_check'
    ) THEN
        ALTER TABLE watch_tower.followup_request
            ADD CONSTRAINT followup_cancellation_ack_check
            CHECK ((cancellation_acknowledged_at IS NULL AND cancellation_outcome IS NULL)
                OR (cancellation_requested_at IS NOT NULL AND cancellation_acknowledged_at IS NOT NULL
                    AND cancellation_outcome IS NOT NULL));
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS followup_cancellation_pending_idx
    ON watch_tower.followup_request (cancellation_requested_at,id)
    WHERE cancellation_requested_at IS NOT NULL AND cancellation_acknowledged_at IS NULL;
