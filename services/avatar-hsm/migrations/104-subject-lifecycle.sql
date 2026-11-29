ALTER TABLE avatar_hsm.subject
    ADD COLUMN IF NOT EXISTS lifecycle_state text NOT NULL DEFAULT 'active';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conrelid='avatar_hsm.subject'::regclass
           AND conname='subject_lifecycle_state_check'
    ) THEN
        ALTER TABLE avatar_hsm.subject
            ADD CONSTRAINT subject_lifecycle_state_check
            CHECK (lifecycle_state IN ('active','erasing'));
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS avatar_hsm.erased_subject (
    subject_hash text PRIMARY KEY CHECK (subject_hash ~ '^[0-9a-f]{64}$'),
    erased_at timestamptz NOT NULL DEFAULT now()
);
