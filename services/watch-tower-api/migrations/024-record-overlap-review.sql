CREATE TABLE IF NOT EXISTS watch_tower.record_overlap_review (
    review_id bigserial PRIMARY KEY,
    subject_id text NOT NULL,
    idempotency_key text NOT NULL,
    canonical_record_id text NOT NULL,
    canonical_revision bigint NOT NULL CHECK (canonical_revision > 0),
    candidate_record_id text NOT NULL,
    candidate_revision bigint NOT NULL CHECK (candidate_revision > 0),
    decision text NOT NULL CHECK (decision IN ('duplicate','distinct')),
    actor_identity text NOT NULL,
    reviewed_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(subject_id,idempotency_key),
    CHECK (canonical_record_id <> candidate_record_id),
    FOREIGN KEY(subject_id,canonical_record_id)
        REFERENCES watch_tower.personal_health_record(subject_id,id) ON DELETE CASCADE,
    FOREIGN KEY(subject_id,candidate_record_id)
        REFERENCES watch_tower.personal_health_record(subject_id,id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS record_overlap_review_candidate_idx
    ON watch_tower.record_overlap_review(subject_id,canonical_record_id,canonical_revision,candidate_record_id,candidate_revision,review_id DESC);

CREATE OR REPLACE FUNCTION watch_tower.prevent_record_overlap_review_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'record overlap review is append only';
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
         WHERE tgname='record_overlap_review_append_only'
           AND tgrelid='watch_tower.record_overlap_review'::regclass
           AND NOT tgisinternal
    ) THEN
        CREATE TRIGGER record_overlap_review_append_only
        BEFORE UPDATE OR DELETE ON watch_tower.record_overlap_review
        FOR EACH ROW EXECUTE FUNCTION watch_tower.prevent_record_overlap_review_mutation();
    END IF;
END $$;
