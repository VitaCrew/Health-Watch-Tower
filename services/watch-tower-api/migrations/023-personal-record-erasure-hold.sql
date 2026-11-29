ALTER TABLE watch_tower.personal_health_record
    ADD COLUMN IF NOT EXISTS erasure_requested_at timestamptz;

CREATE INDEX IF NOT EXISTS personal_record_erasure_pending_idx
    ON watch_tower.personal_health_record(subject_id,erasure_requested_at)
    WHERE erasure_requested_at IS NOT NULL AND deleted_at IS NULL;

CREATE OR REPLACE FUNCTION watch_tower.enqueue_record_rule_evaluations()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE record_kind text;
BEGIN
    record_kind := COALESCE(NEW.snapshot->>'record_type', NEW.snapshot->>'kind');
    IF record_kind IS NULL OR record_kind='' THEN RETURN NEW; END IF;
    UPDATE watch_tower.rule_evaluation_queue
       SET status='superseded',lease_until=NULL,completed_at=now()
     WHERE subject_id=NEW.subject_id AND record_id=NEW.record_id
       AND record_revision<NEW.revision AND status IN ('pending','claimed');
    UPDATE watch_tower.rule_decision_result
       SET status='superseded'
     WHERE subject_id=NEW.subject_id AND record_id=NEW.record_id
       AND record_revision<NEW.revision AND status='active';
    IF COALESCE((NEW.snapshot->>'deleted_at') IS NOT NULL,false) OR
       COALESCE((NEW.snapshot->>'erasure_requested_at') IS NOT NULL,false) THEN
        RETURN NEW;
    END IF;
    INSERT INTO watch_tower.rule_evaluation_queue
        (subject_id,record_id,record_revision,rule_id,rule_version)
    SELECT NEW.subject_id,NEW.record_id,NEW.revision,r.rule_id,r.version
      FROM watch_tower.rule_release r
     WHERE r.status='active' AND record_kind=ANY(r.record_types)
    ON CONFLICT(subject_id,record_id,record_revision,rule_id,rule_version) DO NOTHING;
    RETURN NEW;
END $$;

INSERT INTO watch_tower.schema_migration(version) VALUES(23) ON CONFLICT DO NOTHING;
