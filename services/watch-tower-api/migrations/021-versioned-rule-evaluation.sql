CREATE TABLE IF NOT EXISTS watch_tower.rule_release (
    rule_id text NOT NULL CHECK (length(rule_id) BETWEEN 1 AND 128),
    version text NOT NULL CHECK (length(version) BETWEEN 1 AND 128),
    record_types text[] NOT NULL CHECK (cardinality(record_types) > 0),
    decision_model jsonb NOT NULL,
    model_sha256 text NOT NULL CHECK (model_sha256 ~ '^[0-9a-f]{64}$'),
    status text NOT NULL DEFAULT 'draft' CHECK (status IN ('draft','active','retired')),
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    activated_at timestamptz,
    PRIMARY KEY (rule_id, version)
);
CREATE UNIQUE INDEX IF NOT EXISTS rule_release_one_active
    ON watch_tower.rule_release(rule_id) WHERE status='active';

CREATE TABLE IF NOT EXISTS watch_tower.rule_evaluation_queue (
    id bigserial PRIMARY KEY,
    subject_id text NOT NULL,
    record_id text NOT NULL,
    record_revision bigint NOT NULL CHECK (record_revision > 0),
    rule_id text NOT NULL,
    rule_version text NOT NULL,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','claimed','completed','superseded','failed')),
    attempts integer NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    lease_until timestamptz,
    last_error_code text,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    UNIQUE(subject_id,record_id,record_revision,rule_id,rule_version),
    FOREIGN KEY(rule_id,rule_version) REFERENCES watch_tower.rule_release(rule_id,version)
);
CREATE INDEX IF NOT EXISTS rule_evaluation_ready
    ON watch_tower.rule_evaluation_queue(available_at,id)
    WHERE status IN ('pending','claimed');

CREATE TABLE IF NOT EXISTS watch_tower.rule_decision_result (
    decision_id text PRIMARY KEY,
    subject_id text NOT NULL,
    record_id text NOT NULL,
    record_revision bigint NOT NULL,
    rule_id text NOT NULL,
    rule_version text NOT NULL,
    model_sha256 text NOT NULL CHECK (model_sha256 ~ '^[0-9a-f]{64}$'),
    engine_version text NOT NULL,
    input_sha256 text NOT NULL CHECK (input_sha256 ~ '^[0-9a-f]{64}$'),
    result jsonb NOT NULL,
    hsm_sequence bigint,
    status text NOT NULL CHECK (status IN ('active','superseded','redacted')),
    evaluated_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY(rule_id,rule_version) REFERENCES watch_tower.rule_release(rule_id,version)
);
CREATE INDEX IF NOT EXISTS rule_decision_history
    ON watch_tower.rule_decision_result(subject_id,record_id,record_revision,evaluated_at);

ALTER TABLE watch_tower.followup_request
    ADD COLUMN IF NOT EXISTS rule_decision_id text,
    ADD COLUMN IF NOT EXISTS rule_id text,
    ADD COLUMN IF NOT EXISTS rule_version text;
CREATE INDEX IF NOT EXISTS rule_followup_causation
    ON watch_tower.followup_request(rule_id,subject_id,record_id,record_revision)
    WHERE rule_decision_id IS NOT NULL;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conrelid='watch_tower.followup_request'::regclass
           AND conname='followup_cancellation_reason_check'
           AND pg_get_constraintdef(oid) LIKE '%rule_version_superseded%'
    ) THEN
        ALTER TABLE watch_tower.followup_request
            DROP CONSTRAINT IF EXISTS followup_cancellation_reason_check;
        ALTER TABLE watch_tower.followup_request
            ADD CONSTRAINT followup_cancellation_reason_check
            CHECK (cancellation_reason IS NULL OR cancellation_reason IN (
                'record_corrected','record_erased','rule_version_superseded'
            ));
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS watch_tower.rule_release_audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rule_id text NOT NULL,
    version text NOT NULL,
    action text NOT NULL CHECK (action IN ('staged','activated')),
    actor text NOT NULL,
    model_sha256 text NOT NULL CHECK (model_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS watch_tower.erased_personal_record (
    record_hash text PRIMARY KEY CHECK (record_hash ~ '^[0-9a-f]{64}$'),
    subject_hash text CHECK (subject_hash IS NULL OR subject_hash ~ '^[0-9a-f]{64}$'),
    erased_at timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE watch_tower.erased_personal_record IS
    'Pseudonymous record-erasure tombstones for reapplying deletions after restoring an older PostgreSQL backup.';

CREATE OR REPLACE FUNCTION watch_tower.guard_erased_personal_record_reuse()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE candidate_hash text;
BEGIN
    candidate_hash := encode(sha256(convert_to(
        format('personal-record:%s:%s%s',octet_length(NEW.subject_id),NEW.subject_id,NEW.id),
        'UTF8')),'hex');
    IF EXISTS (SELECT 1 FROM watch_tower.erased_personal_record WHERE record_hash=candidate_hash) THEN
        RAISE EXCEPTION 'erased personal record identity cannot be reused';
    END IF;
    RETURN NEW;
END $$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='erased_personal_record_reuse_guard'
                   AND tgrelid='watch_tower.personal_health_record'::regclass AND NOT tgisinternal) THEN
        CREATE TRIGGER erased_personal_record_reuse_guard
        BEFORE INSERT OR UPDATE ON watch_tower.personal_health_record
        FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_erased_personal_record_reuse();
    END IF;
END $$;

CREATE OR REPLACE FUNCTION watch_tower.guard_erased_personal_record_tombstone()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'personal record erasure tombstones are append only';
END $$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='erased_personal_record_append_only'
                   AND tgrelid='watch_tower.erased_personal_record'::regclass AND NOT tgisinternal) THEN
        CREATE TRIGGER erased_personal_record_append_only
        BEFORE UPDATE OR DELETE ON watch_tower.erased_personal_record
        FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_erased_personal_record_tombstone();
    END IF;
END $$;

CREATE OR REPLACE FUNCTION watch_tower.guard_rule_release_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'published rule releases are immutable';
    END IF;
    IF NEW.rule_id<>OLD.rule_id OR NEW.version<>OLD.version
       OR NEW.record_types<>OLD.record_types OR NEW.decision_model<>OLD.decision_model
       OR NEW.model_sha256<>OLD.model_sha256
       OR NEW.created_by<>OLD.created_by OR NEW.created_at<>OLD.created_at THEN
        RAISE EXCEPTION 'rule release content and provenance are immutable';
    END IF;
    IF NEW.status<>OLD.status AND NOT (
        (OLD.status='draft' AND NEW.status='active') OR
        (OLD.status='active' AND NEW.status='retired')
    ) THEN
        RAISE EXCEPTION 'invalid rule release state transition';
    END IF;
    IF OLD.status='draft' AND NEW.status='active' AND NEW.activated_at IS NULL THEN
        RAISE EXCEPTION 'activation timestamp is required';
    END IF;
    IF OLD.status<>'draft' AND NEW.activated_at IS DISTINCT FROM OLD.activated_at THEN
        RAISE EXCEPTION 'activation timestamp is immutable';
    END IF;
    RETURN NEW;
END $$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='rule_release_immutable_guard'
                   AND tgrelid='watch_tower.rule_release'::regclass AND NOT tgisinternal) THEN
        CREATE TRIGGER rule_release_immutable_guard
        BEFORE UPDATE OR DELETE ON watch_tower.rule_release
        FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_rule_release_mutation();
    END IF;
END $$;

CREATE OR REPLACE FUNCTION watch_tower.guard_rule_release_audit_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'rule release audit is append only';
END $$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='rule_release_audit_append_only'
                   AND tgrelid='watch_tower.rule_release_audit'::regclass AND NOT tgisinternal) THEN
        CREATE TRIGGER rule_release_audit_append_only
        BEFORE UPDATE OR DELETE ON watch_tower.rule_release_audit
        FOR EACH ROW EXECUTE FUNCTION watch_tower.guard_rule_release_audit_mutation();
    END IF;
END $$;

CREATE OR REPLACE FUNCTION watch_tower.enqueue_record_rule_evaluations()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE record_kind text;
BEGIN
    record_kind := COALESCE(NEW.snapshot->>'record_type', NEW.snapshot->>'kind');
    IF record_kind IS NULL OR record_kind='' THEN RETURN NEW; END IF;
    UPDATE watch_tower.rule_evaluation_queue
       SET status='superseded', lease_until=NULL, completed_at=now()
     WHERE subject_id=NEW.subject_id AND record_id=NEW.record_id
       AND record_revision<NEW.revision AND status IN ('pending','claimed');
    UPDATE watch_tower.rule_decision_result
       SET status='superseded'
     WHERE subject_id=NEW.subject_id AND record_id=NEW.record_id
       AND record_revision<NEW.revision AND status='active';
    INSERT INTO watch_tower.rule_evaluation_queue
        (subject_id,record_id,record_revision,rule_id,rule_version)
    SELECT NEW.subject_id,NEW.record_id,NEW.revision,r.rule_id,r.version
      FROM watch_tower.rule_release r
     WHERE r.status='active' AND record_kind=ANY(r.record_types)
       AND COALESCE((NEW.snapshot->>'deleted_at') IS NOT NULL,false)=false
    ON CONFLICT(subject_id,record_id,record_revision,rule_id,rule_version) DO NOTHING;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS personal_record_rule_evaluation_enqueue
    ON watch_tower.personal_health_record_revision;
CREATE TRIGGER personal_record_rule_evaluation_enqueue
AFTER INSERT ON watch_tower.personal_health_record_revision
FOR EACH ROW EXECUTE FUNCTION watch_tower.enqueue_record_rule_evaluations();

INSERT INTO watch_tower.schema_migration(version) VALUES(21) ON CONFLICT DO NOTHING;
