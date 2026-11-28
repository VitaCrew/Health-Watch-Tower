CREATE SCHEMA IF NOT EXISTS watch_tower;

CREATE TABLE IF NOT EXISTS watch_tower.personal_health_record (
    id text NOT NULL,
    subject_id text NOT NULL,
    record_type text NOT NULL CHECK (record_type IN ('exercise','meal','medication','sleep','water','strength')),
    occurred_at timestamptz NOT NULL DEFAULT now(),
    recorded_at timestamptz NOT NULL DEFAULT now(),
    scheduled_at timestamptz,
    started_at timestamptz,
    ended_at timestamptz,
    timezone text,
    source text NOT NULL DEFAULT 'manual',
    source_record_id text,
    workflow_run_id text,
    idempotency_key text NOT NULL DEFAULT ('record:' || gen_random_uuid()::text),
    request_sha256 text,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(payload) = 'object'),
    deleted_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (subject_id, idempotency_key),
    PRIMARY KEY(subject_id,id),
    CHECK (started_at IS NULL OR ended_at IS NULL OR started_at <= ended_at),
    CHECK (request_sha256 IS NULL OR request_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE INDEX IF NOT EXISTS personal_health_record_subject_time_idx
    ON watch_tower.personal_health_record (subject_id, occurred_at DESC, id DESC)
    WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS personal_health_record_subject_kind_time_idx
    ON watch_tower.personal_health_record (subject_id, record_type, occurred_at DESC)
    WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS personal_health_record_workflow_idx
    ON watch_tower.personal_health_record (subject_id, workflow_run_id)
    WHERE workflow_run_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS watch_tower.personal_health_record_revision (
    subject_id text NOT NULL,
    record_id text NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    changed_at timestamptz NOT NULL DEFAULT now(),
    actor_id text NOT NULL,
    operation text NOT NULL CHECK (operation IN ('created','corrected','deleted')),
    snapshot jsonb NOT NULL CHECK (jsonb_typeof(snapshot) = 'object'),
    PRIMARY KEY (subject_id,record_id,revision),
    FOREIGN KEY(subject_id,record_id)
        REFERENCES watch_tower.personal_health_record(subject_id,id) ON DELETE CASCADE
);

-- Keep existing user-entered facts in place while making the shared table the
-- sole write source for these record types.
INSERT INTO watch_tower.personal_health_record
    (id,subject_id,record_type,occurred_at,recorded_at,source,idempotency_key,payload,revision,deleted_at)
SELECT id,subject_id,kind,occurred_at,recorded_at,'hsm-diary','diary:' || id,details,revision,deleted_at
FROM avatar_hsm.diary_entry
ON CONFLICT(subject_id,id) DO NOTHING;

INSERT INTO watch_tower.personal_health_record
    (id,subject_id,record_type,occurred_at,started_at,ended_at,recorded_at,source,idempotency_key,payload)
SELECT id,subject_id,'sleep',started_at,started_at,completed_at,completed_at,'hsm-sleep',
       'sleep:' || id,jsonb_build_object('started_at',started_at,'completed_at',completed_at)
FROM avatar_hsm.sleep_session
ON CONFLICT(subject_id,id) DO NOTHING;

INSERT INTO watch_tower.personal_health_record
    (id,subject_id,record_type,occurred_at,scheduled_at,source,source_record_id,
     idempotency_key,payload,recorded_at)
SELECT id,subject_id,'medication',responded_at,scheduled_at,'openhuman-workflow',item_seq,
       'medication:' || id,jsonb_build_object('dose_id',id,'response',response),responded_at
FROM avatar_hsm.dose
WHERE response IN ('taken','skipped') AND responded_at IS NOT NULL
ON CONFLICT(subject_id,id) DO NOTHING;
-- The dose table remains a schedule/eligibility source. Confirmed outcomes now
-- live in the common record; clear the legacy response mirror.
UPDATE avatar_hsm.dose SET response=NULL,responded_at=NULL
WHERE response IS NOT NULL OR responded_at IS NOT NULL;

INSERT INTO watch_tower.personal_health_record
    (id,subject_id,record_type,occurred_at,started_at,ended_at,source,source_record_id,
     idempotency_key,payload,created_at,updated_at)
SELECT 'wearable:' || provider || ':' || kind || ':' || source || ':' || source_id,
       subject_id,CASE WHEN kind='workout' THEN 'exercise' ELSE 'sleep' END,
       started_at,started_at,ended_at,provider || ':' || source,source_id,
       'wearable:' || provider || ':' || kind || ':' || source || ':' || source_id,
       jsonb_build_object('provider',provider,'provider_kind',kind,'source',source,'source_id',source_id),
       modified_at,modified_at
FROM avatar_hsm.wearable_record
WHERE kind IN ('workout','sleep')
ON CONFLICT(subject_id,id) DO NOTHING;

INSERT INTO watch_tower.personal_health_record_revision(subject_id,record_id,revision,actor_id,operation,snapshot)
SELECT subject_id,id,revision,'migration:099','created',to_jsonb(r)
FROM watch_tower.personal_health_record r
ON CONFLICT(subject_id,record_id,revision) DO NOTHING;

CREATE OR REPLACE FUNCTION avatar_hsm.sync_wearable_session_to_common_record()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    record_id text;
    record_kind text;
    current_revision bigint;
BEGIN
    IF TG_OP='DELETE' THEN
        record_id := 'wearable:' || OLD.provider || ':' || OLD.kind || ':' || OLD.source || ':' || OLD.source_id;
        UPDATE watch_tower.personal_health_record
           SET deleted_at=COALESCE(deleted_at,now()),revision=revision+1,updated_at=now()
         WHERE subject_id=OLD.subject_id AND id=record_id AND deleted_at IS NULL
         RETURNING revision INTO current_revision;
        IF current_revision IS NOT NULL THEN
            INSERT INTO watch_tower.personal_health_record_revision
                (subject_id,record_id,revision,actor_id,operation,snapshot)
            SELECT subject_id,id,current_revision,'service:hsm-wearable','deleted',to_jsonb(r)
            FROM watch_tower.personal_health_record r
            WHERE subject_id=OLD.subject_id AND id=record_id
            ON CONFLICT ON CONSTRAINT personal_health_record_revision_pkey DO NOTHING;
        END IF;
        RETURN OLD;
    END IF;
    IF NEW.kind NOT IN ('workout','sleep') THEN
        RETURN NEW;
    END IF;
    record_kind := CASE WHEN NEW.kind='workout' THEN 'exercise' ELSE 'sleep' END;
    record_id := 'wearable:' || NEW.provider || ':' || NEW.kind || ':' || NEW.source || ':' || NEW.source_id;
    INSERT INTO watch_tower.personal_health_record
        (id,subject_id,record_type,occurred_at,started_at,ended_at,source,source_record_id,
         idempotency_key,payload)
    VALUES(record_id,NEW.subject_id,record_kind,NEW.started_at,NEW.started_at,NEW.ended_at,
        NEW.provider || ':' || NEW.source,NEW.source_id,record_id,
        jsonb_build_object('provider',NEW.provider,'provider_kind',NEW.kind,'source',NEW.source,'source_id',NEW.source_id))
    ON CONFLICT(subject_id,id) DO UPDATE SET
        record_type=excluded.record_type,occurred_at=excluded.occurred_at,
        started_at=excluded.started_at,ended_at=excluded.ended_at,
        source=excluded.source,source_record_id=excluded.source_record_id,
        payload=excluded.payload,revision=watch_tower.personal_health_record.revision+1,
        deleted_at=NULL,updated_at=now()
    WHERE (watch_tower.personal_health_record.record_type,
           watch_tower.personal_health_record.occurred_at,
           watch_tower.personal_health_record.started_at,
           watch_tower.personal_health_record.ended_at,
           watch_tower.personal_health_record.payload,
           watch_tower.personal_health_record.deleted_at)
       IS DISTINCT FROM
          (excluded.record_type,excluded.occurred_at,excluded.started_at,
           excluded.ended_at,excluded.payload,excluded.deleted_at)
    RETURNING revision INTO current_revision;
    IF current_revision IS NOT NULL THEN
        INSERT INTO watch_tower.personal_health_record_revision
            (subject_id,record_id,revision,actor_id,operation,snapshot)
        SELECT subject_id,id,current_revision,'service:hsm-wearable',
               CASE WHEN current_revision=1 THEN 'created' ELSE 'corrected' END,to_jsonb(r)
        FROM watch_tower.personal_health_record r
        WHERE subject_id=NEW.subject_id AND id=record_id
        ON CONFLICT ON CONSTRAINT personal_health_record_revision_pkey DO NOTHING;
    END IF;
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS wearable_session_common_record ON avatar_hsm.wearable_record;
CREATE TRIGGER wearable_session_common_record
AFTER INSERT OR UPDATE OR DELETE ON avatar_hsm.wearable_record
FOR EACH ROW EXECUTE FUNCTION avatar_hsm.sync_wearable_session_to_common_record();

DROP TABLE avatar_hsm.diary_entry;
CREATE VIEW avatar_hsm.diary_entry AS
SELECT subject_id,id,record_type AS kind,payload AS details,recorded_at,revision,deleted_at,occurred_at
FROM watch_tower.personal_health_record
WHERE record_type IN ('meal','water','strength');

DROP TABLE avatar_hsm.sleep_session;
CREATE VIEW avatar_hsm.sleep_session AS
SELECT id,subject_id,started_at,ended_at AS completed_at
FROM watch_tower.personal_health_record
WHERE record_type='sleep' AND deleted_at IS NULL;
