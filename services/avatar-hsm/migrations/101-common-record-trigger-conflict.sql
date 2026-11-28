-- The revision table's column names overlap a PL/pgSQL local variable. Name
-- its unique constraint explicitly so a wearable session can create a common
-- record revision without triggering an ambiguous-conflict-target error.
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
            SELECT r.subject_id,r.id,current_revision,'service:hsm-wearable','deleted',to_jsonb(r)
              FROM watch_tower.personal_health_record r
             WHERE r.subject_id=OLD.subject_id AND r.id=record_id
            ON CONFLICT ON CONSTRAINT personal_health_record_revision_pkey DO NOTHING;
        END IF;
        RETURN OLD;
    END IF;
    IF NEW.kind NOT IN ('workout','sleep') THEN RETURN NEW; END IF;
    record_kind := CASE WHEN NEW.kind='workout' THEN 'exercise' ELSE 'sleep' END;
    record_id := 'wearable:' || NEW.provider || ':' || NEW.kind || ':' || NEW.source || ':' || NEW.source_id;
    INSERT INTO watch_tower.personal_health_record
        (id,subject_id,record_type,occurred_at,started_at,ended_at,source,source_record_id,idempotency_key,payload)
    VALUES(record_id,NEW.subject_id,record_kind,NEW.started_at,NEW.started_at,NEW.ended_at,
        NEW.provider || ':' || NEW.source,NEW.source_id,record_id,
        jsonb_build_object('provider',NEW.provider,'provider_kind',NEW.kind,'source',NEW.source,'source_id',NEW.source_id))
    ON CONFLICT(subject_id,id) DO UPDATE SET
        record_type=excluded.record_type,occurred_at=excluded.occurred_at,
        started_at=excluded.started_at,ended_at=excluded.ended_at,source=excluded.source,
        source_record_id=excluded.source_record_id,payload=excluded.payload,
        revision=watch_tower.personal_health_record.revision+1,deleted_at=NULL,updated_at=now()
    WHERE (watch_tower.personal_health_record.record_type,watch_tower.personal_health_record.occurred_at,
           watch_tower.personal_health_record.started_at,watch_tower.personal_health_record.ended_at,
           watch_tower.personal_health_record.payload,watch_tower.personal_health_record.deleted_at)
       IS DISTINCT FROM (excluded.record_type,excluded.occurred_at,excluded.started_at,
           excluded.ended_at,excluded.payload,excluded.deleted_at)
    RETURNING revision INTO current_revision;
    IF current_revision IS NOT NULL THEN
        INSERT INTO watch_tower.personal_health_record_revision
            (subject_id,record_id,revision,actor_id,operation,snapshot)
        SELECT r.subject_id,r.id,current_revision,'service:hsm-wearable',
               CASE WHEN current_revision=1 THEN 'created' ELSE 'corrected' END,to_jsonb(r)
          FROM watch_tower.personal_health_record r
         WHERE r.subject_id=NEW.subject_id AND r.id=record_id
        ON CONFLICT ON CONSTRAINT personal_health_record_revision_pkey DO NOTHING;
    END IF;
    RETURN NEW;
END $$;
