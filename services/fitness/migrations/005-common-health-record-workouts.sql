-- Workout sessions are the common health record. Fitness keeps only typed set
-- detail and links that detail to the canonical record ID.
INSERT INTO watch_tower.personal_health_record
    (id,subject_id,record_type,occurred_at,started_at,ended_at,timezone,source,
     workflow_run_id,idempotency_key,request_sha256,payload,created_at)
SELECT id,owner_id,'exercise',performed_at,performed_at,performed_at,timezone,source,
       workflow_run_id,'fitness:' || request_key,request_sha256,
       jsonb_build_object('request_key',request_key,'owner_id',owner_id),created_at
FROM fitness.workout_sessions
ON CONFLICT (subject_id,id) DO NOTHING;

INSERT INTO watch_tower.personal_health_record_revision
    (subject_id,record_id,revision,actor_id,operation,snapshot)
SELECT r.subject_id,r.id,r.revision,'migration:fitness-common-records','created',to_jsonb(r)
FROM watch_tower.personal_health_record r
JOIN fitness.workout_sessions w ON w.id=r.id
WHERE r.record_type='exercise'
ON CONFLICT(subject_id,record_id,revision) DO NOTHING;

INSERT INTO fitness.hsm_state_outbox
    (event_id,owner_id,subject_id,record_id,record_kind,revision,deleted,fact,occurred_at)
SELECT 'fitness-set:' || s.id || ':' || s.revision,w.owner_id,w.owner_id,s.id,'workout_set',
       s.revision,s.deleted_at IS NOT NULL,
       CASE WHEN s.deleted_at IS NULL THEN jsonb_build_object(
           'exercise_id',s.exercise_id,'variant_id',s.variant_id,'reps',s.reps,
           'load_kg',s.load_kg,'load_mode',s.load_mode,'rpe',s.rpe,'set_type',s.set_type,
           'workout_id',w.id
       ) ELSE '{}'::jsonb END,
       w.performed_at
FROM fitness.workout_sets s
JOIN fitness.workout_sessions w ON w.id=s.workout_id
ON CONFLICT(event_id) DO NOTHING;

ALTER TABLE fitness.workout_sets
    DROP CONSTRAINT IF EXISTS workout_sets_workout_id_fkey;
ALTER TABLE fitness.workout_sets
    ADD COLUMN IF NOT EXISTS subject_id text;
UPDATE fitness.workout_sets s
   SET subject_id=r.subject_id
  FROM watch_tower.personal_health_record r
 WHERE r.id=s.workout_id AND r.record_type='exercise' AND s.subject_id IS NULL;
ALTER TABLE fitness.workout_sets
    ALTER COLUMN subject_id SET NOT NULL;
ALTER TABLE fitness.workout_sets
    ADD CONSTRAINT workout_sets_common_record_fkey
    FOREIGN KEY(subject_id,workout_id)
    REFERENCES watch_tower.personal_health_record(subject_id,id) ON DELETE CASCADE;
DO $$
DECLARE relation_kind "char";
BEGIN
    SELECT c.relkind INTO relation_kind
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE n.nspname='fitness' AND c.relname='workout_sessions';
    IF relation_kind='r' THEN
        DROP TABLE fitness.workout_sessions;
    END IF;
END $$;

CREATE OR REPLACE VIEW fitness.workout_sessions AS
SELECT id, COALESCE(payload->>'owner_id',subject_id) AS owner_id, payload->>'request_key' AS request_key,
       workflow_run_id, request_sha256, occurred_at AS performed_at, timezone,
       source, created_at, deleted_at
FROM watch_tower.personal_health_record
WHERE record_type='exercise' AND deleted_at IS NULL;
