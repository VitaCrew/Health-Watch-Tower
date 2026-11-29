CREATE TABLE IF NOT EXISTS watch_tower.record_source_priority_audit (
    audit_id bigserial PRIMARY KEY,
    source_prefix text NOT NULL,
    previous_priority integer,
    new_priority integer NOT NULL CHECK (new_priority BETWEEN -1000 AND 1000),
    actor_identity text NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS record_source_priority_audit_history
    ON watch_tower.record_source_priority_audit(source_prefix,changed_at DESC,audit_id DESC);

CREATE OR REPLACE FUNCTION watch_tower.prevent_source_priority_audit_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'record source priority audit is append only';
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
         WHERE tgname='record_source_priority_audit_append_only'
           AND tgrelid='watch_tower.record_source_priority_audit'::regclass
           AND NOT tgisinternal
    ) THEN
        CREATE TRIGGER record_source_priority_audit_append_only
        BEFORE UPDATE OR DELETE ON watch_tower.record_source_priority_audit
        FOR EACH ROW EXECUTE FUNCTION watch_tower.prevent_source_priority_audit_mutation();
    END IF;
END $$;

INSERT INTO watch_tower.schema_migration(version) VALUES(22) ON CONFLICT DO NOTHING;
