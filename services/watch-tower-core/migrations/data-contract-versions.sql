CREATE TABLE watch_tower.data_contract_version (
    domain_id text NOT NULL,
    storage text NOT NULL CHECK (storage IN ('record','series')),
    type_id text NOT NULL,
    version bigint NOT NULL,
    definition jsonb NOT NULL,
    PRIMARY KEY (domain_id,storage,type_id,version)
);
ALTER TABLE watch_tower.timetable_record_type ADD COLUMN contract_version bigint NOT NULL DEFAULT 1;
ALTER TABLE watch_tower.series_profile ADD COLUMN contract_version bigint NOT NULL DEFAULT 1;
ALTER TABLE watch_tower.timetable_record_type ADD COLUMN contract_managed boolean NOT NULL DEFAULT false;
ALTER TABLE watch_tower.series_profile ADD COLUMN contract_managed boolean NOT NULL DEFAULT false;
ALTER TABLE watch_tower.record_revision ADD COLUMN contract_version bigint;
ALTER TABLE watch_tower.series_batch ADD COLUMN contract_version bigint;

INSERT INTO watch_tower.data_contract_version
SELECT domain_id,'record',id,contract_version,to_jsonb(t)-'contract_version'-'contract_managed'
FROM watch_tower.timetable_record_type t
UNION ALL
SELECT domain_id,'series',kind,contract_version,to_jsonb(t)-'contract_version'-'contract_managed'
FROM watch_tower.series_profile t;

CREATE FUNCTION watch_tower.capture_data_contract_version() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    definition jsonb := to_jsonb(NEW)-'contract_version'-'contract_managed';
    kind text := definition->>TG_ARGV[1];
BEGIN
    IF TG_OP='UPDATE' THEN
        NEW.contract_managed := OLD.contract_managed OR NEW.contract_managed;
        IF (to_jsonb(OLD)-'contract_version'-'contract_managed')=definition THEN
            NEW.contract_version := OLD.contract_version;
            RETURN NEW;
        END IF;
        IF OLD.contract_managed
           AND current_setting('watch_tower.activating_data_contract',true) IS DISTINCT FROM 'on' THEN
            RAISE EXCEPTION 'managed data contracts require a checked activation';
        END IF;
        NEW.contract_version := OLD.contract_version+1;
    ELSIF TG_WHEN='BEFORE' THEN
        SELECT coalesce(max(version),0)+1 INTO NEW.contract_version
        FROM watch_tower.data_contract_version
        WHERE (domain_id,storage,type_id)=(NEW.domain_id,TG_ARGV[0],kind);
        RETURN NEW;
    END IF;
    INSERT INTO watch_tower.data_contract_version VALUES
        (NEW.domain_id,TG_ARGV[0],kind,NEW.contract_version,definition);
    RETURN NEW;
END
$$;
CREATE TRIGGER capture_record_contract
BEFORE INSERT OR UPDATE ON watch_tower.timetable_record_type
FOR EACH ROW EXECUTE FUNCTION watch_tower.capture_data_contract_version('record','id');
CREATE TRIGGER capture_series_contract
BEFORE INSERT OR UPDATE ON watch_tower.series_profile
FOR EACH ROW EXECUTE FUNCTION watch_tower.capture_data_contract_version('series','kind');

CREATE FUNCTION watch_tower.pin_write_contract() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME='record_revision' THEN
        SELECT contract_version INTO NEW.contract_version FROM watch_tower.timetable_record_type
        WHERE (domain_id,id)=(NEW.domain_id,NEW.snapshot->>'record_type');
    ELSE
        SELECT contract_version INTO NEW.contract_version FROM watch_tower.series_profile
        WHERE (domain_id,kind)=(NEW.domain_id,NEW.kind);
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER pin_record_revision_contract BEFORE INSERT ON watch_tower.record_revision
FOR EACH ROW EXECUTE FUNCTION watch_tower.pin_write_contract();
CREATE TRIGGER pin_series_batch_contract BEFORE INSERT ON watch_tower.series_batch
FOR EACH ROW EXECUTE FUNCTION watch_tower.pin_write_contract();

CREATE TRIGGER capture_new_record_contract AFTER INSERT ON watch_tower.timetable_record_type
FOR EACH ROW EXECUTE FUNCTION watch_tower.capture_data_contract_version('record','id');
CREATE TRIGGER capture_new_series_contract AFTER INSERT ON watch_tower.series_profile
FOR EACH ROW EXECUTE FUNCTION watch_tower.capture_data_contract_version('series','kind');
