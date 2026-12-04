CREATE TABLE watch_tower.record_file (
    id text PRIMARY KEY CHECK (id ~ '^[a-f0-9]{48}$'),
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL,
    record_type text NOT NULL,
    uploader text NOT NULL,
    request_key text NOT NULL,
    filename text NOT NULL,
    media_type text NOT NULL,
    byte_count bigint NOT NULL CHECK (byte_count > 0),
    sha256 text NOT NULL CHECK (sha256 ~ '^[a-f0-9]{64}$'),
    expires_at timestamptz NOT NULL DEFAULT (now() + interval '1 hour'),
    ready_at timestamptz,
    record_id text,
    UNIQUE (subject_id, domain_id, uploader, request_key),
    UNIQUE (subject_id, domain_id, record_id, id),
    FOREIGN KEY (subject_id, domain_id, record_id)
        REFERENCES watch_tower.record (subject_id, domain_id, id) ON DELETE CASCADE
);

CREATE INDEX record_file_expiry ON watch_tower.record_file (expires_at)
    WHERE record_id IS NULL;
CREATE INDEX record_file_parent ON watch_tower.record_file (subject_id, domain_id, record_id);

CREATE TABLE watch_tower.record_revision_file (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text NOT NULL,
    revision bigint NOT NULL,
    file_id text NOT NULL,
    PRIMARY KEY (subject_id, domain_id, record_id, revision, file_id),
    FOREIGN KEY (subject_id, domain_id, record_id, revision)
        REFERENCES watch_tower.record_revision (subject_id, domain_id, record_id, revision) ON DELETE CASCADE,
    FOREIGN KEY (subject_id, domain_id, record_id, file_id)
        REFERENCES watch_tower.record_file (subject_id, domain_id, record_id, id) ON DELETE CASCADE
);

CREATE TABLE watch_tower.record_file_deletion (
    file_id text PRIMARY KEY CHECK (file_id ~ '^[a-f0-9]{48}$'),
    subject_hash text NOT NULL,
    record_hash text,
    queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    retry_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX record_file_deletion_due ON watch_tower.record_file_deletion (retry_at, queued_at);

CREATE FUNCTION watch_tower.queue_record_file_deletion() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO watch_tower.record_file_deletion (file_id, subject_hash, record_hash)
    VALUES (OLD.id, encode(sha256(convert_to(OLD.subject_id, 'UTF8')), 'hex'),
        CASE WHEN OLD.record_id IS NOT NULL THEN
            watch_tower.record_scope_hash(OLD.subject_id, OLD.domain_id, OLD.record_id) END)
    ON CONFLICT (file_id) DO NOTHING;
    RETURN OLD;
END;
$$;

CREATE TRIGGER queue_record_file_deletion BEFORE DELETE ON watch_tower.record_file
    FOR EACH ROW EXECUTE FUNCTION watch_tower.queue_record_file_deletion();

CREATE FUNCTION watch_tower.carry_record_revision_files() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO watch_tower.record_revision_file (subject_id, domain_id, record_id, revision, file_id)
    SELECT subject_id, domain_id, record_id, NEW.revision, file_id
      FROM watch_tower.record_revision_file
     WHERE (subject_id, domain_id, record_id, revision) =
           (NEW.subject_id, NEW.domain_id, NEW.record_id, NEW.revision - 1);
    RETURN NEW;
END;
$$;

CREATE TRIGGER carry_record_revision_files AFTER INSERT ON watch_tower.record_revision
    FOR EACH ROW WHEN (NEW.operation = 'corrected')
    EXECUTE FUNCTION watch_tower.carry_record_revision_files();
