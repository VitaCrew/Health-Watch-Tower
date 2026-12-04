CREATE TABLE watch_tower.source_position_fence (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    source_id text NOT NULL,
    identity_hash text NOT NULL,
    position bigint NOT NULL CHECK(position>=0),
    fingerprint text NOT NULL,
    record_id text,
    removed boolean NOT NULL,
    PRIMARY KEY(subject_id,domain_id,source_id,identity_hash),
    FOREIGN KEY(subject_id,domain_id,source_id)
        REFERENCES watch_tower.ingest_source(subject_id,domain_id,source_id) ON DELETE CASCADE
);

CREATE TABLE watch_tower.source_freshness_policy (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL, source_id text NOT NULL, storage text NOT NULL, type_id text NOT NULL,
    max_age_seconds integer NOT NULL CHECK(max_age_seconds BETWEEN 60 AND 2592000),
    effective_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(subject_id,domain_id,source_id,storage,type_id),
    CHECK(storage IN ('record','event','series'))
);

CREATE TABLE watch_tower.feed_signing_key (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    secret bytea NOT NULL
);
INSERT INTO watch_tower.feed_signing_key(secret)
    VALUES(sha256(convert_to(gen_random_uuid()::text||gen_random_uuid()::text,'UTF8')));

CREATE TABLE watch_tower.record_feed_head (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL, record_type text NOT NULL, position bigint NOT NULL, floor bigint NOT NULL DEFAULT 0,
    PRIMARY KEY(subject_id,domain_id,record_type)
);
CREATE TABLE watch_tower.record_feed_entry (
    subject_id text NOT NULL, domain_id text NOT NULL, position bigint NOT NULL,
    record_type text NOT NULL, record_id text, changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(subject_id,domain_id,record_type,position),
    FOREIGN KEY(subject_id,domain_id,record_type) REFERENCES watch_tower.record_feed_head ON DELETE CASCADE
);
CREATE INDEX record_feed_reference ON watch_tower.record_feed_entry(subject_id,domain_id,record_type,record_id)
    WHERE record_id IS NOT NULL;
CREATE INDEX record_feed_expiry ON watch_tower.record_feed_entry(changed_at);
CREATE FUNCTION watch_tower.enqueue_record_feed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s text; d text; target_id text; kind text; next_position bigint;
BEGIN
    IF TG_TABLE_NAME='record_revision' THEN
        s:=NEW.subject_id; d:=NEW.domain_id; target_id:=NEW.record_id; kind:=NEW.snapshot->>'record_type';
    ELSIF TG_OP='DELETE' THEN
        s:=OLD.subject_id; d:=OLD.domain_id; target_id:=OLD.id; kind:=OLD.record_type;
    ELSE
        s:=NEW.subject_id; d:=NEW.domain_id; target_id:=NEW.id; kind:=NEW.record_type;
    END IF;
    IF kind IS NULL OR NOT EXISTS(SELECT FROM watch_tower.subject WHERE watch_tower.subject.id=s AND lifecycle_state='active') THEN
        RETURN NULL;
    END IF;
    IF TG_TABLE_NAME='record' THEN
      IF TG_OP='DELETE' OR NEW.erasure_requested_at IS NOT NULL THEN
        UPDATE watch_tower.record_feed_entry SET record_id=NULL
          WHERE (subject_id,domain_id,record_type,record_id)=(s,d,kind,target_id);
        DELETE FROM watch_tower.record_import_batch b WHERE (b.subject_id,b.domain_id)=(s,d)
          AND EXISTS(SELECT FROM jsonb_array_elements(b.changes) x WHERE x->>'id'=target_id);
        UPDATE watch_tower.source_position_fence SET record_id=NULL,removed=true,fingerprint=''
          WHERE (subject_id,domain_id,record_id)=(s,d,target_id);
        target_id:=NULL;
      END IF;
    END IF;
    INSERT INTO watch_tower.record_feed_head AS h(subject_id,domain_id,record_type,position)
    VALUES(s,d,kind,1) ON CONFLICT(subject_id,domain_id,record_type) DO UPDATE SET position=h.position+1
    RETURNING position INTO next_position;
    INSERT INTO watch_tower.record_feed_entry(subject_id,domain_id,position,record_type,record_id)
    VALUES(s,d,next_position,kind,target_id);
    RETURN NULL;
END $$;
CREATE TRIGGER publish_record_feed AFTER INSERT ON watch_tower.record_revision
    FOR EACH ROW EXECUTE FUNCTION watch_tower.enqueue_record_feed();
CREATE TRIGGER publish_record_feed_removal AFTER DELETE OR UPDATE OF erasure_requested_at ON watch_tower.record
    FOR EACH ROW EXECUTE FUNCTION watch_tower.enqueue_record_feed();

CREATE TABLE watch_tower.record_import_batch (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL, actor_id text NOT NULL, client_id text NOT NULL, id text NOT NULL,
    changes jsonb NOT NULL, fingerprint text NOT NULL,
    status text NOT NULL DEFAULT 'staged' CHECK(status IN ('staged','published','cancelled')),
    result jsonb, expires_at timestamptz NOT NULL DEFAULT clock_timestamp()+interval '1 day',
    PRIMARY KEY(subject_id,domain_id,actor_id,client_id,id)
);
CREATE INDEX record_import_expiry ON watch_tower.record_import_batch(expires_at);

ALTER TABLE watch_tower.ingest_event_key ADD COLUMN trace_id uuid;
ALTER TABLE watch_tower.ingest_event_key ALTER COLUMN trace_id SET DEFAULT gen_random_uuid();
CREATE UNIQUE INDEX event_trace_id ON watch_tower.ingest_event_key(trace_id);

CREATE TABLE watch_tower.event_count_bucket (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL, kind text NOT NULL, day date NOT NULL,
    dirty boolean NOT NULL DEFAULT true, count bigint CHECK(count>=0),
    PRIMARY KEY(subject_id,domain_id,kind,day)
);
CREATE TABLE watch_tower.event_count_profile (
    domain_id text NOT NULL, kind text NOT NULL, PRIMARY KEY(domain_id,kind)
);
CREATE FUNCTION watch_tower.invalidate_event_count() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE item watch_tower.ingest_event;
BEGIN
    IF TG_OP='DELETE' THEN item:=OLD; ELSE item:=NEW; END IF;
    PERFORM pg_advisory_xact_lock_shared(hashtextextended(jsonb_build_array('event-count',item.domain_id,item.kind)::text,0));
    IF EXISTS(SELECT FROM watch_tower.event_count_profile p WHERE (p.domain_id,p.kind)=(item.domain_id,item.kind))
       AND EXISTS(SELECT FROM watch_tower.subject s WHERE s.id=item.subject_id AND s.lifecycle_state='active') THEN
        INSERT INTO watch_tower.event_count_bucket(subject_id,domain_id,kind,day)
        VALUES(item.subject_id,item.domain_id,item.kind,(item.occurred_at AT TIME ZONE 'UTC')::date)
        ON CONFLICT(subject_id,domain_id,kind,day) DO UPDATE SET dirty=true;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER invalidate_event_count AFTER INSERT OR DELETE ON watch_tower.ingest_event
    FOR EACH ROW EXECUTE FUNCTION watch_tower.invalidate_event_count();

CREATE TABLE watch_tower.record_validity (
    subject_id text NOT NULL, domain_id text NOT NULL, record_id text NOT NULL,
    record_revision bigint NOT NULL, version bigint NOT NULL CHECK(version>0), valid_from timestamptz NOT NULL, valid_until timestamptz NOT NULL,
    known_from timestamptz NOT NULL DEFAULT clock_timestamp(), known_until timestamptz,
    PRIMARY KEY(subject_id,domain_id,record_id,valid_from,known_from),
    FOREIGN KEY(subject_id,domain_id,record_id) REFERENCES watch_tower.record(subject_id,domain_id,id) ON DELETE CASCADE,
    CHECK(valid_from<valid_until AND (known_until IS NULL OR known_until>known_from))
);
CREATE INDEX record_validity_current ON watch_tower.record_validity(subject_id,domain_id,record_id,valid_from)
    WHERE known_until IS NULL;

CREATE TABLE watch_tower.private_count_consent (
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    domain_id text NOT NULL, client_id text NOT NULL, enabled boolean NOT NULL,
    PRIMARY KEY(subject_id,domain_id)
);
CREATE TABLE watch_tower.private_count_budget (
    subject_id text PRIMARY KEY REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    releases integer NOT NULL CHECK(releases BETWEEN 1 AND 4)
);
CREATE TABLE watch_tower.private_count_definition (
    id text PRIMARY KEY, domain_id text NOT NULL, kind text NOT NULL,
    starts_at timestamptz NOT NULL, ends_at timestamptz NOT NULL,
    definition_hash text NOT NULL
);
CREATE TABLE watch_tower.private_count_member (
    id text NOT NULL REFERENCES watch_tower.private_count_definition ON DELETE CASCADE,
    subject_id text NOT NULL REFERENCES watch_tower.subject(id) ON DELETE CASCADE,
    PRIMARY KEY(id,subject_id)
);
CREATE TABLE watch_tower.private_count_release (
    id text PRIMARY KEY REFERENCES watch_tower.private_count_definition ON DELETE CASCADE,
    noisy_count bigint NOT NULL CHECK(noisy_count>=0),
    at timestamptz NOT NULL DEFAULT clock_timestamp()
);
