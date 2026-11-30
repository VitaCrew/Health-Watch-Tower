CREATE TABLE watch_tower.record_rule_failure (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text NOT NULL,
    revision bigint NOT NULL,
    reason_code text NOT NULL,
    sqlstate text,
    attempts bigint NOT NULL,
    failed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (subject_id,domain_id,record_id,revision),
    FOREIGN KEY (subject_id,domain_id,record_id,revision)
      REFERENCES watch_tower.record_revision(subject_id,domain_id,record_id,revision) ON DELETE CASCADE
);

-- A terminal revision does not contribute any state. Earlier state derived
-- from that same record and subsequent dependent state must be hidden until
-- processing can resume from an unaffected prefix.
CREATE OR REPLACE FUNCTION watch_tower.state_source_cutoff(
    p_subject text,p_domain text,p_machine text,p_entity text
) RETURNS timestamptz LANGUAGE sql STABLE AS $$
    SELECT min(t.processed_at)
    FROM watch_tower.state_machine_transition t
    LEFT JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=
        (t.subject_id,t.domain_id,t.origin_record_id)
    WHERE (t.subject_id,t.domain_id,t.machine_id,t.entity_id)=(p_subject,p_domain,p_machine,p_entity)
      AND t.applied AND t.source_invalidated_at IS NULL AND t.origin_record_id IS NOT NULL
      AND (
        EXISTS (
          SELECT FROM watch_tower.record_rule_failure f
          JOIN watch_tower.record_revision h
            ON (h.subject_id,h.domain_id,h.record_id)=(f.subject_id,f.domain_id,f.record_id)
           AND h.revision<f.revision
          WHERE (f.subject_id,f.domain_id,f.record_id)=(t.subject_id,t.domain_id,t.origin_record_id)
            AND t.event_key=h.record_id||':'||h.revision::text
        ) OR (
          EXISTS (
            SELECT FROM watch_tower.record_source_access_policy p
            WHERE p.domain_filter IN ('',t.domain_id) AND starts_with(t.origin_record_id,p.record_id_prefix)
          )
          AND (r.id IS NULL OR r.deleted_at IS NOT NULL OR r.erasure_requested_at IS NOT NULL
               OR NOT watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,r.payload))
        )
      );
$$;
