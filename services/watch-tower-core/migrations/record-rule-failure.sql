CREATE TABLE watch_tower.record_rule_failure (
    subject_id text NOT NULL,
    domain_id text NOT NULL,
    record_id text NOT NULL,
    revision bigint NOT NULL,
    reason_code text NOT NULL,
    sqlstate text,
    last_error_code text NOT NULL,
    attempts bigint NOT NULL,
    failed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (subject_id,domain_id,record_id,revision),
    FOREIGN KEY (subject_id,domain_id,record_id,revision)
      REFERENCES watch_tower.record_revision(subject_id,domain_id,record_id,revision) ON DELETE CASCADE
);
