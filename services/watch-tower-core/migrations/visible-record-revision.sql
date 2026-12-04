CREATE FUNCTION watch_tower.visible_record_revision(
    p_subject text, p_domain text, p_record text, p_revision bigint, p_bindings jsonb
) RETURNS TABLE(snapshot jsonb, changed_at timestamptz)
LANGUAGE sql STABLE AS $$
    SELECT v.snapshot,h.changed_at
    FROM watch_tower.retained_record r
    JOIN watch_tower.retained_record_revision v
      ON (v.subject_id,v.domain_id,v.record_id)=(r.subject_id,r.domain_id,r.id)
    JOIN watch_tower.record_revision h
      ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(v.subject_id,v.domain_id,v.record_id,v.revision)
    JOIN watch_tower.timetable_record_type t
      ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
    CROSS JOIN LATERAL (
        SELECT t.record_change_policy->>'owner_field' AS field,
               coalesce(p_bindings->>(t.record_change_policy->>'owner_binding_type'),r.subject_id) AS binding
    ) owner
    WHERE (r.subject_id,r.domain_id,r.id,v.revision)=(p_subject,p_domain,p_record,p_revision)
      AND h.operation<>'deleted'
      AND watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,v.snapshot->'payload')
      AND (owner.field IS NULL OR
           (coalesce(r.payload->>owner.field,r.subject_id)=owner.binding
            AND coalesce((v.snapshot->'payload')->>owner.field,r.subject_id)=owner.binding));
$$;
