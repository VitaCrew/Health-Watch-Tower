ALTER TABLE watch_tower.data_sharing_policy
    ADD COLUMN policy_version bigint NOT NULL DEFAULT 1 CHECK (policy_version > 0);

ALTER TABLE watch_tower.external_copy
    ADD COLUMN sharing_policy_version bigint CHECK (sharing_policy_version > 0);

UPDATE watch_tower.external_copy c SET sharing_policy_version=p.policy_version
FROM watch_tower.data_sharing_policy p
WHERE (c.subject_id,c.domain_id,c.recipient)=(p.subject_id,p.domain_id,p.client_id)
  AND c.revoked_at IS NULL;
