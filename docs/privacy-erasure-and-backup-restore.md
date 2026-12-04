# Privacy erasure and backup restore

Health Watch Tower can erase a subject from its live PostgreSQL database and
remove its OpenFGA relationships. The result lists removed registered source connections in `source_connections_removed`. A pre-erasure database backup can still
contain the old records. The erasure manifest carries only SHA-256 subject and
record hashes; these are still pseudonymous personal data and must be protected.

The `erase-record` command requires the subject, domain, and record identifiers.
It marks the record pending, requests cancellation of linked AI Agent Workflows,
and supersedes queued rule evaluations in one transaction. While cleanup is
pending, Watch Tower blocks ordinary MCP reads and writes for that subject in
the affected domain. Workflow delivery alerts and cancellation acknowledgements
remain available. If the command returns `erased:false`, check
`get_followup_delivery_alerts`, stop the affected Workflow, complete its data
cleanup, and acknowledge it. Rerun the command to delete the record and clear
the temporary hold. The result lists registered projections that changed in
`updated_consumers`.

Registered integration handlers capture source references before deletion. When
a handler is linked to a state machine, Watch Tower redacts and replays that
machine before cleaning up the captured references in the same transaction.

Watch Tower stores a record hash tombstone when erasure is requested, including
while Workflow cancellation is pending. Each record fingerprint includes its
domain, so the manifest affects the intended record even when another domain
uses the same ID.

## Capture the manifest

After subject or personal-record erasure requests, securely export the
tombstone list and store it outside the Watch Tower database backups. Use an access-controlled,
encrypted location and retain it only as long as needed to prevent deleted
subjects from being restored:

```powershell
'{}' | cargo run --manifest-path services/watch-tower-api/Cargo.toml -- export-erasure-manifest
```

Keep the JSON output intact. The export includes previously erasing subjects,
record erasure requests, and completed erasures so a failed OpenFGA call or
pending Workflow ACK is not lost from the restore record.

## Restore a database backup

Keep the restored API inaccessible to users and AI Agents until all steps are
complete:

1. Restore a PostgreSQL backup with the current Watch Tower schema and connect the local services needed to reach OpenFGA. Keep MCP ingress unavailable.
2. Provide the saved manifest to `reapply-erasure-manifest`:

   ```powershell
   @'
   {"format":"health-watch-tower-erasure-manifest-v2","subject_hashes":["<64-character-lowercase-sha256>"],"record_hashes":["<64-character-lowercase-sha256>"],"actor_identity":"OPERATOR_ID","confirmation":"REAPPLY ERASURE MANIFEST"}
   '@ | cargo run --manifest-path services/watch-tower-api/Cargo.toml -- reapply-erasure-manifest
   ```

3. For each result with `awaiting_workflow_cancellation`, stop or compensate
   the listed AI Agent Workflows, acknowledge them through the Watch Tower MCP
   tool, and reapply the manifest until each result reports `erased:true`.
4. Export the resulting manifest again and replace the protected copy before
   enabling MCP ingress.
5. Apply the owning providers' deletion processes and expire or securely erase
   backup copies according to the approved retention schedule. Record the
   completion evidence outside the restored database.

Do not treat a hash manifest as a substitute for deleting a backup that still
contains personal data. Backup retention and restore procedures must meet the
applicable legal retention and destruction requirements. Korea's Personal
Information Protection Act requires destruction when personal data is no
longer needed and measures to prevent recovery; the Location Information Act
has separate destruction duties for personal location information. [PIPA
Article 21](https://www.law.go.kr/lsBdyPrint.do?chrClsCd=010202&efYd=20260911&joNo=0021%3A00&lsiSeq=283839) · [Location Information Act
Article 23](https://law.go.kr/lsInfoP.do?lsiSeq=277359).

This repository does not operate a backup vault or provider-side erasure API.

When original files are enabled, use a matching database and file volume snapshot. Treat `awaiting_file_deletion` as pending and finish physical cleanup before enabling ingress. See [record attachment cleanup](record-attachments.md#read-and-dispose).
An operator still has to configure, execute, and retain evidence for those
systems' deletion procedures.
