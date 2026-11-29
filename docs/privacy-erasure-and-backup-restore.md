# Privacy erasure and backup restore

Health Watch Tower can erase a subject from its live PostgreSQL database and
remove its OpenFGA relationships. A pre-erasure database backup can still
contain the old records. The erasure manifest carries only SHA-256 subject and
record hashes; these are still pseudonymous personal data and must be protected.

For one-record erasure, `erase-personal-record` marks the record pending,
requests cancellation of linked AI Agent Workflows, and supersedes queued rule
evaluations in one transaction. While an ACK or compensation is pending, Watch
Tower denies all ordinary MCP health reads and writes for that subject; only
Workflow delivery-alert and cancellation-acknowledgement tools remain
available. This prevents the retained source from being read through another
MCP surface during cleanup. The command returns `erased:false`; poll
`get_followup_delivery_alerts`, stop and scrub the affected Workflow, acknowledge
it, then rerun the same record-erasure command. The command deletes the source
and its HSM/Fitness projections only after the required ACKs are complete, which
also removes the temporary access hold.

The record hash tombstone is persisted when erasure is requested, including
while Workflow cancellation is pending, so an older backup cannot silently
restore the record without the manifest reapplying the request.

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

1. Restore PostgreSQL and start the local Watch Tower services needed to apply
   migrations and contact OpenFGA. Keep MCP ingress unavailable.
2. Provide the saved manifest to `reapply-erasure-manifest`:

   ```powershell
   @'
   {"format":"health-watch-tower-erasure-manifest-v1","subject_hashes":["<64-character-lowercase-sha256>"],"record_hashes":["<64-character-lowercase-sha256>"],"actor_identity":"OPERATOR_ID","confirmation":"REAPPLY ERASURE MANIFEST"}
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
An operator still has to configure, execute, and retain evidence for those
systems' deletion procedures.
