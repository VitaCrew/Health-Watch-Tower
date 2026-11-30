# Data and Permissions

- AI can read or write records within the scope the user grants.
- AI-submitted review requests link to stored records. Health Watch Tower checks current permissions before assigning a reviewer.
- Revoking consent blocks new AI access requests within the revoked scope. [AI access and consent revocation](https://github.com/VitaCrew/Health-Watch-Tower/blob/main/example/ai-access-and-consent.md)
- [Architecture assessment remediation](https://github.com/VitaCrew/Health-Watch-Tower/blob/main/docs/assessment-remediation.md) tracks completed changes and remaining technical gates.
- Follow the [privacy erasure and backup restore runbook](https://github.com/VitaCrew/Health-Watch-Tower/blob/main/docs/privacy-erasure-and-backup-restore.md) for subject or individual record erasure and for reapplying erasures after restoring a backup. Keep the subject and record hash tombstone manifest in separate encrypted storage and reapply it after recovery before opening MCP access.
- Ordinary record corrections and deletions preserve revision history through logical deletion. The separate `erase-subject` operator command physically erases data in the Health Watch Tower database and removes OpenFGA relationships. External wearable providers, AI Agent Workflow copies, and database backups each require their own erasure procedures.
- connector replay rebuilds the current-state projection from corrected source facts and causally linked decision events. Decisions carry the input record, revision, hash, and rule version. The projection marks decisions as `superseded` when a record is corrected or a late decision for an earlier revision arrives. The rule worker automatically evaluates the corrected current revision. Any external Workflow already pending cancellation requires a separate reassignment. [Architecture assessment remediation](https://github.com/VitaCrew/Health-Watch-Tower/blob/main/docs/assessment-remediation.md)

### Physical Record Erasure

An operator can run `erase-record` for a subject, domain, and record. The command checks active retention holds and stops pending rule evaluations. It queues cancellation for linked Workflows that still require cleanup. When the command returns `erased:false`, acknowledge cancellation and any required compensation, then rerun the command with the same identifiers. Watch Tower removes the record and its revisions and invokes the registered cleanup for linked data. Source-owned records follow the connector's erasure policy.

```powershell
@'
{"subject_id":"SUBJECT_ID","domain_id":"DOMAIN_ID","record_id":"RECORD_ID","actor_identity":"OPERATOR_ID","confirmation":"ERASE SUBJECT_ID/DOMAIN_ID/RECORD_ID"}
'@ | cargo run --manifest-path services/watch-tower-api/Cargo.toml -- erase-record
```

Request erasure of an entire account within Watch Tower with `erase-subject`. It checks for active retention holds, transitions the subject from `active` to `erasing`, and commits a SHA-256 tombstone of the subject ID first. While erasure is in progress, Watch Tower blocks MCP identity resolution, reviewer mapping, role grants, and account relinking. The tombstone keeps erasure retryable and prevents recreation of the same subject ID.

If the command returns `erased:false` and `awaiting_workflow_cancellation:true`, the AI Agent checks `get_followup_delivery_alerts`, stops the run, removes affected data from Workflow storage, and calls `ack_followup_cancellation`. Use `compensation_completed` after any required compensation. Rerun `erase-subject` with the same input after the acknowledgements.

The command removes OpenFGA access and follow-up assignments for the subject and its linked identities. It deletes shared records, revisions, and other registered subject data in foreign key order. Registered connector storage also uses the corresponding external account ownership rules. Erasure stops when an external account is shared with another subject. Audit rows retain a minimal action history with the subject link cleared. If OpenFGA or database operations fail, the `erasing` state and tombstone preserve the ability to retry.

After restoring a backup, use `export-erasure-manifest` and `reapply-erasure-manifest` as described in the [privacy erasure and backup restore runbook](https://github.com/VitaCrew/Health-Watch-Tower/blob/main/docs/privacy-erasure-and-backup-restore.md). Store the manifest separately.

```powershell
@'
{"subject_id":"SUBJECT_ID","actor_identity":"OPERATOR_ID","confirmation":"ERASE SUBJECT/SUBJECT_ID"}
'@ | cargo run --manifest-path services/watch-tower-api/Cargo.toml -- erase-subject
```

This command erases PostgreSQL data and OpenFGA relationships directly owned by Watch Tower. External wearable provider data, data already copied into AI Agent Workflow, and PostgreSQL backups require their own erasure and retention procedures. Operators must set the erasure scope and retention exceptions according to the purpose of processing and applicable law. Article 21 of Korea's Personal Information Protection Act covers the destruction of personal information that is no longer needed and statutory retention exceptions. Article 23 of the Act on the Protection and Use of Location Information separately covers the destruction of personal location information. [Personal Information Protection Act, Article 21](https://www.law.go.kr/lsLinkCommonInfo.do?lsJoLnkSeq=1029331499) · [Act on the Protection and Use of Location Information, Article 23](https://law.go.kr/lsLinkCommonInfo.do?chrClsCd=010202&lsJoLnkSeq=1029559963)
