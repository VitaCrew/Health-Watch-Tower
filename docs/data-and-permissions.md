# Data and Permissions

Personal record access requires a linked OIDC identity, active consent for the client and domain, and the matching OpenFGA relationship. A writer also needs read consent to read records. Revoking consent blocks subsequent requests that require that grant. [Authorization model](../services/watch-tower-api/openfga/README.md) · [Consent example](../example/ai-access-and-consent.md)

Sources receive credentials scoped to a subject, a domain, and the registered event, series, and record types they can submit. Managed collectors can write and reconcile records belonging to their own source. [Source scope and connections](generic-event-ingestion.md#connect-a-device-or-gateway)

Follow-up requests link to the source record. Super Planet checks the current consent and role assignments before delivery to a Workflow worker. [Workflow delivery](runtime.md#workflow-delivery)

Ordinary record deletion preserves revision history for its retention period. The operator erasure procedures cover records, subjects, and the reapplication of erasure manifests after a backup restore. [Erasure and backup restore](privacy-erasure-and-backup-restore.md)
