# Generic event ingestion

Super Planet accepts events and series over authenticated MCP or source-token HTTP endpoints. Each event uses a domain and kind, a registered JSON Schema version, a stable source ID and event key, an occurrence timestamp, and a payload. Revisioned records use `write_data_record` and share plans, habit progress, consent, retention, and authorization across domains. External agents and collectors validate provider formats and submit normalized data.

## Register a type

An authorized MCP writer can call `register_event_type`. Operators can use the HTTP endpoint with a control bearer. Each revision of an event schema creates a new version. Use a self-contained schema without `$ref` and declare any `quantity_field` as an integer property.

```json
{
  "domain_id": "personal",
  "kind": "reading.session",
  "unit": "minutes",
  "quantity_field": "minutes",
  "retention_seconds": 31536000,
  "schema": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "properties": {
      "book": {"type": "string", "maxLength": 300},
      "minutes": {"type": "integer", "minimum": 0, "maximum": 1440}
    },
    "required": ["book", "minutes"],
    "additionalProperties": false
  }
}
```

```sh
curl --fail-with-body -X POST http://127.0.0.1:17842/ingest/v1/types \
  -H "Authorization: Bearer $WATCH_TOWER_SERVICE_CONTROL_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @reading-session-type.json
```

## Connect a device or gateway

Create a source bound to one subject, domain, source ID, and allowlist of kinds. The API returns a random source token once and stores only its SHA-256 digest. Device credentials cannot choose another subject or write an unapproved kind.

```json
{
  "subject_id": "subject-123",
  "domain_id": "personal",
  "source_id": "room-sensor-1",
  "allowed_kinds": ["room.temperature"]
}
```

For a source that only imports records, use `allowed_record_types` with the IDs of its registered record types. The event and series lists can be omitted. Send the source token in `X-Watch-Tower-Source-Token` along with the user's existing MCP bearer when calling `get_data_records` or `write_data_record`. The user bearer supplies consent and account permissions. The source grant limits these calls to the same account, domain, allowed record types, and records created with that source. On creation, set `source_identity.source_id` to the registered source ID and provide the stable upstream `source_record_id`. Revoking the source stops its scoped requests. An authorized user can still read or erase the records through their own MCP session. Source registration, lookup, revocation, and series ingestion are available even when NATS is disabled.

An MCP client with active `records.write` consent and domain writer access can create a source using `register_data_source`. Supply `domain_id`, a new `source_id`, and one or more entries across `allowed_kinds`, `allowed_series_kinds`, and `allowed_record_types`. The authenticated user supplies the subject, and the tool returns the source token once. The source remains active while the issuing identity and exact write consent remain active. Revoking that identity's writer role through Super Planet also disables its MCP-issued sources in the domain. Use the administrator HTTP endpoints to rotate or revoke existing sources. Broker credentials and topic permissions are configured separately.

To hand off a connection to a publisher or collector, call `begin_data_connection` with the same source scope and a `mode` of `external` or `managed`. Super Planet checks the domain's registered types before issuing a claim code and checks them again at exchange. The authorized recipient sends the code as the bearer for `POST /ingest/v1/connections/claim` with the same `mode` in the JSON body. The code expires after ten minutes and can be exchanged for a source token once. `get_data_connection` reports the lifecycle status, and `revoke_data_connection` disables the source token.

A collector using `managed` mode can use its source token with `POST /ingest/v1/connections/records/write` and `/ingest/v1/connections/records/query`. The write endpoint accepts the `write_data_record` arguments. The reconciliation query requires a `payload_contains.provenance` filter and returns only the source's own record IDs, revisions, and provenance. A write for a permanently erased source identity returns HTTP `410 Gone`, including after the source reconnects. External adapters manage their upstream credentials.

Then send events with that source token. The event body has no subject or source fields; Super Planet takes both from the credential mapping.

In the default Compose deployment, send `POST /ingest/v1/events` and `POST /ingest/v1/series` to the same origin as `/mcp` (loopback port 17842 by default). The gateway forwards these uploads directly to the API, preserving the source bearer, body, media type, and API response. Super Planet validates source permissions and payloads. An upstream connection failure returns `502`. Retry with the original event or request key.

```json
{
  "kind": "room.temperature",
  "schema_version": 1,
  "event_key": "sensor-boot-7:000042",
  "occurred_at": "2026-11-29T12:00:00Z",
  "payload": {"celsius": 21.75}
}
```

`POST /ingest/v1/events` validates source authorization, type, schema and timestamp, then returns `202` only after JetStream confirms the message is durably admitted. The JetStream consumer commits the event to TimescaleDB and acknowledges it afterward. Delivery is at least once; the receipt compares the original schema version, timestamp, payload and requested plan. Replaying an identical event leaves the current Timetable completion unchanged. HTTP and MCP reserve the scoped event key before publication. If publication is interrupted, retry the same request with the same key and contents. A different payload with that key is rejected while the first event is still pending. Batch requests use the same HTTP intake. Before publishing a batch, Super Planet checks for conflicting event keys within the request and against stored receipts, and checks whether new events target the same plan. Event storage failures that terminate delivery appear under `processing_alerts` in the operator's `get_followup_delivery_alerts` tool. The local Compose NATS service is single-node, so its persistent volume protects against process restarts but does not provide node-loss replication.

After a definitive storage failure or exhausted JetStream deliveries, the reservation records the failure alongside the operating alert. Once the cause has been resolved, resubmit the same key and contents while the event is still eligible for intake. A successful retry clears the reservation's failure marker and keeps the original alert for inspection.

The same endpoint accepts `{"events":[…]}` with one to 500 events for a single
authenticated source. It validates the entire batch before publishing any
events and responds with the accepted count. Retry with the original event
keys, timestamps, schema versions, payloads, and plan links.

Register the temperature type before allowing a sensor source to send it:

```json
{
  "domain_id": "personal",
  "kind": "room.temperature",
  "unit": "celsius",
  "retention_seconds": 7776000,
  "schema": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "properties": {"celsius": {"type": "number", "minimum": -80, "maximum": 100}},
    "required": ["celsius"],
    "additionalProperties": false
  }
}
```

Source credentials can be reissued by registering the same subject, domain, and source ID again. Revoke an active source with `POST /ingest/v1/sources/<source_id>/revoke` and a control bearer, passing its `subject_id` and `domain_id` in the JSON body. Already accepted events continue through the queue.

## Send samples over HTTP

Register a sample kind with the MCP tool `register_data_series`. Add the kind to `allowed_series_kinds` when creating the source at `POST /ingest/v1/sources`. A source can allow event kinds, series kinds, or both. Each allowlist grants access only to its own data type.

Send the source bearer and this body to `POST /ingest/v1/series`.

```json
{
  "kind": "room.temperature",
  "request_key": "sensor-batch-42",
  "samples": [
    {"sample_key": "measurement-42", "occurred_at": "2026-11-29T12:00:00Z", "value": 21.75}
  ]
}
```

Super Planet obtains the subject, domain, and source ID from the credential and marks these samples with `provenance.authority: "registered_source"`. Use timestamps within the registered retention window and reuse the request key and sample contents on retries. HTTP acknowledges the batch after the PostgreSQL transaction commits. The MCP tool `get_data_series` checks domain consent and authorization. It hides source-authenticated samples when the source is revoked or its allowlist excludes their kind. Restoring the same source grant makes retained samples visible again. If the upstream format exposes additional provenance, include it in the registered sample value schema.

Register a series with `requires_record: true` when each batch belongs to a revisioned record. Submit the record first with `write_data_record` and its stable `source_identity`. For HTTP, provide its upstream ID as `parent_source_record_id`. The token determines the parent source. For MCP, supply `parent_source_identity` or `parent_record_id` with active domain read and write consent. Read, write, and replay use the parent record’s current visibility, including its retention period. A parent that has expired, been deleted, or entered erasure cannot supply visible samples or accept a batch. Permanent erasure removes the samples and their retry receipts in the same transaction and rejects replay against the erased parent.

For a source that publishes a complete set of samples for a record, pass `snapshot_revision` to the same series endpoint. It must match the current parent record revision. One snapshot per revision replaces that parent's earlier samples for the same kind, source, and write provenance in one transaction. An empty snapshot clears them. Retry with the same request key and content. To replace a snapshot again, first revise the parent record. Snapshot batches accept up to 10,000 samples within the HTTP size limit. Append batches still accept 1 to 1,000 samples.

Collectors that use both source-token HTTP and OAuth MCP credentials can verify the subject on MCP requests. Read the registered source scope from `GET /ingest/v1/source`, then send the UTF-8 subject ID encoded as base64url without padding in `X-Watch-Tower-Expected-Subject`. The gateway checks it against the subject resolved from the MCP bearer.

## Connect a background runtime

`begin_data_connection` uses the same authorized domain and registered type allowlists as `register_data_source`. It returns a claim code instead of a source token. The runtime posts to `/ingest/v1/connections/claim` with the code as its bearer and the selected `mode` in the JSON body. The code expires after ten minutes and a successful claim consumes it. Claim rechecks the issuing identity and its exact write consent. Keep the code and returned source token private.

External runtimes send events or samples through the existing HTTP endpoints and use their authorized MCP bearer for records. External clients can use the managed connection routes for record reconciliation and writes. Those routes are scoped to permitted record types and to records created by that source. Use `get_data_connection` to inspect the connection and `revoke_data_connection` to stop subsequent source requests. On reconnect after a revoke, use the same identity and source ID to preserve record lineage.

## Connect an external adapter

Run protocol adapters and broker consumers in the external source environment. Map messages to registered events or samples, keep stable keys for retries, and submit them with the identified source's credentials to `/ingest/v1/events` or `/ingest/v1/series`.

Run the gateway integration test from the repository root with local Docker and a native Super Planet build. The test uses disposable PostgreSQL, NATS, and NGINX containers.

```sh
cargo build --locked --manifest-path services/watch-tower-api/Cargo.toml
python services/watch-tower-api/tests/http_gateway_smoke.py
```

## Connect an AI agent

The server derives the subject from the authenticated MCP identity. Request `records.read` or `records.write` and obtain the corresponding domain consent and OpenFGA relationship. Use `list_data_types` to discover contracts. Use `write_data_event` for an immutable event, `write_data_record` for a revisioned entry, and `write_data_series` for a batch of timestamped samples. `register_event_type` returns an `event_plan_record_type` for plans that events can complete.

Use `register_record_type` to set the schema for a revisioned record kind. Supply a domain, kind, unit, retention window, and a JSON Schema with root type `object`. Use the returned `record_type` for record writes and plans. Registering the same record kind replaces its current schema. New writes and corrections validate against that schema.

Every event type supports an event-count goal. When it has a quantity field, it also supports an event-sum goal. Revisioned record habits use `count` or `sum` with a registered `record_type`. Add an optional `schedule` with `local_time` and ISO `weekdays` to generate occurrence plans. `get_data_timetable` includes records, events, habits, and plans. Pass a matching `plan_id` when writing an actual.

Use `get_data_records` for current records of one registered type in a domain. Pass a `record_id` or a `payload_contains` object to match stored fields, including nested provenance fields. This also works for reference data registered by a source agent. The result omits expired or erased records and indicates whether it was truncated.

Call `describe_data_type` with `domain_id`, `storage` (`record`, `event`, or `series`), and `type_id` to inspect one type's schema, retention, unit, and write contract. For events, omit `schema_version` for the highest active version or specify the version explicitly.

Record and series registrations expose a `contract_version`. New record revisions and series receipts capture the version used for their write. Use `check_data_contract_change` with the replacement schema to check compatibility and see visible CEL dependencies. Then pass the same schema, returned `candidate_digest`, and `expected_contract_version` to `activate_data_contract`. The compatibility check accepts an unchanged schema or a conservative addition of optional properties to a closed object. Other changes require a separate type or a migration. Once activated through this path, the contract requires checked activation for changes. Existing registrations retain their existing behavior until enrolled.

### Confirm a multi-page event sync

Send source-authenticated requests to `POST /ingest/v1/source/sync-runs`. The same source scope and event-type allowlist apply to each request.

| `operation` | Fields in addition to `run_id` | Result |
| --- | --- | --- |
| `start` | `kind`, `start`, `end` | Opens an idempotent run for a completed historical time window. Use a stable, unique run ID. |
| `page` | `page`, `event_keys` | Confirms one numbered page after every key is durably stored. Retry the same page after a lost response. A changed page or pending storage returns HTTP 409. |
| `status` | none | Returns the run state and the count of confirmed pages. |
| `finalize` | `page_count`, `upstream_exhausted: true` | Commits the coverage window once all declared pages are present, the key set is unique, and all source receipts in the interval have matching retained events. |

Pages use consecutive numbers starting at 1, with up to 500 keys each. A run accepts up to 1000 pages and expires after 24 hours. Use a page count of zero when an exhausted upstream returned no events. Resume by reusing the run ID and stable page boundaries. The provider cursor and upstream completion evidence belong to the collector.

Run the [collector conformance harness](../services/watch-tower-api/conformance/collector.py) against an isolated instance. Supply a fixture source token in `WATCH_TOWER_CONFORMANCE_SOURCE_TOKEN`, the registered kind and schema version, and an adapter command after `--adapter`. The adapter reads a synthetic JSON array of provider items inside an `items` property from stdin, then emits an array of pages of normalized event objects to stdout. The JSON receipt records the collector version, tested capabilities, optional MCP protocol checks, and the status of real provider or device validation separately.

### Read stable pages and export a fixed result

`get_data_events` and `get_data_series` accept `pagination: "cursor"` to start keyset pagination. Repeat the query with the returned `next_cursor` and the same filters to continue. For a consistent export, use `pagination: "snapshot"` on each page. A snapshot freezes the row keys and fingerprints at the first request and supports up to 2000 rows. Replicas share the snapshot for up to five minutes. An erased, expired, or changed row invalidates a page that would have included it. Each request checks the current read grant. Offset callers can continue passing `offset`.

### Publish a domain configuration version

Run `check-domain-release` with JSON containing a `manifest` and the current `expected_active_version` (null for the first release). The manifest includes `domain_id`, `version`, `actor`, optional record and series `contracts` with `expected_contract_version`, and staged `rules` named by `rule_id` and `version`. It can require registered `roles`, `state_machines`, and `goal_templates`. Pass the returned `candidate_digest` with the same request to `activate-domain-release`. The checked contracts, rules, and type policies activate in a single transaction. Dependencies remain subject to their existing registration and permission rules.

Add a `field_edit` entry with `record_type` and a `fields` object mapping payload keys to `"source"` or `"user"`. An authorized `update_record` can pass `payload_patch` and `expected_revision` to merge changes to disjoint fields. A changed field with a different target value needs a current revision and new review where approval is required. Patches take the current occurrence time and retain item payloads. Full updates also enforce ownership.

Add a `measures` entry with `kind` and a `policy` describing `kind` (`delta`, `counter`, `gauge`, or `interval`) and the registered `unit`. Counters and gauges require `max_gap_seconds`. A counter can opt into `reset_to_zero`. Gauge values are weighted by time between adjacent observations. Interval samples supply `duration_seconds`. Use `query_data_sql` for SQL aggregates over stored samples.

Run `compare-rule-release` with `subject_id`, `domain_id`, `rule_id`, candidate `version`, `start`, and `end` to compare the current and candidate rules on retained inputs. It reports UTC-day counts and follow-up candidates without dispatching follow-ups. Repeated comparisons reuse unchanged day results while recalculating days with different input revisions. Live record rules continue to process corrected input revisions.

### Limit sharing and track downstream copies

`set-data-sharing` assigns a scoped policy to one existing subject, domain and client. The `records` map associates each allowed record type with `max_age_days`, an allowlist of top-level payload `fields`, and optional `metadata` and `aggregates` flags. The client uses `read_shared_records`, `summarize_shared_records`, and `export_shared_records` under its existing consent. Projected results include only shared fields and explicitly enabled metadata. A shared export accepts a required time range and up to 1000 matching records. An empty map withdraws access for that client in the domain.

Use the operator command `track-external-copy` with `operation: "register"` and `subject_id`, `domain_id`, `record_id`, `recipient` (the client ID), and an opaque `copy_id` before handing a copy to that recipient. For a restricted shared view, also send the `sharing_policy_version` returned with the records. If that policy changes before registration, read the records again. A policy change withdraws copies registered under the previous policy. The delivery worker retrieves pending withdrawals with `list` and the recipient. It reports `delivered` after sending a withdrawal and `confirmed` after the recipient acknowledges processing. A withdrawn copy remains pending until its recipient confirms. Track copy IDs independently of record IDs.

Restricted copy registration uses the same `max_age_days` cutoff as shared reads. Once a registered copy falls outside that window, `list` includes it among pending withdrawals even while the underlying record remains within its retention period.

HTTP event batches use the backfill capacity and single-event requests use interactive capacity. A busy source or lane returns HTTP 429. MCP record writes can select `workload: "backfill"` and receive a structured `workload_busy` result with `retry_after_seconds` when capacity is unavailable.

### Record history and source lineage

`check_data_contract_change` includes `field_impact` for common record types. It lists up to 100 scoped CEL consumers and their field paths. Computed access and references to the entire payload are marked type-wide. The response retains the existing compatibility decision and candidate digest.

`get_data_record_history` accepts `domain_id`, `record_type`, an occurrence window (`start` inclusive, `end` exclusive), and `known_at`. It selects each retained record's latest revision recorded by that cutoff. Current ownership, consent, source visibility and disposal rules apply. Optionally supply `sum_field` for a top-level numeric sum. The cutoff uses the record journal's `changed_at` clock. Each query supports 31 days and 500 records.

Operators can use `link-source-alias` with `subject_id`, `domain_id`, `record_id`, `source_id`, `old_source_record_id`, `new_source_record_id`, `expected_revision`, `actor`, and review `evidence`. A matching create with an approved alias returns the linked record ID and revision. To change its contents, submit a regular update against that revision. Erasure and linked series resolve both identities.

`register-source-map` accepts `domain_id`, `record_type`, `source_id`, `version`, `target_field`, and a map of original codes to objects with `relation` and optional `target`. Equivalent mappings validate the target field when a create includes `source_mapping: {source_id, version, code}`. Broader, narrower and unmapped relationships require a mapping review. The accepted mapping version is recorded with the revision.

### Control event quality and resume offline writes

`register-event-quality` binds a versioned CEL `expression` to a domain, event kind and schema version. Boolean true passes. A failed `warning` policy records a diagnostic and allows canonical storage. A failed `hold` policy keeps the event pending outside goals and state until an operator uses `review-event-quality` with the subject, domain, kind, source, event key, actor, and `decision` of `status`, `allow`, or `reject`. A held payload expires within the registered retention window. Repeat an approved review to recover an interrupted release.

Managed record writers may add a stable `source_change_id` to create, update, or delete. Retrying the same request body returns the saved operation receipt for that source change, including after a lost response. A changed request with the same ID conflicts. The [SQLite outbox reference](../services/watch-tower-api/conformance/offline_outbox.py) stages an ordered normalized page with its two upstream cursors, saves record ID and revision on each acknowledgement, and moves the checkpoint after the final change. Stage JSON supplies `previous_cursor`, `next_cursor`, and `changes`. Each change supplies `change_id`, `upstream_id`, `operation`, and a `record` with the normal write fields. The caller keeps provider credentials and refreshes its managed source token as needed.

### Move a portable subset and delegate a follow-up

`export-data-package` accepts a subject, domain, consenting `client_id`, and bounded occurrence window. The package contains a checksummed resource descriptor with common records, retained series and registered schema information. V1 supports up to 500 records, 2000 samples, and 4 MiB. A window containing custom ownership, linked plans, record items, or connector-managed records requires a different export scope. The target uses pre-registered matching schemas.

`import-data-package` accepts a target `subject_id`, `domain_id`, consenting `client_id`, `actor`, `dry_run`, and `package`. A dry run checks writes in a rolled-back transaction. Apply remaps record and parent IDs inside one transaction. Repeat the same package to reuse its import keys.

A caller with active domain read and write consent can use `issue_followup_delegation` to approve a specific leased follow-up for an identified OIDC executor and client. `check_followup_delegation` verifies the exact action, task, domain, executor, lease and consent at use time. The verifier returns the approver and executor for accountability. The grant stores the last successful check and is eligible for cleanup 30 days after expiry. Existing external workers continue to execute the workflow.

### Confirm the interval a collector read

A collector that has read an entire event interval can POST to `/ingest/v1/source/coverage` with its source token and `kind`, `start`, `end`, and `event_keys`. Supply every expected event key for that interval. Start is inclusive and end is exclusive. Use an empty array only when the upstream read actually completed with no events. Super Planet returns HTTP 409 if the window starts outside retention or an expected event or source receipt has incomplete storage evidence. A committed source-authenticated receipt and its matching retained event count as complete storage evidence. The window must be in the past. The collector keeps its provider cursor and credentials.

Set `coverage_source_id` at creation for an event count or sum goal to evaluate only that source's authenticated events. The closed period must be covered without gaps by confirmed intervals. If coverage is incomplete or the source is inactive, evaluation returns `status: "insufficient_data"` with a null `met` and suppresses the goal-missed follow-up. The Timetable shows `coverage_complete` and an unknown completion value for incomplete coverage.

`get_state_machine_state` can return the latest eligible input and transition for state definitions with direct visibility.

Use `summarize_data_intervals` with `domain_id`, `record_types`, `start`, and `end` to measure the time covered by records with `started_at` and `ended_at`. Intervals that cross the query boundary are clipped to the half-open range `[start, end)`. Each instant contributes once to `total_seconds`, once per source to `source_seconds`, and once to `overlap_seconds` when two or more distinct record sources cover it. Repeated intervals from one source do not increase overlap. The tool measures current, retained source observations. An empty result does not establish source coverage.

Pass `sources` or a CEL `filter` to narrow the inputs, `target_seconds` to receive `remaining_seconds`, or `include_evidence: true` for up to 100 contributing record IDs, revisions, and sources. For example, a 35-second interval from one source and a 15-second interval from another source wholly within it yield 35 total seconds and 15 overlap seconds.

Call `get_data_source_overview` with `domain_id` to see registered and pending collector connections for the authorized subject. Use `next_after_source_id` as the next request's `after_source_id`. Each source lists its authorized types and current connection status. Type rows show the latest timestamp evidenced by retained storage. For events, `last_event_queued_at` tracks JetStream acknowledgements observed and recorded by the service, separately from `last_stored_at`. `last_event_storage_failure_at` reflects outstanding terminal event storage failures. `last_confirmed_sync_window_end` reflects the latest window whose storage evidence is still valid. `event_quality_expired_count` counts retained events whose quality review expired before storage completed. Older events and series may lack the new timestamps. `last_source_request_failure` includes the time, HTTP status, reason code, and impact. A directly rejected type has impact `direct`; other types affected by that rejection have impact `batch_aborted`. Request-level failures have impact `request`. `potential_overlap` means multiple active sources can send the same type.

### Review record corrections

When registering a common record type, set `correction_requires_approval: true` to require review for `update_record`. The flag defaults to false for existing types. Once enabled, ordinary type re-registration preserves it. The shared write path also enforces the flag for managed collectors.

A client with domain read and write access calls `propose_record_correction` using the normal correction fields and a stable `request_key`. Super Planet validates and normalizes the proposed change before it returns `pendingApproval` and a `proposal_id`. The author or a configured review client can call `get_record_correction_proposal` to see the current revision, the requested change, and the validated `preview` while the proposal is pending. Approval revalidates the change and checks that it still matches the preview.

Configure `WATCH_TOWER_RECORD_APPROVAL_CLIENT_IDS` with the OIDC client IDs of applications that collect the user's explicit review decision. Include those client IDs in `WATCH_TOWER_OIDC_CLIENT_IDS` as well. The review app signs in separately from the proposing client and calls `decide_record_correction` with `approve` or `reject`. The reviewer needs domain read and write access. Approval checks the proposer's linked identity, current write relationship, and original write consent, then applies the correction against its expected revision. The record write and applied proposal status commit together. A repeated decision returns the stored outcome, and a changed revision invalidates the outstanding proposal. Rejection leaves the record unchanged. Permanently erasing a record removes its proposals with it.

All event intake paths check the linked plan before queueing. When a plan has a response window, the occurrence timestamp must be at or after its opening and strictly before its closing. The writer checks new links against the latest plan again before committing.

Pass an optional `filter` when creating a habit. In CEL, `data` is the event or record's JSON payload. For example, with a registered `reading.session` type:

```json
{
  "domain_id": "personal",
  "kind": "reading.session",
  "aggregation": "event_count",
  "title": "Read for at least 10 minutes",
  "cadence": "daily",
  "target_value": 1,
  "timezone": "Asia/Seoul",
  "starts_on": "2026-11-29",
  "filter": "data.minutes >= 10"
}
```

Only rows whose filter evaluates to `true` contribute to the count or sum. Use `has(data.field)` for optional fields. A missing field, incompatible value, or non-boolean result excludes that row. Filters also apply to record-based count and sum habits created with the common data tool. The expression is saved per habit and applies to historical and future data at aggregation time. CEL filters are limited to 2,048 bytes and 10,000 candidate rows per habit period. An exceeded evaluation limit returns an error instead of a partial total.

Create a second habit for the same `reading.session` type with `aggregation: "event_sum"`, `quantity_field: "minutes"`, `cadence: "weekly"`, and `target_value: 120`. One event with `{"book":"Example title","minutes":25}` then completes that day's habit and contributes 25 minutes to the weekly goal. `evaluate_data_habit` evaluates a closed period when called by a client or scheduler. Set `followup_role` to a registered role in that domain when creating a habit to queue a follow-up if the goal is missed.

When a correction moves a record between periods, Super Planet recalculates already evaluated periods at both timestamps. Deletion recalculates the original period. Newly missed periods can queue a follow-up while the stored evaluation consent remains active.

Register a sample series with `register_data_series` and a schema for each sample value. `get_data_series` accepts an optional `source_id` and a time range, and returns sample values with their source IDs.

Use a stable `source_id` and `event_key` when retrying. Event queries are scoped to the authenticated subject and limited to 31 days. Retention controls visibility and bounded cleanup for expired records, events, series samples, and eligible plans.

### Submit agent-normalized source records

To preserve an original file with a record, use [record attachments](record-attachments.md).

An AI agent can read authorized external data such as FHIR and map it to a registered record type before writing to Super Planet. Verify that the upstream subject matches the authenticated Super Planet subject. Validate the original format at the source and send the fields required by the registered record schema.

For a FHIR R4 `Observation`, give each authorized upstream feed a stable Super Planet source ID. Within that feed, use `Observation/{id}` as `source_identity.source_record_id` and keep `meta.versionId`, when present, in the registered provenance fields. Reconcile with `get_data_records` and use the returned Super Planet revision as `expected_revision` on updates. This preserves the upstream version separately from the Super Planet revision. Send the normalized fields for the registered schema and retain the original resource at the source. [FHIR R4 resource identity and versioning](https://hl7.org/fhir/R4/resource.html) · [FHIR R4 Observation](https://hl7.org/fhir/R4/observation.html)

For file imports and provider catalogs, normalize the input in the external client. Use revisioned records for activities or catalog entries, record items for repeating details such as workout sets, and parent-linked series for telemetry. Preserve the upstream identity and version in the normalized data.

For example, register `normalized.observation` with an integer `value` and a `provenance` object containing `source_id` and `source_version`. Submit a normalized item with `write_data_record`:

```json
{
  "domain_id": "personal",
  "record_type": "normalized.observation",
  "operation": "create_record",
  "request_key": "source-a-observation-001",
  "source_identity": {"source_id": "source-a", "source_record_id": "observation-001"},
  "occurred_at": "2026-11-29T10:00:00Z",
  "payload": {
    "value": 7,
    "provenance": {"source_id": "observation-001", "source_version": "1"}
  }
}
```

Keep the returned record ID and current revision in the source mapping. For a later source version, use `update_record` with the same record ID, `expected_revision`, and the source observation time in `occurred_at`. Update the provenance in the payload. Retry a creation with the same request key, source identity, and body. Keep the source identity stable across revisions and restarts. Super Planet stores a scoped hash of that identity and uses it to block reimport after permanent erasure.

## Storage and growth

The generic event table is a TimescaleDB hypertable chunked by occurrence time. This lets PostgreSQL skip chunks outside the requested time range. TimescaleDB and JetStream solve different parts of the path: JetStream buffers and replays accepted messages; TimescaleDB stores and queries committed events over time.

The Compose stream retains at most seven days and 10 GiB and rejects new publications at its byte limit rather than discarding older unconsumed events. The writer retries transient errors up to the configured delivery cap. The advisory stream retains retry-exhaustion notices for up to seven days so they can be saved in the operator alert list as `event_retry_exhausted`. The same `processing_alerts` list shows definitive storage failures. Use `processing_next_cursor` as `processing_cursor` to continue the processing list, and `workflow_next_cursor` as `workflow_cursor` to continue the workflow list. Processing alerts are ordered by their alert time, including the time an evaluation or result delivery actually failed. Per-type database retention is enforced in bounded delete batches. Measure the actual write rate, event size, late-arrival rate, and retention workload before raising either limit or adding replicas.

### Combine events, series, and records with SQL

Call `query_data_sql` with `domain_id`, RFC 3339 `start` and `end`, and a single SQL `SELECT` in `sql`. The server uses the authenticated subject and applies the half-open `[start, end)` range to all three relations. The maximum window is seven days. Normal MCP domain read consent, access checks, and audit logging apply.

| Relation | Columns |
| --- | --- |
| `events` | `kind`, `source_id`, `event_key`, `occurred_at`, `payload` |
| `series` | `kind`, `source_id`, `sample_key`, `occurred_at`, `value` |
| `records` | `kind`, `source_id` (the record's source label), `id`, `occurred_at`, `payload` |

`occurred_at` is a timestamp with time zone. `payload` and series `value` are JSONB at execution. For numeric series use `CAST(value AS BIGINT)` or `CAST(value AS DOUBLE PRECISION)`. For numeric payload fields use `CAST(payload ->> 'field' AS BIGINT)`. Use `JOIN` and `GROUP BY` to combine observations, and give each output column a unique alias. For example, `SELECT source_id, COUNT(*) AS event_count FROM events GROUP BY source_id ORDER BY source_id`.

The server plans the query and regenerates PostgreSQL SQL before running it in a read-only transaction. MCP returns `structuredContent.rows`, an array of JSON objects. Queries exceeding 100 result rows or 256 KiB are rejected. Filter or aggregate the input, or apply an ordered `LIMIT` when sampling. Queries across multiple domains can be issued as separate authorized tool calls.
