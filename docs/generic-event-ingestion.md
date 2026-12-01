# Generic event ingestion

Watch Tower accepts events and series over authenticated MCP or source-token HTTP endpoints. Each event uses a domain and kind, a registered JSON Schema version, a stable source ID and event key, an occurrence timestamp, and a payload. Revisioned records use `write_data_record` and share plans, habit progress, consent, retention, and authorization across domains. External agents and collectors validate provider formats and submit normalized data.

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

An MCP client with active `records.write` consent and domain writer access can create a source using `register_data_source`. Supply `domain_id`, a new `source_id`, and one or more entries across `allowed_kinds`, `allowed_series_kinds`, and `allowed_record_types`. The authenticated user supplies the subject, and the tool returns the source token once. The source remains active while the issuing identity and exact write consent remain active. Revoking that identity's writer role through Watch Tower also disables its MCP-issued sources in the domain. Use the administrator HTTP endpoints to rotate or revoke existing sources. Broker credentials and topic permissions are configured separately.

To hand off a connection to a publisher or collector, call `begin_data_connection` with the same source scope and a `mode` of `external` or `managed`. Watch Tower checks the domain's registered types before issuing a claim code and checks them again at exchange. The authorized recipient sends the code as the bearer for `POST /ingest/v1/connections/claim` with the same `mode` in the JSON body. The code expires after ten minutes and can be exchanged for a source token once. `get_data_connection` reports the lifecycle status, and `revoke_data_connection` disables the source token.

A collector using `managed` mode can use its source token with `POST /ingest/v1/connections/records/write` and `/ingest/v1/connections/records/query`. The write endpoint accepts the `write_data_record` arguments. The reconciliation query requires a `payload_contains.provenance` filter and returns only the source's own record IDs, revisions, and provenance. A write for a permanently erased source identity returns HTTP `410 Gone`, including after the source reconnects. Provider authorization and MQTT permissions are configured separately from the claim exchange.

Then send events with that source token. The event body has no subject or source fields; Watch Tower takes both from the credential mapping.

In the default Compose deployment, send `POST /ingest/v1/events` and `POST /ingest/v1/series` to the same origin as `/mcp` (loopback port 17842 by default). The gateway routes these uploads through Bento. Bento forwards the source bearer, request body, and media type to Watch Tower and returns its status, response body, and content type. Watch Tower validates source permissions and payloads. An upstream connection failure returns `502`. Retry with the original event or request key.

```json
{
  "kind": "room.temperature",
  "schema_version": 1,
  "event_key": "sensor-boot-7:000042",
  "occurred_at": "2026-11-29T12:00:00Z",
  "payload": {"celsius": 21.75}
}
```

`POST /ingest/v1/events` validates source authorization, type, schema and timestamp, then returns `202` only after JetStream confirms the message is durably admitted. The JetStream consumer commits the event to TimescaleDB and acknowledges it afterward. Delivery is at least once; the receipt compares the original schema version, timestamp, payload and requested plan. Replaying an identical event leaves the current Timetable completion unchanged. Batch requests use the same HTTP intake. Before publishing a batch, Watch Tower checks for conflicting event keys within the request and against stored receipts, and checks whether new events target the same plan. Event storage failures that terminate delivery appear under `processing_alerts` in the operator's `get_followup_delivery_alerts` tool. The local Compose NATS service is single-node, so its persistent volume protects against process restarts but does not provide node-loss replication.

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

Watch Tower obtains the subject, domain, and source ID from the credential and marks these samples with `provenance.authority: "registered_source"`. Use timestamps within the registered retention window and reuse the request key and sample contents on retries. HTTP acknowledges the batch after the PostgreSQL transaction commits. The MCP tool `get_data_series` checks domain consent and authorization. It hides source-authenticated samples when the source is revoked or its allowlist excludes their kind. Restoring the same source grant makes retained samples visible again. If the upstream format exposes additional provenance, include it in the registered sample value schema.

Register a series with `requires_record: true` when each batch belongs to a revisioned record. Submit the record first with `write_data_record` and its stable `source_identity`. For HTTP, provide its upstream ID as `parent_source_record_id`. The token determines the parent source. For MCP, supply `parent_source_identity` or `parent_record_id` with active domain read and write consent. Read, write, and replay use the parent record’s current visibility, including its retention period. A parent that has expired, been deleted, or entered erasure cannot supply visible samples or accept a batch. Permanent erasure removes the samples and their retry receipts in the same transaction and rejects replay against the erased parent.

For a source that publishes a complete set of samples for a record, pass `snapshot_revision` to the same series endpoint. It must match the current parent record revision. One snapshot per revision replaces that parent's earlier samples for the same kind, source, and write provenance in one transaction. An empty snapshot clears them. Retry with the same request key and content. To replace a snapshot again, first revise the parent record. Snapshot batches accept up to 10,000 samples within the HTTP size limit. Append batches still accept 1 to 1,000 samples.

The [external HTTP intake client](../collectors/http-intake/README.md) sends event and series batches with a source token. The same directory contains an optional Oura heart-rate and webhook collector.

Collectors that use both source-token HTTP and OAuth MCP credentials can verify the subject on MCP requests. Read the registered source scope from `GET /ingest/v1/source`, then send the UTF-8 subject ID encoded as base64url without padding in `X-Watch-Tower-Expected-Subject`. The gateway checks it against the subject resolved from the MCP bearer.

## Connect a background runtime

`begin_data_connection` uses the same authorized domain and registered type allowlists as `register_data_source`. It returns a claim code instead of a source token. The runtime posts to `/ingest/v1/connections/claim` with the code as its bearer and the selected `mode` in the JSON body. The code expires after ten minutes and a successful claim consumes it. Claim rechecks the issuing identity and its exact write consent. Keep the code and returned source token private.

External runtimes send events or samples through the existing HTTP endpoints and use their authorized MCP bearer for records. Bento uses the managed connection routes for record reconciliation and writes. Those routes are scoped to permitted record types and to records created by that source. Use `get_data_connection` to inspect the connection and `revoke_data_connection` to stop subsequent source requests. On reconnect after a revoke, use the same identity and source ID to preserve record lineage.

## Configure Bento inputs

Configure a Bento stream with an input that supports the source protocol. The input can receive directly from the source or through a broker. An upstream adapter can also convert the payload and use the gateway's HTTP upload path.

Map messages to registered events or samples, preserve their stable keys for retries, and forward them to `/ingest/v1/events` or `/ingest/v1/series` with credentials for the identified source. Watch Tower applies the source's permitted kinds and schema checks. The bundled MQTT profiles below show one way to configure this flow.

### MQTT devices through Mosquitto and Bento

The optional `mqtt-scoped` profile uses a Mosquitto instance and a
Bento bridge that preserve the published topic and the original JSON
body. Set `WATCH_TOWER_MQTT_BRIDGE_TOKEN` to a dedicated random secret of
at least 32 characters, and set the scoped broker admin and bridge passwords
with `WATCH_TOWER_SCOPED_MQTT_ADMIN_PASSWORD` and
`WATCH_TOWER_SCOPED_MQTT_BRIDGE_PASSWORD`. The scoped broker binds to
loopback port 1884 by default.

Set `"mqtt": true` when registering a source with `POST /ingest/v1/sources`
or the `register_data_source` MCP tool. For delegated connections, set the
same option in `begin_data_connection` and exchange the code at
`POST /ingest/v1/connections/claim`. Request at least one allowed event or
series kind. The successful registration or claim returns the source token
and an `mqtt` object with the allowed topics and the broker endpoint,
username, and password. If broker provisioning fails during a claim, retry
with the same code before it expires. Use the same JSON body as the HTTP event or series endpoint
on the corresponding topic, with QoS 1. When a source is revoked or its token
is replaced, the old topic immediately stops admitting data. A background job
retries removing the corresponding publisher from Mosquitto.

Bento routes event and series topics to `/ingest/v1/events` and
`/ingest/v1/series` respectively. It signs a credential for the specific
topic binding and channel, while the API checks the active source and its
allowed kinds on every write. The original JSON body is forwarded unchanged.
Upgrade the API and Bento together, and retain the Bento volume and broker
state so pending deliveries and existing publisher bindings survive the upgrade.
The smoke test covers delivery across API downtime and a Bento restart,
replay deduplication, and source revocation.

Run the HTTP uploads, MQTT, Hevy, and Liftosaur integration test from the repository root with local Docker and a
native Watch Tower build. The harness creates disposable containers and uses
fixture identities and generated credentials.

```sh
cargo build --locked --manifest-path services/watch-tower-api/Cargo.toml
python services/watch-tower-api/tests/scoped_mqtt_smoke.py
```

Use `WATCH_TOWER_SCOPED_MQTT_ENDPOINT` to set the broker address returned to
publishers. The default is the loopback endpoint. For publishers off the host,
configure a TLS listener and advertise its address. Keep the controller
credentials on the API and broker hosts.

The optional `mqtt` Compose profile adds a password-protected Mosquitto broker and a Bento MQTT stream. Register a Watch Tower source for the gateway and set its token as `WATCH_TOWER_MQTT_SOURCE_TOKEN` in the Compose environment. Set `WATCH_TOWER_MQTT_USERNAME` and `WATCH_TOWER_MQTT_PASSWORD` there as well. Keep broker port 1883 on loopback unless a TLS and network boundary is configured for remote devices.

Start the deployment with `docker compose --profile mqtt up -d`. Devices publish QoS 1 JSON to `watchtower/<kind>`. The message body uses the same format as the HTTP event endpoint, with event metadata at the top level and schema-validated data under `payload`. Include `plan_id` only when the event completes a matching scheduled occurrence.

```json
{
  "kind": "room.temperature",
  "schema_version": 1,
  "event_key": "device-17:42",
  "occurred_at": "2026-11-29T12:00:00Z",
  "payload": {"celsius": 21.75}
}
```

Bento posts each event to the source-authenticated HTTP intake with the nested JSON intact. MQTT uses a persistent broker session and Bento keeps pending deliveries in SQLite. The source credential maps the gateway to a single Watch Tower subject and its registered type allowlist.

## Sync Hevy with Bento

1. Register a record type with an object payload and an item schema. The workout payload has `resource_type`, `title`, and `provenance`. Set items include `exercise`, `exercise_index`, `set_index`, and `set_type`, with measurements such as `reps` and `weight_kg` when Hevy provides them.
2. Use `begin_data_connection` in `managed` mode with that record type. Claim the connection, then set the returned token, domain, source ID, and record type in the `WATCH_TOWER_HEVY_*` variables in [the environment template](../.env.example).
3. Set `WATCH_TOWER_HEVY_SYNC=1`, the authorized Hevy personal API key, and the matching Hevy account ID. The default polling interval is five minutes. Run `docker compose up -d --build`, or include `--profile mqtt-scoped` in the same command to enable MQTT too.
4. To receive webhooks, configure the Hevy app and authorize the same account. Set `WATCH_TOWER_HEVY_WEBHOOK_SECRET` to the app signing secret and proxy only HTTPS POSTs for `/webhooks/hevy` to Bento's loopback port 4195. [Hevy authentication and webhooks](https://developers.hevy.com/authentication)

Hevy sends a webhook when it creates a workout. Bento verifies the signature and account, enqueues the workout ID on its persistent volume, and fetches the details through the Hevy API. Scheduled runs read the last seven days of changes and apply new, edited, and deleted workouts using stable source identities. Keep the Bento volume across redeployments so pending deliveries and upstream deletions survive restarts. The current pipeline uses one configured Hevy account. Additional providers can use separate Bento stream configurations with the same Watch Tower HTTP endpoints. The integration test uses a fixture implementing the Hevy API contract.

## Sync Liftosaur with Bento

Register a record type with an item schema, claim a managed source for that type, and set the `WATCH_TOWER_LIFTOSAUR_*` values in [the environment template](../.env.example). Use a distinct source ID for each Liftosaur account. Enable the same `sync` profile. Bento polls the last seven days of history, follows the history cursor, and reconciles changes by history ID. The record contains reported targets and the number of unparsed set groups. Confirmed and warm-up sets are record items. An absent history entry leaves the stored record unchanged. [Liftosaur REST API](https://www.liftosaur.com/doc/api)

## Connect an AI agent

The server derives the subject from the authenticated MCP identity. Request `records.read` or `records.write` and obtain the corresponding domain consent and OpenFGA relationship. Use `list_data_types` to discover contracts. Use `write_data_event` for an immutable event, `write_data_record` for a revisioned entry, and `write_data_series` for a batch of timestamped samples. `register_event_type` returns an `event_plan_record_type` for plans that events can complete.

Use `register_record_type` to set the schema for a revisioned record kind. Supply a domain, kind, unit, retention window, and a JSON Schema with root type `object`. Use the returned `record_type` for record writes and plans. Registering the same record kind replaces its current schema. New writes and corrections validate against that schema.

Every event type supports an event-count goal. When it has a quantity field, it also supports an event-sum goal. Revisioned record habits use `count` or `sum` with a registered `record_type`. Add an optional `schedule` with `local_time` and ISO `weekdays` to generate occurrence plans. `get_data_timetable` includes records, events, habits, and plans. Pass a matching `plan_id` when writing an actual.

Use `get_data_records` for current records of one registered type in a domain. Pass a `record_id` or a `payload_contains` object to match stored fields, including nested provenance fields. This also works for reference data registered by a source agent. The result omits expired or erased records and indicates whether it was truncated.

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

Register a sample series with `register_data_series` and a schema for each sample value. `get_data_series` accepts an optional `source_id` and a time range, and returns sample values with their source IDs.

Use a stable `source_id` and `event_key` when retrying. Event queries are scoped to the authenticated subject and limited to 31 days. Retention controls visibility and bounded cleanup for expired records, events, series samples, and eligible plans.

### Submit agent-normalized source records

An AI agent can read authorized external data such as FHIR and map it to a registered record type before writing to Watch Tower. Verify that the upstream subject matches the authenticated Watch Tower subject. Validate the original format at the source and send the fields required by the registered record schema.

For a FHIR R4 `Observation`, give each authorized upstream feed a stable Watch Tower source ID. Within that feed, use `Observation/{id}` as `source_identity.source_record_id` and keep `meta.versionId`, when present, in the registered provenance fields. Reconcile with `get_data_records` and use the returned Watch Tower revision as `expected_revision` on updates. This preserves the upstream version separately from the Watch Tower revision. Send the normalized fields for the registered schema and retain the original resource at the source. [FHIR R4 resource identity and versioning](https://hl7.org/fhir/R4/resource.html) · [FHIR R4 Observation](https://hl7.org/fhir/R4/observation.html)

The [external CSV collector](../collectors/workout-csv/README.md) turns Strong and Hevy exports into records with source identities, revisions in the provenance payload, and one item per set. The [external reference catalog collector](../collectors/reference-catalog/README.md) uses the same tools for provider entries and preserves their source IDs, units, and licenses.

The [Apple Health export collector](../collectors/apple-health-export/README.md) converts ZIP and XML snapshots into records and series. An authorized live collector can send samples through the shared HTTP intake as it receives them.

The [FIT collector](../collectors/fit/README.md) validates and normalizes activity files into a parent record, strength-set items, and linked series batches.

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

Keep the returned record ID and current revision in the source mapping. For a later source version, use `update_record` with the same record ID, `expected_revision`, and the source observation time in `occurred_at`. Update the provenance in the payload. Retry a creation with the same request key, source identity, and body. Keep the source identity stable across revisions and restarts. Watch Tower stores a scoped hash of that identity and uses it to block reimport after permanent erasure.

## Storage and growth

The generic event table is a TimescaleDB hypertable chunked by occurrence time. This lets PostgreSQL skip chunks outside the requested time range. TimescaleDB and JetStream solve different parts of the path: JetStream buffers and replays accepted messages; TimescaleDB stores and queries committed events over time.

The Compose stream retains at most seven days and 10 GiB and rejects new publications at its byte limit rather than discarding older unconsumed events. The writer retries transient errors up to the configured delivery cap. The advisory stream retains retry-exhaustion notices for up to seven days so they can be saved in the operator alert list as `event_retry_exhausted`. The same `processing_alerts` list shows definitive storage failures. Use `processing_next_cursor` as `processing_cursor` to continue the processing list, and `workflow_next_cursor` as `workflow_cursor` to continue the workflow list. Processing alerts are ordered by their alert time, including the time an evaluation or result delivery actually failed. Per-type database retention is enforced in bounded delete batches. Measure the actual write rate, event size, late-arrival rate, and retention workload before raising either limit or adding replicas.
