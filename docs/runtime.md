# Super Planet runtime

The gateway exposes `/mcp` and runs shared ingestion, rule evaluation, and retention. Standalone and OpenHuman Compose deployments use the same `health-watch-tower:local` image tag and maintain separate PostgreSQL databases.

The standalone Compose database uses the PostgreSQL 17 TimescaleDB image. Registered events are stored in a time-partitioned hypertable. A file-backed JetStream stream buffers MCP and device HTTP events. The PostgreSQL writer acknowledges each message after its database transaction commits. The seven-day and 10-GiB stream limits are single-node deployment defaults. [Event ingestion and source credentials](generic-event-ingestion.md)

Super Planet owns identity bindings, consent, access checks, records and series, plan and habit progress, CEL evaluation, and the follow-up queue. The AI agent or Workflow worker owns scheduling external checks and executing delivered workflows. Provider adapters retain source validation, provenance, and provider permissions. Data types and domain rules are registered through the shared tools.

The gateway installs schema version 200 in a transaction protected by an advisory lock. The follow-on change ledger records the SQL SHA-256 and verification time for tracked migrations. Startup verifies named relations, triggers, indexes and constraints. A checksum mismatch or missing required object stops initialization with the change ID and diagnostic. Use a fresh PostgreSQL database or one initialized with the current schema. Records, revisions, plans, and plan responses use shared Super Planet tables. Source collectors keep their own credentials and job state. AI agents can normalize external resources such as FHIR into registered records through MCP.

The production installer starts with an empty subject registry and empty record, event, series, follow-up role, and state machine registries. Integration tests load their fixtures explicitly.

`create_data_habit` selects a registered record type or event kind and an aggregation. Each habit is stored as one recurring action. An optional schedule generates linked timetable plans. Check-ins and period evaluations use the same action ID within the subject and domain. A scheduled action’s plan completion counts its own occurrence plans. A plan-completion goal without a schedule counts all plans of the registered type.

Record type names are scoped to their domain. Each type can register a separate `plan_schema`, require a plan link with `requires_plan`, and restrict the record payload's `response` with `allowed_responses`. A plan can set `payload.response_window` with RFC 3339 `opens_at` and `closes_at` timestamps. The same check accepts linked records and events at the opening instant and rejects them at the closing instant. Plans, their revisions, and linked actuals use the subject and domain together as their scope.

The gateway resolves active external account bindings for the authenticated identity. Registered record policies can select an account with `record_change_policy.owner_binding_type` and identify the stored owner with `record_change_policy.owner_field`. Registered plan policies can use `read_policy.owner_binding_type` to require a matching binding for reads, edits, and new record links.

Pass external account links in the operator provisioning request as an `external_bindings` object keyed by binding type. Follow-up roles can select recipient IDs from registered binding types such as `workflow.recipient`. If you reassign an identity to a different subject, include every binding it should have on the new subject.

An operator can use `erase-record` with `subject_id`, `domain_id`, `record_id`, `actor_identity`, and the confirmation `ERASE <subject>/<domain>/<record>`. The operation honors active retention holds and awaits acknowledgements for workflows that require cancellation. It keeps hashed record and source identifiers in the erasure manifest so the deletion can be reapplied after restoring an older backup and the source cannot be reimported.

External agents can register reference data types, write normalized entries using `write_data_record`, and look them up with `get_data_records`. Store any needed source fields and versions in the registered payload, and provide `source_identity` on creation to link the record to its stable upstream identity.

For an interval record such as a completed sleep session, pass `started_at` and `ended_at` together as RFC 3339 timestamps to `write_data_record`.

For a plan that accepts one confirmation, a matching retry inside the response window returns the original record ID and revision with status `replayed`. It compares the response payload and keeps the original acceptance time. To change the recorded response, use the record correction operation with its current revision.

Deleting a record clears the current payload and creates a deletion revision with an empty payload. Previous revisions remain subject to the same retention and erasure policy. External collectors own the lifecycle of their upstream data.

Super Planet retains record revisions, rule decisions, and replay metadata in its shared ledgers. Read a registered machine with `get_state_machine_state` by supplying its domain and machine ID. State visibility follows the current source permissions.

The `stage-rule`, `publish-rule`, `simulate-rule`, and `replay-rule-decision` operator commands require `domain_id`, `rule_id`, and `version`. A release applies to its registered record types in that domain. Set `result_consumer` when staging and publishing if a registered projection should receive decisions. Simulation and replay leave the follow-up queue unchanged.

Set `result_cel` when staging or publishing a rule. The expression reads the record payload as `data` and the full revision as `input`. It returns a JSON object. To request a follow-up only when a condition matches, use an expression such as `{'total': data.pages, 'follow_up': data.pages < 10 ? {'reason_code': 'review_progress', 'role': 'reviewer', 'urgency': 'routine'} : null}`. The role must be registered in the rule's domain.

## Workflow delivery

An external AI agent or worker claims queued follow-ups and executes the Workflow. If it starts a run, it links the run to the request and sends `heartbeat_followup_workflow` before the heartbeat lease expires. The default lease is five minutes. Its configured range is one minute to one hour. A heartbeat extends the lease and leaves the response deadline supplied by the Workflow intact.

Claiming a follow-up, linking its run, and renewing its heartbeat all require the follow-up to remain valid. An expired input or revoked consent stops renewal immediately. The cancellation path records the same reason for the worker.

`get_followup_delivery_alerts` reports pending deliveries, missed deadlines, interrupted runs, and cancellation requests. If a source correction requires a Workflow cancellation, the worker stops the run, handles any required compensation, and reports the outcome with `ack_followup_cancellation`.

## Local startup

For a dedicated customer deployment, see the [cloud operating guide](../deploy/cloud/README.md).

Copy `.env.example` to `.env`. Set a URL-safe database password and distinct bearer tokens of at least 32 characters.

```sh
docker compose up --build --wait
curl --fail http://127.0.0.1:17842/healthz
docker compose down
```

The Compose gateway publishes the existing loopback port, configurable with `WATCH_TOWER_HOST_PORT`. It forwards MCP and HTTP requests directly to the Super Planet API. Keep any existing HTTPS reverse proxy pointed at the same Compose port. Personal-record operations require a resolved identity link, consent, and OpenFGA authorization. Clients authenticate with OIDC. Link each identity using its issuer, OIDC client ID, and subject claim. The private control bearer can dispatch queued follow-ups.

Source agents and collectors manage provider credentials and send normalized data. The gateway exposes shared MCP record, event, and series tools and authenticated HTTP event and series intake.

```sh
cargo test --locked --manifest-path services/watch-tower-api/Cargo.toml
cargo test --locked --manifest-path services/watch-tower-core/Cargo.toml --features postgres-bootstrap,state-machine
```

## Database integration tests

Start a disposable TimescaleDB instance and a fresh NATS JetStream instance. Set
`TIMETABLE_TEST_DATABASE_URL` and `WATCH_TOWER_TEST_DATABASE_URL` to PostgreSQL
URLs for a maintenance database such as `postgres`, using a test role with
`CREATEDB` and permission to install the TimescaleDB extension. Both URLs may
point to the same maintenance database. Each test creates and drops its own
database. Set `WATCH_TOWER_NATS_URL` to the disposable broker.

```sh
cargo test --locked --manifest-path services/watch-tower-api/Cargo.toml -- --include-ignored
```

Vita connects over HTTP/MCP without a Super Planet database connection. For integration configuration, see [vita-monorepo](https://github.com/VitaCrew/vita-monorepo).

The runtime snapshot originates from [Avatar Agent at the migration baseline](https://github.com/munsunouk/avatar-agent/tree/7a7ff53554766cdbf4e8ef7202f049b76cc744b6/openhuman-runtime/services). The runtime's source distribution includes its inherited GPLv3 license file.
