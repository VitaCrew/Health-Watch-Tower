# CEL state machines

An authorized AI agent can define a data type and a state machine through Super Planet MCP. The same registered event type accepts MCP writes and device events delivered to the HTTP ingestion endpoint.

## Register the event form

Call `register_event_type` with a domain, kind, unit, retention period, and a self-contained JSON Schema. Event payloads are validated against the registered schema before they enter JetStream. Schema versions are immutable; a later registration creates a new version.

```json
{
  "domain_id": "personal",
  "kind": "reading.session",
  "unit": "minutes",
  "retention_seconds": 31536000,
  "quantity_field": "minutes",
  "schema": {
    "type": "object",
    "properties": {
      "session_id": { "type": "string" },
      "minutes": { "type": "integer", "minimum": 0 },
      "book": { "type": "string" }
    },
    "required": ["session_id", "minutes"],
    "additionalProperties": false
  }
}
```

Set `entity_key_field` to a required string property in every input schema to create a separate machine instance per entity. With the field omitted, Super Planet maintains one instance for the subject in that domain.

## Register transitions

Call `register_state_machine` with an initial JSON state and transitions. CEL guards read `data` for the incoming payload and `state` for the current JSON state. A matching guard moves the instance to `to_state`. Each transition accepts `input_kind: "event"` or `"record"`. For records, set `kind` to the ID returned by `list_data_types`.

```json
{
  "domain_id": "personal",
  "machine_id": "reading-session",
  "entity_key_field": "session_id",
  "initial_state": "planned",
  "transitions": [
    {
      "kind": "reading.session",
      "input_kind": "event",
      "from_state": "planned",
      "to_state": "in_progress",
      "when_cel": "data.minutes > 0"
    },
    {
      "kind": "reading.session",
      "from_state": "in_progress",
      "to_state": "completed",
      "when_cel": "data.minutes >= 30"
    }
  ]
}
```

Each machine version permits one rule for a given input type, kind, record operation, and `from_state`. The first matching transition in registration order wins. Use `get_state_machine_state` with the domain, machine ID, and entity ID if configured. To queue a follow-up on a match, add `"follow_up": {"reason_code":"review_progress","role":"writer","urgency":"routine"}` to the transition. Register the review role in the machine's domain first.

## Calculate state from record changes

Specify `record_operation` on a record rule to receive `created`, `corrected`, or `deleted` revisions. For example, a record type with a `pages` field can register these transitions with an initial state of `{"pages": 0, "record_revision": 0}`:

```json
[
  {
    "input_kind": "record",
    "kind": "reading-log-id",
    "record_operation": "created",
    "when_cel": "true",
    "to_state_cel": "{'pages': data.pages, 'record_revision': input.revision}"
  },
  {
    "input_kind": "record",
    "kind": "reading-log-id",
    "record_operation": "corrected",
    "when_cel": "true",
    "to_state_cel": "{'pages': data.pages, 'record_revision': input.revision}"
  },
  {
    "input_kind": "record",
    "kind": "reading-log-id",
    "record_operation": "deleted",
    "when_cel": "true",
    "to_state_cel": "{'pages': 0, 'record_revision': input.revision}"
  }
]
```

- Omit `from_state` to evaluate a rule against any current state. Use `from_state: null` to match a JSON null state specifically.
- Provide one destination. `to_state` sets a fixed JSON value. `to_state_cel` returns the complete next JSON value and can copy any fields it wants to retain from `state`. An expression that cannot produce a bounded JSON value leaves the state as it was.
- Guards and state calculations have access to `input.kind` (`record` or `event`), `input.id`, `input.revision`, and `input.operation` (null for events). `data` is null for a deletion. If you use an entity key field, use a stable value across corrections. A deletion is routed using the key from before deletion.
- Rules with `record_operation` receive pending revisions in revision order per record. Rules without it keep their current-live-revision behavior. Follow-ups can only come from the current live revision. Hard erasure can rewind calculated state to before the erased input, since later states may retain its values.

## Input processing

```text
MCP write_data_event ─────────────────┐
                                      ├─> JetStream ─> one DB transaction
External source -> HTTP ─────────────┘                    ├─ store event and idempotency key
                                                        ├─ evaluate active state machines
                                                        └─ update state and transition history
```

An event is committed with its state-machine result. A durable revision queue evaluates record inputs after the record commits. The journal deduplicates event keys and record revisions. Late events and new revisions are evaluated against the current state at processing time. The server validates expressions at registration and limits their size and evaluation work.

State reads, new transitions, retention sweeps, and record erasure share the state input validity policy. An expired input is excluded from the current state before the next sweep. A transition can depend on earlier state through its result calculation, its `from_state` condition, or a guard that references `state`. When dependent state is invalidated, the machine resumes from the last unaffected state or the registered initial state. A valid transition that sets state independently starts a fresh history segment. Expiration in an earlier segment does not invalidate state derived from that reset. Pending follow-up work is cancelled, and a Workflow that already started uses the existing cancellation and compensation acknowledgements.

Record-source consent revocation follows the same state dependency policy. A valid independent reset and the state derived from it stay available after earlier inputs lose access.

Rule evaluation, state application, and result delivery retry transient failures up to eight total attempts. Processing alerts report `failure_reason` for the terminal outcome, such as `rule_retry_exhausted`, and `last_error_code` for the latest recorded error. A terminal state application failure rolls back the revision's changes, records the failure, and lets the next revision proceed. Affected state reads use the latest valid transition.

Rule evaluation, replay, and result delivery require the current record to be visible and both the current and input revision timestamps to be within retention. State application uses the same retention check and still processes eligible deletion revisions.

Machine definitions are scoped by subject and domain. Registration requires active read and write consent. The follow-up queue rechecks the consent, rule version, and source revision before delivery. Super Planet creates the request and the connected Workflow worker executes it. Use `evaluate_data_habit` from a client or scheduler for closed-period evaluations.

External collectors submit normalized events or records. Register a machine for the corresponding kinds and use `get_state_machine_state` to read its current state. The server applies the registered transitions, and collectors manage upstream permissions and credentials.
