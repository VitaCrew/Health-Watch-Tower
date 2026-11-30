# How It Works

```mermaid
flowchart TD
    subgraph Agent["AI Agent"]
        AI["AI Agent client"]
        Workflow["Existing Cron and Workflow<br/>Finalize responses, nonresponses, and deadlines"]
    end
    AI -->|"/mcp"| MCP["Health Watch Tower MCP"]
    Workflow -->|"Final outcome via the existing MCP call"| MCP
    MCP -->|"Check permissions"| Access["Permissions, consent, and audit"]
    Access -->|"Read and manage plans and records"| Timetable["Timetable<br/>Validate and link plans and records"]
    Access -->|"Register review requests"| Followup["Follow-up tasks and reviewer assignment"]
    Devices["Devices and cloud providers"] --> Collect["Wearable ingestion and normalization"]

    subgraph DB["DB"]
        PlanData[("Plan")]
        Original[("Shared domain records<br/>watch_tower.record")]
        Canonical[("Canonical record lookup across providers<br/>Matching workout or sleep type, start time, and end time")]
        Revision[("Record revision history")]
        StateEvent[("Event journal and delivery queue")]
        RuleData[("Rule versions and evaluation history")]
        Wearable[("Wearable sessions and provider summaries<br/>wearable_record · details")]
        Series[("Shared sample series<br/>watch_tower.series_sample")]
        Summary[("Aggregates by time bucket<br/>wearable_series_summary · revision")]
    end

    Timetable -->|"Read, create, and update plans"| PlanData
    PlanData ---|"Plan ID and version"| Original
    Timetable -->|"Read, save, correct, and delete records"| Original
    Original -->|"Select a canonical row for duplicates and preserve provenance"| Canonical
    Timetable -->|"Retain versions and deletion status"| Revision
    Timetable -->|"Log change events in the same transaction"| StateEvent
    StateEvent -->|"Apply state events and retry delivery"| connector["connector · Update personal health state"]
    Workflow <-->|"Run reviews and exchange request keys"| MCP

    Collect --> Wearable
    Wearable -->|"Project sleep and workout sessions into shared records"| Original
    Wearable -->|"Sleep and workout session details"| Timetable

    Collect -->|"Normalize and store high-frequency samples separately"| Series
    Series -->|"Coalesce changes in the dirty bucket queue"| Summary
    Summary -->|"Recompute each bucket and increment its revision"| StateEvent
    Summary -->|"Read summaries for a time range"| Timetable
    Summary -->|"Idempotent outbox for summary changes"| StateEvent
    Access -->|"Verify consent and read details for a time range"| Series

    Original -.->|"Versioned records"| Decision["Rule management and evaluation"]
    Decision -.->|"Save rules and evaluation results"| RuleData
    RuleData -.->|"Active rules"| Decision
    RuleData -.->|"Original inputs and rule versions"| Replay["Replay past decisions and test candidate rules"]
    RuleData -.->|"State events from evaluations"| StateEvent
    RuleData -.->|"Review requests from evaluations"| Followup
```

The AI Agent finalizes outcomes through the existing Workflow and records them in Health Watch Tower over MCP. Watch Tower stores records from registered domains, revision history, time-series samples, aggregates, and connector events in its own PostgreSQL database. Record writes use idempotency keys to deduplicate retries from the same Workflow run. Watch Tower monitors pending review deliveries, task deadlines supplied by Workflow, and execution heartbeat timeouts. MCP exposes references to undelivered requests, overdue tasks, and interrupted runs. While a Workflow is running, the AI Agent must call `heartbeat_followup_workflow` more often than the configured timeout. The default is five minutes and can be set to between one minute and one hour in `watch_tower.workflow_delivery_policy`. When a source record is corrected, Watch Tower marks follow-up Workflows linked to the previous revision as canceled and reports them to the AI Agent through `get_followup_delivery_alerts`. The AI Agent stops the run, checks its side effects, and reports the outcome with `ack_followup_cancellation`. Requests that require compensation stay in the alerts until it is complete. A heartbeat alert indicates that the run is no longer active. Human response deadlines remain in effect.

**Timetable** is the shared MCP module for viewing and managing plans and actual records by date. Use `get_data_timetable` to read plans, records, events, and habits for a domain. Use `write_data_plan` and `write_data_record` to create, correct, or delete plans and records. Timetable validates records against the registered type and checks plan links before saving.

Record types that accept one response per plan use the same workflow. Set `payload.response_window` when creating a plan, then pass its `plan_id` and the response to `write_data_record`. The timetable shows the plan and the linked record. The registered type determines which responses are valid and which count as completion.

The standalone and integrated Compose deployments use the same `watch-tower-api` image and migrations. Each deployment uses its own PostgreSQL database. The OpenHuman UI serves as the AI Agent frontend and uses the existing backend. The AI Agent communicates with Health Watch Tower over MCP.

In both deployments, pass the `health` domain to the common tools to work with workout, meal, medication, and sleep records. The shared store keeps revision history, including corrections and deletions. The connector journal supports replay of wearable integration facts.

Corrections and deletions are retained in the source record's version and revision history. Depending on the write path, the change event is written to the journal in the same transaction or stored in the delivery queue. Watch Tower can retry delivery for queued events. The **Health State Machine (connector)** applies events to update personal health state.

The existing **AI Agent Workflow** tracks check-in responses, nonresponses, and deadlines within the run. Cron starts scheduled check-ins, and finalized records are saved to the shared record store over MCP. When a staff review is needed, Watch Tower links the request to its record, checks current consent and permissions, and assigns a reviewer. Workflow then executes the review.

### Time-Series Storage

Meal logs, medication outcomes, workout results, and sleep and workout sessions are available as shared personal health events with an occurrence time or start and end times. `watch_tower_connectors.wearable_record` retains provider-specific wearable sessions and summaries. Dedicated tables store the high-frequency samples described below. Timetable reads health events, sessions, and summaries for time ranges together.

Heart rate, normalized HRV, and GPS points use the same sample store as user-registered series in `watch_tower.series_sample`. Each sample retains its provider, source, and original identifier. The connector keeps the session metadata and applies provider permissions. Configure retention in `watch_tower.series_profile`. Wearable defaults are 90 days for heart rate, 365 days for HRV, and 30 days for GPS. The shared retention worker deletes expired samples in bounded batches.

Raw samples from existing heart rate envelopes are moved to the dedicated table and then removed from `wearable_record.payload`. The Samsung, Health Connect, HealthKit, Apple Health export, Google Health, FIT, and Garmin detail paths also use the dedicated storage and clean up source data whose retention period has expired. Normalized heart rate and HRV samples follow their respective 90-day and 365-day retention periods. Sample changes are coalesced in dirty buckets. The connector worker recomputes buckets in batches of 500, up to 10 batches or 5,000 buckets per cycle, so bulk imports recompute a shared aggregate once per batch of changes. Each batch uses a separate database call. Aggregate revisions for five-minute heart rate and GPS buckets or one-hour HRV buckets are updated in the same transaction as the connector outbox. The queue uses its `queued_at` index to process the oldest items first. The connector worker logs a warning when the queue reaches 5,000 items or the oldest item has waited at least five minutes. GPS distance excludes the first point. When accuracy is available, the maximum accepted error is 50 m. Points must be at most 120 seconds apart, displacement must exceed 5 m or the sum of both accuracy values, and speed must be at most 15 m/s. When accuracy is missing, the remaining filters still apply. The connector worker applies outbox events idempotently to each bucket's current-state projection and state journal, then resumes pending deliveries after a restart. Bucket revisions increase monotonically even after deletion and reinsertion, and event keys include the subject ID.

Timetable groups workout and sleep records with identical types, start times, and end times, even when their source IDs differ. It selects the canonical row using provider priorities in `watch_tower.record_source_priority` and retains all source IDs in `also_reported_by` and `also_reported_source_record_ids`. Operators can change priorities with `set-record-source-priority`. The append-only audit table records the actor and the old and new priorities. When workout or sleep intervals overlap without matching exactly, Timetable shows up to five candidates, including the overlap in seconds and as a fraction of the shorter interval. An assigned reviewer can submit `duplicate` or `distinct` through the `review_record_overlap` MCP write tool. `watch_tower.record_overlap_review` records both record IDs and revisions, the reviewer, and the timestamp in an append-only log. A `duplicate` decision marks the reviewed source on the chosen canonical record and collapses the duplicate candidate in Timetable. A `distinct` decision keeps both records visible and removes them from the review candidates. Correcting either record invalidates the decision tied to the earlier revision and requires a new review. Records with nearby times are merged only through a review decision.

`get_data_timetable` shows wearable sessions in the `health` domain with their provenance. Use `get_data_series` to read time series registered in any domain. The wearable connector provides original session details through `wearable_sessions`, and aggregates and paginated raw samples through `wearable_series`. It checks the device connection, data grants, and Google location consent. RR intervals without timestamps remain available in the original FIT details.

### Rule Management and Evaluation

Rules are stored as immutable versions of a CEL expression. `stage-rule` saves a validated candidate as a draft. `simulate-rule` can test the candidate and production versions against an input snapshot. `publish-rule` retires the previously active version and activates the new version. Operators publish through the local CLI on the MCP server host, which keeps production rule changes under operator control.

| Stage | How it works |
| --- | --- |
| Publishing rules | Register a draft with `stage-rule`, test it with sample inputs, and activate it with `publish-rule`. Activation and retirement of the previous version happen in one database transaction. To change a published rule or restore earlier behavior, publish a new version. |
| Production evaluation | A personal health record revision trigger queues the active rule for evaluation. A worker evaluates the immutable revision snapshot against the pinned rule version and saves the decision ID, input hash, result, connector event, and queue completion in one PostgreSQL transaction. Four workers claim jobs using `SKIP LOCKED`. Retries reuse the decision ID to prevent duplicate connector events. `get_followup_delivery_alerts` reports failures, long waits, and expired leases as separate rule evaluation alerts. |
| Corrections and state updates | A new revision supersedes pending evaluations of earlier revisions and queues an evaluation against the current active rule. A decision from a newer version of the same rule ID supersedes the prior active decision. If the review intent changes, the system records a cancellation request for the existing Workflow and links the new record revision and rule version. If the intent stays the same, the new decision links to the existing Workflow. A late decision for an earlier record revision remains inactive. `replay-rule-decision` reproduces the decision from the original snapshot and rule version without running production side effects. |
| Simulation and review safeguards | `simulate-rule` evaluates input against a stored draft, active, or retired version without changing connector or Workflow. Decisions support review and cannot serve as automated diagnoses or treatment instructions. A valid `follow_up` with `reason_code`, `role`, and `urgency` enters the Workflow delivery queue in the same transaction as the decision. The AI Agent rechecks OpenFGA relationships and identity mappings immediately before dispatching the Workflow. If no authorized reviewer is available, the pending request remains in the delivery alerts. |

All four rule commands require an explicit domain ID. On the Watch Tower host, set `WATCH_TOWER_DATABASE_URL` and pass JSON to the operator CLI on stdin. Publish rules with `stage-rule` and `publish-rule`. Supply `record_types`, `result_cel`, and `actor`. The CEL expression reads `data` for the record payload and `input` for the full revision snapshot. Return a JSON object. An optional `follow_up` object supplies `reason_code`, `role`, and `urgency`. Use `simulate-rule` to evaluate a candidate and `replay-rule-decision` to reproduce a decision for a stored record. To change canonical source priority, pass `{"source_prefix":"garmin","priority":20,"actor_identity":"operator-id"}` to `set-record-source-priority`. Setting the same priority again returns without a change. `watch_tower.record_source_priority_audit` retains the history. To review overlapping Timetable intervals, submit an idempotency key, both record IDs and revisions, and `duplicate` or `distinct` to `review_record_overlap`. The write goes through policy, consent, and OpenFGA checks and is logged in the MCP audit log. Retries with the same key are recorded once. A newer decision submitted with a new key supersedes the previous decision.
