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
        Original[("Record · Personal health events<br/>personal_health_record")]
        Canonical[("Canonical record lookup across providers<br/>Matching workout or sleep type, start time, and end time")]
        Revision[("Record revision history")]
        StateEvent[("Event journal and delivery queue")]
        RuleData[("Rule versions and evaluation history")]
        Wearable[("Wearable sessions and provider summaries<br/>wearable_record · details")]
        Series[("Raw time series in monthly partitions<br/>heart_rate_sample · hrv_sample · gps_point")]
        Summary[("Aggregates by time bucket<br/>wearable_series_summary · revision")]
    end

    Timetable -->|"Read, create, and update plans"| PlanData
    PlanData ---|"Plan ID and version"| Original
    Timetable -->|"Read, save, correct, and delete records"| Original
    Original -->|"Select a canonical row for duplicates and preserve provenance"| Canonical
    Timetable -->|"Retain versions and deletion status"| Revision
    Timetable -->|"Log change events in the same transaction"| StateEvent
    StateEvent -->|"Apply state events and retry delivery"| HSM["HSM · Update personal health state"]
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

The AI Agent finalizes outcomes through the existing Workflow and records them in Health Watch Tower over MCP. Watch Tower stores personal health records, revision history, time-series samples, aggregates, and HSM events in its own PostgreSQL database. Record writes use idempotency keys to deduplicate retries from the same Workflow run. Watch Tower monitors pending review deliveries, task deadlines supplied by Workflow, and execution heartbeat timeouts. MCP exposes references to undelivered requests, overdue tasks, and interrupted runs. While a Workflow is running, the AI Agent must call `heartbeat_followup_workflow` more often than the configured timeout. The default is five minutes and can be set to between one minute and one hour in `watch_tower.workflow_delivery_policy`. When a source record is corrected, Watch Tower marks follow-up Workflows linked to the previous revision as canceled and reports them to the AI Agent through `get_followup_delivery_alerts`. The AI Agent stops the run, checks its side effects, and reports the outcome with `ack_followup_cancellation`. Requests that require compensation stay in the alerts until it is complete. A heartbeat alert indicates that the run is no longer active. Human response deadlines remain in effect.

**Timetable** is the shared MCP module for viewing and managing plans and actual records by date. `get_personal_health_timeline` reads plans and records together, and `timetable_write` accepts plan changes and record creation, corrections, and deletions. Before saving a record, Timetable verifies the plan ID and version and links the record to the plan. The module that owns each record type handles its specific validation and persistence.

The standalone and integrated Compose deployments use the same `watch-tower-api` image and migrations. Each deployment uses its own PostgreSQL database. The OpenHuman UI serves as the AI Agent frontend and uses the existing backend. The AI Agent communicates with Health Watch Tower over MCP.

Both deployments use `get_personal_health_timeline` to read plans alongside workout, meal, medication, and sleep records. `timetable_write` creates, corrects, and deletes plans and records. The owning module validates writes and updates the shared source record and its revision. The HSM journal and outbox reflect changes and support state replay after record corrections and deletions.

Corrections and deletions are retained in the source record's version and revision history. Depending on the write path, the change event is written to the journal in the same transaction or stored in the delivery queue. Watch Tower can retry delivery for queued events. The **Health State Machine (HSM)** applies events to update personal health state.

The existing **AI Agent Workflow** tracks check-in responses, nonresponses, and deadlines within the run. Cron starts scheduled check-ins, and finalized records are saved to the shared record store over MCP. When a staff review is needed, Watch Tower links the request to its record, checks current consent and permissions, and assigns a reviewer. Workflow then executes the review.

### Time-Series Storage

Meal logs, medication outcomes, workout results, and sleep and workout sessions are available as shared personal health events with an occurrence time or start and end times. `avatar_hsm.wearable_record` retains provider-specific wearable sessions and summaries. Dedicated tables store the high-frequency samples described below. Timetable reads health events, sessions, and summaries for time ranges together.

Heart rate samples, normalized HRV samples with timestamps, and GPS coordinates are stored in monthly RANGE partitions in `avatar_hsm.heart_rate_sample`, `avatar_hsm.hrv_sample`, and `avatar_hsm.gps_point` in the same PostgreSQL database. These tables retain the provider, source, and original identifiers. Existing wearable session rows remain the source for session metadata and provider details. The default retention periods are 90 days for heart rate, 365 days for HRV, and 30 days for GPS. During migration of an existing installation, the original tables continue to serve requests and replicate changes to the new partitioned tables. The HSM worker backfills each data type in repeated batches of 1,000 rows. Once the new tables catch up, the worker attempts a brief rename swap using `ACCESS EXCLUSIVE NOWAIT`. If active reads or writes prevent the swap, the worker retries on the next cycle. The original tables serve requests throughout the transition. Backfill copies samples within their retention periods, and expired rows are removed under the configured policy. After cutover, the HSM worker maintains partitions from the month when the UTC retention window starts through 25 months into the future. It drops full monthly partitions outside the retention window. If a month's data already exists in the DEFAULT partition, the worker skips creating that monthly partition. Existing rows remain queryable and are removed in batches of up to 2,000 once they expire. The system rejects timestamps more than one day in the future to keep far-future samples out of DEFAULT and prevent them from blocking partition creation. Configure retention by sample type in `avatar_hsm.wearable_series_retention`.

Raw samples from existing heart rate envelopes are moved to the dedicated table and then removed from `wearable_record.payload`. The Samsung, Health Connect, HealthKit, Apple Health export, Google Health, FIT, and Garmin detail paths also use the dedicated storage and clean up source data whose retention period has expired. Normalized heart rate and HRV samples follow their respective 90-day and 365-day retention periods. Sample changes are coalesced in dirty buckets. The HSM worker recomputes buckets in batches of 500, up to 10 batches or 5,000 buckets per cycle, so bulk imports recompute a shared aggregate once per batch of changes. Each batch uses a separate database call. Aggregate revisions for five-minute heart rate and GPS buckets or one-hour HRV buckets are updated in the same transaction as the HSM outbox. The queue uses its `queued_at` index to process the oldest items first. The HSM worker logs a warning when the queue reaches 5,000 items or the oldest item has waited at least five minutes. GPS distance excludes the first point. When accuracy is available, the maximum accepted error is 50 m. Points must be at most 120 seconds apart, displacement must exceed 5 m or the sum of both accuracy values, and speed must be at most 15 m/s. When accuracy is missing, the remaining filters still apply. The HSM worker applies outbox events idempotently to each bucket's current-state projection and state journal, then resumes pending deliveries after a restart. Bucket revisions increase monotonically even after deletion and reinsertion, and event keys include the subject ID.

Timetable groups workout and sleep records with identical types, start times, and end times, even when their source IDs differ. It selects the canonical row using provider priorities in `watch_tower.record_source_priority` and retains all source IDs in `also_reported_by` and `also_reported_source_record_ids`. Operators can change priorities with `set-record-source-priority`. The append-only audit table records the actor and the old and new priorities. When workout or sleep intervals overlap without matching exactly, Timetable shows up to five candidates, including the overlap in seconds and as a fraction of the shorter interval. An assigned reviewer can submit `duplicate` or `distinct` through the `review_record_overlap` MCP write tool. `watch_tower.record_overlap_review` records both record IDs and revisions, the reviewer, and the timestamp in an append-only log. A `duplicate` decision marks the reviewed source on the chosen canonical record and collapses the duplicate candidate in Timetable. A `distinct` decision keeps both records visible and removes them from the review candidates. Correcting either record invalidates the decision tied to the earlier revision and requires a new review. Records with nearby times are merged only through a review decision.

`get_personal_health_timeline` includes aggregates for the requested period in the shared timeline. The `wearable_series` MCP tool provides aggregates for a window of up to seven days and paginated raw samples for a specified session. It checks the device connection, the data grant, and Google location consent. RR intervals without timestamps from existing FIT files remain available in the original FIT details. HRV time-series storage requires normalized inputs with actual timestamps.

### Rule Management and Evaluation

Rules are stored as immutable versions of a ZEN decision model. `stage-rule` saves a validated candidate as a draft. `simulate-rule` can test the candidate and production versions against an input snapshot. `publish-rule` retires the previously active version and activates the new version. Operators publish through the local CLI on the MCP server host, which keeps production rule changes under operator control.

| Stage | How it works |
| --- | --- |
| Publishing rules | Register a draft with `stage-rule`, test it with sample inputs, and activate it with `publish-rule`. Activation and retirement of the previous version happen in one database transaction. To change a published rule or restore earlier behavior, publish a new version. |
| Production evaluation | A personal health record revision trigger queues the active rule for evaluation. A worker evaluates the immutable revision snapshot against the pinned rule version and saves the decision ID, input hash, result, HSM event, and queue completion in one PostgreSQL transaction. Four workers claim jobs using `SKIP LOCKED`. Retries reuse the decision ID to prevent duplicate HSM events. `get_followup_delivery_alerts` reports failures, long waits, and expired leases as separate rule evaluation alerts. |
| Corrections and state updates | A new revision supersedes pending evaluations of earlier revisions and queues an evaluation against the current active rule. A decision from a newer version of the same rule ID supersedes the prior active decision. If the review intent changes, the system records a cancellation request for the existing Workflow and links the new record revision and rule version. If the intent stays the same, the new decision links to the existing Workflow. A late decision for an earlier record revision remains inactive. `replay-rule-decision` reproduces the decision from the original snapshot and rule version without running production side effects. |
| Simulation and review safeguards | `simulate-rule` evaluates input against a stored draft, active, or retired version without changing HSM or Workflow. Decisions support review and cannot serve as automated diagnoses or treatment instructions. A valid `follow_up` with `reason_code`, `role`, and `urgency` enters the Workflow delivery queue in the same transaction as the decision. The AI Agent rechecks OpenFGA relationships and identity mappings immediately before dispatching the Workflow. If no authorized reviewer is available, the pending request remains in the delivery alerts. |

On the Watch Tower host, set `AVATAR_HSM_DATABASE_URL` and pass JSON to the operator CLI on stdin. Publish rules with `stage-rule` and `publish-rule`. Supply the record type, ZEN `decision_model`, and `actor`. Use `simulate-rule` to evaluate a candidate and `replay-rule-decision` to reproduce a decision for a stored record. To change canonical source priority, pass `{"source_prefix":"garmin","priority":20,"actor_identity":"operator-id"}` to `set-record-source-priority`. Setting the same priority again returns without a change. `watch_tower.record_source_priority_audit` retains the history. To review overlapping Timetable intervals, submit an idempotency key, both record IDs and revisions, and `duplicate` or `distinct` to `review_record_overlap`. The write goes through policy, consent, and OpenFGA checks and is logged in the MCP audit log. Retries with the same key are recorded once. A newer decision submitted with a new key supersedes the previous decision.
