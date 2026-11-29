<p align="center">
  <img src="docs/assets/health-watch-tower-logo.png" width="120" height="120" alt="">
</p>

<h1 align="center">Health Watch Tower</h1>

<p align="center"><strong>Personal Health Management Platform</strong></p>

<p align="center">
  AI can read health plans and log what you actually did, then follow up or request a review.
</p>

<p align="center">
  <a href="#run-locally"><strong>Run Locally</strong></a> ·
  <a href="#connect-an-ai-agent"><strong>Connect an AI Agent</strong></a> ·
  <a href="#data-catalog"><strong>Data Catalog</strong></a> ·
  <a href="#examples"><strong>Examples</strong></a> ·
  <a href="#how-it-works"><strong>How It Works</strong></a>
</p>

## Overview

Health Watch Tower brings together personal health data, clinical records, and external data so AI can use them to help with everyday health management.

External sources include food composition and medication information from Korea's Ministry of Food and Drug Safety (MFDS), food data from Open Food Facts and the USDA, and workout history exported from Strong and Hevy.

![How Health Watch Tower uses health data, from reading a workout plan and logging completed sets to comparing results and following up or requesting a review](docs/assets/health-watch-tower-overview-en.png)

**Example** · After a workout, you can say this to your AI agent.

> **You**　I did two sets of eight squats at 40 kg today. Log that for me.
>
> **AI**　I logged two of the three sets planned for today. Would you like me to check in before your next workout?

## Quick Start

### Run Locally

You need Docker Compose and a separate checkout of the runtime source. Follow the [local environment setup](docs/local-setup.md#%ED%99%98%EA%B2%BD-%EC%84%A4%EC%A0%95), then start the stack from the source root in PowerShell.

```powershell
docker compose --env-file target/avatar-docker.env -f docker-compose.avatar-mvp.yml up -d
curl.exe -f http://127.0.0.1:17842/healthz
```

The Health Watch Tower API is ready when `/healthz` returns HTTP 200.

### Connect an AI Agent

The local **Watch Tower MCP** endpoint is `http://127.0.0.1:17842/mcp`. AI agents use it to read health plans, log completed activities, and view personal health records together in Timetable.

To access personal records, first configure [account links, consent, and OpenFGA relationships](docs/local-setup.md#%EA%B0%9C%EC%9D%B8-%EA%B8%B0%EB%A1%9D-%EC%A0%91%EA%B7%BC-%EA%B6%8C%ED%95%9C). Once today's workout plan is in place, ask the AI agent **“Show me today's workout plan”** to see the exercises and target sets and reps.

## Examples

| Example | What you can do |
| --- | --- |
| [Workout plan and completed sets](example/workout-plan-and-actual.md) | Load today's plan and use the workout log in the next check-in or send it to a trainer for review. |
| [Import past workouts](example/workout-csv-import.md) | Preview and import Strong or Hevy CSV exports, then check the imported records. |
| [Compare sleep records](example/sleep-review.md) | Compare sleep across date ranges and identify missing dates. |
| [Log meals and check nutrition](example/meal-and-nutrition.md) | Confirm and save a meal, check daily nutrition totals, and see how staff review works. |
| [Log water intake](example/water-intake.md) | Record how much water you drank and total today's entries. |
| [Confirm medication intake](example/medication-confirmation.md) | View scheduled medication and record your response. |
| [Review wearable activity](example/wearable-activity.md) | Review step counts and workout sessions from connected devices. |
| [Update personal health state and follow up](example/health-state-follow-up.md) | See how a new record updates HSM and leads to a check-in or review. |
| [Check in after a fall event](example/fall-event-follow-up.md) | Target scenario for checking on a user after a connected device reports a suspected fall. |
| [Check in using multiple signals](example/combined-signal-check-in.md) | Target scenario for using sleep and workout records together to prompt a check-in about the next plan. |
| [AI access and consent revocation](example/ai-access-and-consent.md) | See how read and write permissions affect the outcome of requests. |

## How It Works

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

## Data and Permissions

- AI can read or write records within the scope the user grants.
- AI-submitted review requests link to stored records. Health Watch Tower checks current permissions before assigning a reviewer.
- Revoking consent blocks new AI access requests within the revoked scope. [AI access and consent revocation](example/ai-access-and-consent.md)
- [Architecture assessment remediation](docs/assessment-remediation.md) tracks completed changes and remaining technical gates.
- Follow the [privacy erasure and backup restore runbook](docs/privacy-erasure-and-backup-restore.md) for subject or individual record erasure and for reapplying erasures after restoring a backup. Keep the subject and record hash tombstone manifest in separate encrypted storage and reapply it after recovery before opening MCP access.
- Ordinary record corrections and deletions preserve revision history through logical deletion. The separate `erase-subject` operator command physically erases data in the Health Watch Tower database and removes OpenFGA relationships. External wearable providers, AI Agent Workflow copies, and database backups each require their own erasure procedures.
- HSM replay rebuilds the current-state projection from corrected source facts and causally linked decision events. Decisions carry the input record, revision, hash, and rule version. The projection marks decisions as `superseded` when a record is corrected or a late decision for an earlier revision arrives. The rule worker automatically evaluates the corrected current revision. Any external Workflow already pending cancellation requires a separate reassignment. [Architecture assessment remediation](docs/assessment-remediation.md)

### Physical Erasure of Personal Records

An operator can run `erase-personal-record` for a shared personal record once the deletion request is confirmed and no retention obligation applies. The command supports workout, meal, medication, sleep, water intake, and strength records. Erasing a workout also deletes Fitness sets and plan links through the shared record's foreign key cascade. If an AI Agent Workflow is linked, the request immediately places a temporary hold on ordinary MCP health reads and record writes for that person and stops pending rule evaluations. The cancellation and compensation acknowledgment tools remain available during the hold. The command returns `erased:false` and defers source deletion until it receives acknowledgments that all Workflows have stopped and cleanup is complete. After acknowledgment, rerun the same command to erase the source record, revision snapshots, HSM rule decisions, and Fitness links and replay the journal. Use the owning module's erasure procedures for raw wearable records and source FHIR records. The command refuses erasure if `watch_tower.record_retention_hold` contains a valid legal or operational retention basis. The Watch Tower audit log records the actor and subject.

```powershell
@'
{"subject_id":"SUBJECT_ID","record_id":"RECORD_ID","actor_identity":"OPERATOR_ID","confirmation":"ERASE SUBJECT_ID/RECORD_ID"}
'@ | cargo run --manifest-path services/watch-tower-api/Cargo.toml -- erase-personal-record
```

Request erasure of an entire account within Watch Tower with `erase-subject`. It checks for active retention holds, transitions the subject from `active` to `erasing`, and commits a SHA-256 tombstone of the subject ID first. While erasure is in progress, Watch Tower blocks existing MCP identity resolution, reviewer mapping, role grants, and account relinking. The tombstone preserves a retryable erasure state and prevents recreation of the same subject ID as a new account. The command then removes the OpenFGA tuples for the person object and linked identities. If any review Workflow is pending, running, or already completed, Watch Tower waits for acknowledgments of cancellation and compensation or data removal before erasing the database records. If the first run returns `erased:false` and `awaiting_workflow_cancellation:true`, the AI Agent must check `get_followup_delivery_alerts`, stop the run, remove the relevant record from Workflow storage when the reason is record erasure, and call `ack_followup_cancellation`. If compensation is needed, acknowledge it with `compensation_completed` after completion. Once all acknowledgments are in, rerun `erase-subject` with the same input. The command then deletes the subject's rows from the HSM, shared record, FHIR, wearable, follow-up, and Fitness schemas, starting with foreign key child rows. It resolves Fitness owner IDs from identity links and health record provenance and refuses erasure if an owner ID is shared with another subject. Audit rows have their subject links cleared and retain a minimal action history. If OpenFGA or database operations fail, the `erasing` state and hash tombstone remain so the same request can be retried. Access stays restricted during failures because external tuple removal comes first.

After restoring a backup, use `export-erasure-manifest` and `reapply-erasure-manifest` as described in the [privacy erasure and backup restore runbook](docs/privacy-erasure-and-backup-restore.md). Store the manifest separately.

```powershell
@'
{"subject_id":"SUBJECT_ID","actor_identity":"OPERATOR_ID","confirmation":"ERASE SUBJECT/SUBJECT_ID"}
'@ | cargo run --manifest-path services/watch-tower-api/Cargo.toml -- erase-subject
```

This command erases PostgreSQL data and OpenFGA relationships directly owned by Watch Tower. External wearable provider data, data already copied into AI Agent Workflow, and PostgreSQL backups require their own erasure and retention procedures. Operators must set the erasure scope and retention exceptions according to the purpose of processing and applicable law. Article 21 of Korea's Personal Information Protection Act covers the destruction of personal information that is no longer needed and statutory retention exceptions. Article 23 of the Act on the Protection and Use of Location Information separately covers the destruction of personal location information. [Personal Information Protection Act, Article 21](https://www.law.go.kr/lsLinkCommonInfo.do?lsJoLnkSeq=1029331499) · [Act on the Protection and Use of Location Information, Article 23](https://law.go.kr/lsLinkCommonInfo.do?chrClsCd=010202&lsJoLnkSeq=1029559963)

## Data Catalog

[Records you log](#records-you-log) · [Device data](#device-data) · [Cloud connections](#cloud-connections) · [File imports](#file-imports) · [Clinical records](#clinical-records) · [Food and medication reference data](#food-and-medication-reference-data)

The tables describe the implemented ingestion and read paths. Available data depends on the device, account, and consent scope. Verification with production accounts and physical devices varies by provider.

### Records You Log

| Data | What you record |
| --- | --- |
| Workout plans and completed sets | Exercise, target sets, repetitions and weight, completed sets, repetitions and weight, and the linked plan item |
| Meals and nutrition | Food name, amount consumed, calories, carbohydrates, protein, fat, and daily intake totals |
| Water intake | Amount, time, and daily intake total |
| Medication | Scheduled doses and responses indicating whether each dose was taken or skipped |

### Device Data

| Source | Data collected | Connection requirements |
| --- | --- | --- |
| **Apple HealthKit** | Steps, distance, elevation, energy, walking, running, cycling, swimming, diving, snow sports, wheelchair metrics, workout intensity, GPS routes, sleep stages, breathing disturbances, heart rate, HRV, heart rate recovery, VO₂ max, oxygen saturation, lung function, body composition, blood pressure, blood glucose, body temperature, blood alcohol, water, nutrients, mindfulness, and device-recorded noise, daylight, and UV exposure | Read access on iPhone or Apple Watch |
| **Android Health Connect** | Steps, distance, energy, floors climbed, elevation change, activity intensity, workouts, sets, routes, speed, power, cadence, wheelchair activity, sleep, heart rate, HRV, respiratory rate, oxygen saturation, VO₂ max, body composition, blood glucose, blood pressure, body temperature, skin temperature, basal metabolic rate, water, nutrients, and mindfulness | Compatible Android device, syncing app, and read consent for each data type |
| **Samsung Health Data SDK** | Steps, daily activity and goals, workouts and GPS routes, Energy Score, sleep stages and scores, heart rate, oxygen saturation, body composition, blood pressure, blood glucose, body temperature, skin temperature, meals, water, and heart rhythm alerts and sleep apnea records from supported devices | App with the SDK and consent for each data type. Rhythm and sleep apnea data require SDK 1.1 and a supported device. |

### Cloud Connections

| Source | Data collected | Connection requirements |
| --- | --- | --- |
| **Google Health** · Fitbit, Pixel Watch | Steps, distance, energy, floors, elevation, activity intensity, sedentary time, heart rate and heart rate zones, HRV, oxygen saturation, sleep stages, breathing, workouts, swim splits, TCX routes, VO₂ max, height, weight, body fat, blood glucose, and body temperature. Separate permissions cover ECG, rhythm alerts, meals, and water intake. | Approved Google Health project and OAuth |
| **Garmin Connect Personal** | Workouts, raw FIT files, heart rate, sleep and stages, provider daily summaries, menstrual cycle, symptoms, and related records | Personal API key |
| **Garmin Health** · Business integration | Daily and interval activity, Move IQ, workout details and FIT files, sleep and naps, heart rate, overnight HRV, respiratory rate, oxygen saturation, stress, Body Battery, body composition, blood pressure, VO₂ max, skin temperature deviation, and supported menstrual cycle records | Garmin partner approval and user OAuth |
| **Oura** | Sleep stages, heart rate, HRV, workouts, activity, sleep, readiness, stress, resilience, recommended bedtime, and Rest Mode. Depending on permissions, oxygen saturation, breathing disturbances, cardiovascular age, VO₂ max, and guided sessions. | Oura OAuth and consent for each data type |
| **WHOOP** | Sleep and workout details, cycles and recovery, steps, energy expenditure, and body measurements | WHOOP OAuth |
| **Polar** | Workout details, heart rate zones, training load, FIT files, sleep, Nightly Recharge, SleepWise, daily activity, continuous heart rate, Elixir body temperature, skin temperature, contact, ECG, oxygen saturation, and physical and training profiles | Polar Flow and AccessLink OAuth |
| **Suunto** | Workouts and FIT files, sleep and naps, daily steps, active energy, heart rate, HRV, oxygen saturation, and recovery records | OAuth and a developer subscription key |
| **COROS** | Workouts, multisport sessions, FIT files, daily activity, resting and sleeping heart rate, HRV, and sleep and nap details where authorized | Partner approval and a user token |
| **Withings** | Sleep stages, snoring, breathing, HRV time series, workouts, daily activity, body composition, blood pressure, blood glucose, body temperature, oxygen saturation, ECG waveforms, pulse wave velocity, vascular age, VO₂ max, basal metabolic rate, and U-Scan urine metrics | Withings OAuth and measurement permissions |
| **Ultrahuman** | Sleep sessions, stages, and efficiency, daily activity, timestamped heart rate, HRV, temperature, steps, and daily ring metrics | Partner OAuth |
| **Sensor Bio** | Sleep and stages, heart rate, HRV, oxygen saturation, respiratory rate, recovery details, steps, distance, calories, daily scores, and workouts | Account with data and OAuth |
| **Strava** | Workout sessions | Activity read permission |
| **Hevy** | Workouts, sets, repetitions, and weight | Hevy API key |
| **Liftosaur** | Workout dates and exercises, raw Liftoscript, and supported basic set records | Liftosaur API key |
| **Intervals.icu** | Workout sessions, FIT files, steps, weight, resting heart rate, HRV, sleep, recovery, and training load | OAuth or a personal API key for testing |

### File Imports

| Source | Data imported | Format |
| --- | --- | --- |
| **Apple Health export** | Activity, heart rate, sleep, workouts, body composition, biometrics, nutrition, water intake, original workout statistics, and associated GPS routes | `export.xml` or ZIP. GPX routes are imported when included in the ZIP. |
| **Strong** | Past workouts, exercises, sets, repetitions, and weight | Strong CSV |
| **Hevy** | Past workouts, exercises, sets, repetitions, and weight | Hevy CSV |

**FIT** files from supported providers can include sessions, laps, segments, swim lengths, heart rate, HRV, speed, power, GPS, sets, sensor data, and events. [Workout CSV import example](example/workout-csv-import.md)

### Clinical Records

| Source | Data imported | Connection requirements |
| --- | --- | --- |
| **Connected clinical data provider** | Patient linkage, diagnoses and conditions, test and observation results, allergies and intolerances, and prescription requests | Verified patient linkage, write consent, and configuration for the supported FHIR R4 format and KR Core profiles |

The clinical data import path is implemented. Integration with a live provider account remains unverified.

### Food and Medication Reference Data

| Source | Data available | How to look it up |
| --- | --- | --- |
| **MFDS Food Composition Data** | Korean food names, reference quantities, calories, and nutrients | Search by food name with a Public Data Portal API key |
| **MFDS Medication Information Service** | Public product information including product name, manufacturer, indications, directions, precautions, interactions, and adverse reactions | Search by product name with a Public Data Portal API key |
| **Open Food Facts** | Packaged food names, barcodes, and nutrition information supplied by the provider | Search by barcode |
| **USDA FoodData Central** | Food names, reference quantities, and nutrients | Search by food name with a USDA API key |

## Run the server

See the [runtime setup](docs/runtime.md) for the standalone MCP server and PostgreSQL.
