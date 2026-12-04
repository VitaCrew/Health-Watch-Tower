# Track study time with shared data tools

Study uses the same generic record, plan, habit, timeline, and CEL follow-up tools as any other domain. Before running this example, register a `study.focus_session` record type in the `study` domain with a JSON Schema that accepts `seconds` from 1 through 86,400. Use the common `records.read` or `records.write` consent and a reader or writer relationship for the `study` domain.

## Record a focus session

Call `write_data_record`:

```json
{
  "domain_id": "study",
  "record_type": "study.focus_session",
  "operation": "create_record",
  "request_key": "focus-session-2026-11-30-1",
  "occurred_at": "2026-11-30T09:00:00Z",
  "payload": {"seconds": 1800}
}
```

Use `update_record` or `delete_record` with the returned record ID and `expected_revision` to correct or remove it. `get_data_timetable` reads the session together with plans and habits for the selected dates.

## Set a weekly goal

Create a 150-minute weekly habit with `create_data_habit`:

```json
{
  "domain_id": "study",
  "record_type": "study.focus_session",
  "aggregation": "sum",
  "quantity_field": "seconds",
  "title": "Focus for 150 minutes",
  "cadence": "weekly",
  "target_value": 9000,
  "timezone": "Asia/Seoul",
  "starts_on": "2026-11-30",
  "filter": "data.seconds >= 600"
}
```

The CEL filter runs against each record payload, so shorter sessions do not count. The same habit and record tools work for other registered record types and domains.

## Plan a session and link the result

Call `write_data_plan` with `domain_id: "study"`, `record_type: "study.focus_session"`, `operation: "create_plan"`, a stable `request_key`, `planned_at`, and a schema-valid `payload`. Include the returned `id` as `plan_id` when creating the completed record. `get_data_timetable` then shows the planned and actual session together.

## Request a goal follow-up

To receive a follow-up when a goal is missed, register a review role in the study domain and include its name in `followup_role` when creating the habit. After the period closes, call `evaluate_data_habit` with the study domain, habit ID, and local period start date. Super Planet evaluates the shared CEL-filtered progress and queues one revision-aware follow-up when the target is missed and a role is configured. If corrected records meet the goal later, the pending follow-up is cancelled.
