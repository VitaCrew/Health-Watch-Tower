# Google Calendar first-record pilot

Run the adapter in the external collector or Workflow environment. Use the same user's Google Calendar grant and Super Planet identity. The hosting application associates the two accounts and refreshes its own grants.

## Import one schedule and verify it

1. In the user's authorized Super Planet domain, register a record type such as `calendar.event` using `register_record_type`. Its schema should accept an object with `start`, `end`, and `provenance` objects. Choose the retention for this pilot.
2. Use that user's MCP client to issue `begin_data_connection` in `managed` mode, allowing only this record type. The external collector claims the code and loads the resulting credential from its secret store as `WATCH_TOWER_SOURCE_TOKEN`.
3. Provide `WATCH_TOWER_USER_TOKEN` for the authorized MCP client and `GOOGLE_CALENDAR_ACCESS_TOKEN` with read access to calendar metadata and events. Run the adapter over a bounded time range.

```sh
python example/google_calendar_adapter.py import-first --tower https://tower.example.com \
  --domain personal --record-type calendar.event --source google-calendar \
  --start 2026-12-04T00:00:00+09:00 --end 2026-12-05T00:00:00+09:00
```

`saved_and_verified` includes the saved record ID and revision after the same user's MCP read returns that revision and provider provenance. This pilot stores event times and hashed upstream identity. It avoids event titles, descriptions, attendees, and location.

For diagnosis, call `get_data_source_overview` with the same user. The type-level `diagnosis.status` summarizes active connection, intake failures, persistence and configured freshness. Coverage evidence and stored observations are separate, and lack of storage evidence alone does not prove an empty source.

## Create a follow-up schedule

From a currently authorized Workflow worker, run `ensure-event --calendar CALENDAR_ID --operation-id STABLE_WORKFLOW_ID`, piping the approved event object with `summary`, `start`, and `end` on stdin. The credential needs write access to the pinned calendar. The worker uses a stable Calendar event ID derived from the pinned calendar and operation ID. On a timeout or conflict it reads that ID before reporting its result, and performs one creation attempt per invocation. If the provider cannot confirm the result, the command returns `unconfirmed` with the ID. Keep the same operation ID and approved body and use `--reconcile-only` after an uncertain result to check again without creating. Keep the Super Planet Workflow lease and delegation checks in the calling worker.
