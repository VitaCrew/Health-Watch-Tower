# External HTTP intake client

## Common Hevy and Liftosaur worker

For API-key sync in the Watch Tower Compose deployment, use the bundled [Hevy](../../docs/generic-event-ingestion.md#sync-hevy-with-bento) and [Liftosaur](../../docs/generic-event-ingestion.md#sync-liftosaur-with-bento) Bento streams. The standalone commands below cover manual imports and the Hevy OAuth token-file workflow.

Call `begin_data_connection` over MCP with `domain_id`, `source_id`, `mode`, and one or more registered types in the corresponding allowlists. Use `managed` when the Watch Tower operator runs the worker and `external` when the agent runtime runs it. Give the claim code to the worker through a private channel. It expires after ten minutes and can be used once. Use `get_data_connection` and `revoke_data_connection` with the same domain and source to inspect or revoke it.

```sh
python collectors/http-intake/worker.py claim https://watch.example.com managed /private/hevy.source
python collectors/http-intake/worker.py run /private/sources.json
```

To approve and enter the key in a browser on the worker machine, add
`--browser-key-file /private/hevy.key` to the claim command. Open the printed
loopback URL, enter the claim code and provider key, then approve. The page
closes after a successful claim or expires after ten minutes. Set
`api_key_file` to the private key path in that job's manifest. The browser
form sends the provider key only to the local worker process.

Supply the provider API key through the worker's environment or deployment secret injection. Restrict its token files and databases to the worker account. A manifest can hold multiple jobs, each with its own token and state database.

```json
[
  {
    "provider": "hevy",
    "mode": "managed",
    "origin": "https://watch.example.com",
    "domain_id": "training",
    "source_id": "hevy-account",
    "record_type": "workout.session",
    "source_token_file": "/private/hevy.source",
    "state_db": "/private/hevy.sqlite",
    "api_key_env": "HEVY_API_KEY",
    "account_id": "<Hevy account ID>",
    "initial_days": 1,
    "interval_seconds": 300
  }
]
```

For Liftosaur, set `provider` to `liftosaur`, omit `account_id`, and supply its key and connection. For an external job, set `mcp_token_env` to the name of an environment variable holding its MCP bearer, or set `mcp_token_file` to a private file holding that bearer. A runtime that refreshes MCP authentication can atomically replace the token file. The worker reads it before every pass and retries failed passes without advancing the checkpoint. The managed worker can write only the records authorized for the source and retrieve their provenance and revisions for reconciliation. Use `run --once` to check the configuration. The long-running mode saves progress after each successful pass and reuses the same source identities on retry.

The shared worker polls with provider API keys. The provider-specific commands below also support integrations such as Hevy OAuth and webhooks. Broker provisioning and provider authorization are separate from claiming a Watch Tower source. To replace a lost source token, revoke the connection and start it again as the same identity, using the same source ID and state database. Save the replacement token to a new private path before updating the manifest.

This client sends normalized batches to a private Watch Tower instance. Register a source for an account and domain under `/ingest/v1/sources`, then set its token as `WATCH_TOWER_SOURCE_TOKEN` in the collector's environment.

The Rust connection integration test can run both provider workers against
the disposable Watch Tower API and database. Set
`WATCH_TOWER_TEST_PROVIDER_WORKER_PYTHON` to the Python executable and
`TIMETABLE_TEST_DATABASE_URL` to a fresh disposable database, then run
`cargo test --locked --manifest-path services/watch-tower-api/Cargo.toml listing_and_calls_share_domain_consent_and_revocation -- --ignored --nocapture`.
The fixture substitutes provider responses and exercises actual source
claims, MCP and managed HTTP writes, record revisions, and checkpoints.

For a collector that writes records, put its registered record type in the source's `allowed_record_types` list. Add event or series kinds when the collector also sends those inputs. The provider-specific commands below also accept `WATCH_TOWER_RECORD_MODE=managed` with a source token obtained through a managed claim. In this mode, record writes and reconciliation use the source token alone. In the default `external` mode, supply both the scoped source token and `WATCH_TOWER_MCP_TOKEN`. [Record and event intake](../../docs/generic-event-ingestion.md#connect-a-device-or-gateway)

```sh
python collectors/http-intake/send.py https://watch.example.com < batches.ndjson
```

Pass one JSON request per line. Set `stream` to `event` or `series` and `body` to the corresponding [intake request](../../docs/generic-event-ingestion.md#connect-a-device-or-gateway). Keep the event or request key stable.

The client retries temporary HTTP failures and lost acknowledgements with identical request bytes. Each output line confirms an accepted input line. Event acknowledgements indicate durable queue admission and series acknowledgements indicate a committed batch. Keep unacknowledged input in the external collector's queue and replay it after a restart. Owner and domain come from the source token.

## Send normalized exports

The FIT and Apple Health export commands produce line-delimited `write_data_record` and `write_data_series` requests. Set `WATCH_TOWER_SOURCE_TOKEN` for the same domain and source ID used during conversion. Allow the exported record and series types on the source. For a managed claim, set `WATCH_TOWER_RECORD_MODE=managed`. In external mode, also set `WATCH_TOWER_MCP_TOKEN`.

```sh
python collectors/http-intake/submit.py https://watch.example.com < activity.ndjson
```

The sender processes lines in order and stops on the first failed request. It verifies the source before sending and preserves the parent identity on series batches. Keep the original NDJSON and replay it unchanged after a temporary failure. Previously accepted requests are replayed by their original keys. An erased parent is rejected by Watch Tower, and the sender stops before attempting its linked batches.

Strong and Hevy CSV imports and reference catalog exports use a JSON object with a `writes` array. Use the source ID in the export's `source_identity` when registering or claiming the source.

```sh
python collectors/http-intake/submit.py https://watch.example.com --record-bundle < records.json
```

The same source scope and retry behavior apply to bundles. Review the CSV export's `skipped_rows` before submitting. Use the common record update flow for changes to an existing upstream entry.

## Oura

Register a heart-rate series for an authorized Oura account. Give your Watch Tower source permission for that series. Set `OURA_ACCOUNT_ID` and configure the OAuth token below, then run:

```sh
python collectors/http-intake/oura.py https://watch.example.com watch.heart_rate START_RFC3339 END_RFC3339
```

The collector checks the upstream account before sending heart-rate data. Request the `personal` scope for the account check and `heartrate` for heart-rate collection. The Python module includes PKCE authorization URL generation and code exchange. The caller validates OAuth state. [Oura OAuth documentation](https://cloud.ouraring.com/docs/authentication)

For automatic refresh, set `OURA_TOKEN_FILE`, `OURA_CLIENT_ID`, and `OURA_CLIENT_SECRET`. Initialize the private token file with the Oura account ID as `user_id`, the two OAuth tokens as `access_token` and `refresh_token`, and `expires_at` as Unix seconds. Calculate the expiration from when you received the authorization response plus `expires_in`. Restrict the file and its directory to the collector account, with mode `0600` on the file on Unix. The heart-rate command and webhook worker can share this file. Refresh is serialized by token-file path, and the new pair is staged until the account check succeeds. Set `OURA_ACCESS_TOKEN` for runs that use a fixed token.

For change notifications, register an event type whose payload accepts `provider`, `operation`, `resource_type`, and `resource_id`. Give the source permission for that event kind, set `OURA_CLIENT_SECRET` and `OURA_WEBHOOK_VERIFY_TOKEN`, and run one collector process for that account and outbox:

```sh
python collectors/http-intake/oura_webhook.py https://watch.example.com 8095 /path/to/oura-outbox.db source.changed 1
```

Expose the collector's loopback `/oura-webhook` endpoint through your HTTPS proxy. Use that URL to create subscriptions in Oura. The callback authenticates and stores notifications before acknowledging them. A worker sends the normalized event and retries pending entries across restarts. It binds the outbox to the Oura account and the Watch Tower source returned by `GET /ingest/v1/source`, so a rotated token for that same source can resume delivery. The events describe upstream changes. A collector or workflow can use them to fetch document bodies. [Oura V2 API and webhook documentation](https://cloud.ouraring.com/v2/docs)

To synchronize document bodies in the same worker, set `OURA_RECORD_TYPE`, configure the OAuth token, and choose the Watch Tower record mode above. The record type must accept a payload containing `resource_type`, `observation`, and `provenance`. The worker verifies that the Oura access token belongs to the configured Oura account before processing documents.

The worker fetches sleep, workout, daily activity, daily sleep, readiness, stress, and SpO₂ documents after signed create or update notifications. It writes selected fields through `write_data_record` and uses revision checks when correcting or deleting records. The durable queue tracks the latest processed notification and suppresses replay after deletion.

## WHOOP

Register an event type that accepts `provider`, `operation`, `resource_type`, and `resource_id`. Allow the event kind on a dedicated Watch Tower source. Give the collector its `WATCH_TOWER_SOURCE_TOKEN` and set `WHOOP_ACCOUNT_ID` to the numeric user ID and `WHOOP_CLIENT_SECRET` to the webhook app secret.

```sh
python collectors/http-intake/whoop_webhook.py https://watch.example.com 8096 /path/to/whoop-outbox.db source.changed 1
```

Expose the collector's loopback `/whoop-webhook` through an HTTPS reverse proxy and configure that URL for v2 notifications in WHOOP. Use one outbox per account and source. The collector verifies WHOOP's signature and accepts only changes for the configured account. Its durable outbox deduplicates callbacks by trace ID and retries after failed delivery. [WHOOP webhook documentation](https://developer.whoop.com/docs/developing/webhooks/)

To sync document bodies, set `WHOOP_RECORD_TYPE` and configure the Watch Tower record mode above. The record type must accept a `resource_type` string and two objects, `observation` and `provenance`. Authorize WHOOP access with `read:profile`, `read:sleep`, `read:workout`, and `read:recovery`. The collector verifies the account and resolves recovery notifications through the sleep's cycle. It preserves the provider revision timestamp and honors record erasure on retry. Keep the outbox to preserve upstream deletion history. [WHOOP API reference](https://developer.whoop.com/api/)

For automatic refresh, request the `offline` scope and set `WHOOP_TOKEN_FILE` and `WHOOP_CLIENT_ID` for the app that owns `WHOOP_CLIENT_SECRET`. Initialize the file with `user_id`, `access_token`, `refresh_token`, and `expires_at` as Unix seconds, calculated from when you received the authorization response and its `expires_in`. Keep the file private to the collector account with mode `0600` on Unix. Use one outbox per token file to serialize refreshes. The collector saves the new token pair before verifying its account so a restarted worker can resume verification. Set `WHOOP_ACCESS_TOKEN` for a short-lived run with a fixed token. [WHOOP OAuth refresh](https://developer.whoop.com/docs/developing/oauth/#refreshing-an-access-token)

Set `WHOOP_RECONCILE_SECONDS` to enable periodic recovery of missed updates. For example, `3600` checks the preceding two days each hour. The collector pages through sleep, workout, and recovery, then applies each result through the same record revision and deletion checks as webhooks. It processes explicit deletions from signed notifications. HTTP 429 responses defer pending work until the provider's rate-limit window reopens. [WHOOP rate limits](https://developer.whoop.com/docs/developing/rate-limiting/)

## Withings measurements, sleep, workouts, activity, and ECG

Authorize a Withings application with `user.metrics`. Initialize a private OAuth JSON file using the token exchange response. Store the `userid` as a string, the `access_token` and `refresh_token`, and `expires_at` as the current Unix time plus `expires_in`. Set `WITHINGS_USER_ID`, `WITHINGS_TOKEN_FILE`, `WITHINGS_CLIENT_ID`, and `WITHINGS_CLIENT_SECRET` in the collector environment. Keep the OAuth file separate from the collector's state DB. The collector verifies the returned account ID before it saves refreshed tokens. [Withings OAuth guide](https://developer.withings.com/developer-guide/v3/integration-guide/public-health-data-api/get-access/access-and-refresh-tokens-no-recover/)

Register a record type that accepts `resource_type`, `metrics`, and `provenance`, then claim a source allowed to write that type.

```sh
python collectors/http-intake/withings.py https://watch.example.com /path/to/withings.sqlite scale.measurement 2026-11-25T00:00:00Z 2026-11-26T00:00:00Z
```

Authorize `user.activity` for sleep and workout summaries. Add `sleep` or `workout` as the last argument and use the registered record type and state DB for that stream. Sessions include their start and end times and normalized summary metrics. A session ending inside the requested UTC window is included even if it began the previous day.

For sleep stages and available telemetry, register a parent-linked series with an object schema and allow that kind on the same source. Set `WITHINGS_SLEEP_SERIES_KIND` in the poller and webhook worker. If the sleep record schema restricts fields, allow the `series_snapshot` string. Set both retention windows to cover the requested collection window. The collector writes one complete snapshot per sleep record revision. A successful detail response with zero samples clears that session's previous samples.

For intraday activity, authorize `user.activity` and run with `activity` as the last argument. Set `WITHINGS_ACTIVITY_SERIES_KIND` to a parent-linked series allowed on the source. Register a record schema that accepts `resource_type`, `date`, `series_snapshot`, and `provenance`. The collector refreshes each UTC day touched by the requested window. On the current day it fetches up to the current time. This keeps a partial request from replacing a full day's samples with a subset. Available step counts, distance, heart rate, and other measurements are mapped into the registered series. A correction replaces the affected day's snapshot.

For Withings daily totals, use `daily` as the last argument and register a separate record type that accepts `resource_type`, `date`, `timezone`, `metrics`, and `provenance`. Each record preserves the date and IANA timezone returned by Withings. The collector takes local midnight as its occurrence timestamp and includes days that overlap the requested window, including daylight-saving transitions. The Python environment must have an IANA timezone database available.

For ECG, authorize `user.metrics` and run with `ecg` as the last argument. Set `WITHINGS_ECG_SERIES_KIND` to a parent-linked series allowed on the source. The parent record has the recording timestamp, sampling frequency, point count, source provenance, and any supported provider metadata. Series values contain signed `microvolts` arrays and the zero-based `sample_offset` of each chunk. Reassemble them by offset using the parent's sampling frequency. Collecting a revised recording replaces the previous waveform snapshot.

Schedule overlapping windows of up to seven days. The collector converts each measurement group's mantissa and exponent to values with explicit units. It creates one revisioned record per upstream group or session, applies corrections to that record, and honors Watch Tower's permanent-erasure tombstone. A poll that omits a previously synced record leaves it in place. [Withings API reference](https://developer.withings.com/api-reference/)

### Withings webhooks

Use the same source, stream, credentials, and state DB as the poller. Set `WITHINGS_WEBHOOK_PATH_TOKEN` to a random URL-safe secret. Point an HTTPS reverse proxy at the loopback listener and register the callback path `/withings-webhook/<secret>` with Withings. Keep the callback path out of proxy logs and apply the current Withings IP allowlist. Use categories 1, 2, or 4 for `measurement`, 44 for `sleep`, 16 for `workout`, `activity`, and `daily`, or 54 for `ecg`. [Notification registration](https://developer.withings.com/developer-guide/v3/integration-guide/onsite-mode/data-api/notifications/notification-subscribe/) · [Notification categories](https://developer.withings.com/developer-guide/v3/data-api/notifications/notification-content/)

```sh
python collectors/http-intake/withings_webhook.py https://watch.example.com 8099 /path/to/withings-sleep.sqlite wearable.sleep sleep
```

The collector acknowledges a valid notification after writing its sync window to SQLite. The background worker refreshes OAuth as needed, rechecks source access, and fetches the actual data from Withings. It retries failed jobs after restart. Keep an overlapping poll to recover changes when a notification is lost.

## Polar exercises

Create a Polar AccessLink application, exchange the user's authorization code for a bearer token, and register the user with AccessLink. Set `POLAR_ACCESS_TOKEN` and `POLAR_USER_ID` using the token exchange response. Register a Watch Tower record type that accepts `resource_type`, `metrics`, and `provenance`, then claim a source allowed to write that type. [Polar AccessLink authentication and users](https://www.polar.com/accesslink-api/)

```sh
python collectors/http-intake/polar.py https://watch.example.com /path/to/polar.sqlite workouts.polar 2026-11-25T00:00:00Z 2026-11-26T00:00:00Z
```

The collector verifies the registered Polar account and polls exercise summaries that start inside the requested window. Keep each window at most seven days. Stable upstream IDs let it apply corrections to the same records and honor permanent erasure.

## Strava

Register a source and a record type for activity summaries. The type must accept a `resource_type` string and `observation` and `provenance` objects. Configure the Watch Tower source token and record mode above. Set `STRAVA_ATHLETE_ID` and an authorized `STRAVA_ACCESS_TOKEN` with `activity:read`, or `activity:read_all` to include private activities. Keep a separate local state database for each account and source. [Strava API reference](https://developers.strava.com/docs/reference/)

```sh
python collectors/http-intake/strava.py https://watch.example.com /path/to/strava.db activity.summary START_RFC3339 END_RFC3339
```

Run the command with a window of up to seven days. Use an overlapping window when scheduling repeated runs so edited activities are fetched again. The collector checks the authenticated athlete, pages through their activities, and sends the sport, duration, title, and distance through the common MCP tools. It corrects changed records by revision and honors permanent erasure on replay. A listing can omit an activity for several reasons. Use the webhook path below to handle deletion notifications. An HTTP 429 exit reports the wait recommended before running again.

For automatic refresh, set `STRAVA_TOKEN_FILE` to a private JSON file containing the initial OAuth authorization response, including `access_token`, `refresh_token`, `expires_at`, and `athlete.id`. Set `STRAVA_CLIENT_ID` and `STRAVA_CLIENT_SECRET` for the same app. Keep the file in a directory accessible only to the collector and restrict it to mode `0600` on Unix. Use one state database and token file for a refresh token. The collector renews the access token before expiration, recovers interrupted athlete verification from the staged token pair, and commits the refreshed pair after the account check. Scheduled runs can adopt the newest token without putting token material in Watch Tower. [Strava OAuth documentation](https://developers.strava.com/docs/authentication/)

### Strava webhooks

Use an app dedicated to the configured athlete and authorize it with `activity:read_all`. This scope allows the collector to distinguish an actual deletion from a change to private visibility. Set `STRAVA_WEBHOOK_PATH_KEY` and `STRAVA_WEBHOOK_VERIFY_TOKEN` to independent random secrets. Expose `/strava-webhook/<path-key>` on an HTTPS reverse proxy. Keep the path key and challenge query parameters out of proxy logs. The documented webhook POST has no signature. The private callback URL, subscription ID, athlete ID, and authorization time determine which notifications the collector accepts.

If a trusted relay signs POSTs, configure `STRAVA_WEBHOOK_RELAY_SECRET` on the collector. The relay sends one `X-Strava-Signature` header in the form `t=<unix-seconds>,v1=<hex-hmac>`. Compute HMAC-SHA256 over the timestamp, a period, and the unchanged request bytes.

```sh
python collectors/http-intake/strava_webhook.py https://watch.example.com 8097 /path/to/strava.db source.changed
```

Run without `STRAVA_WEBHOOK_SUBSCRIPTION_ID` to complete the subscription challenge. Set the returned subscription ID and restart with `STRAVA_LINKED_AT` set to the RFC3339 time the athlete granted access. Set `STRAVA_RECORD_TYPE` to the activity type used by the poller. Register the event kind with `provider`, `operation`, `resource_type`, and `resource_id` in its payload and grant it to the source. Set `STRAVA_WEBHOOK_SCHEMA_VERSION` if the type version differs from 1. The poller and webhook worker use the same environment credentials and state database.

The webhook persists the normalized notification before returning HTTP 200. The worker retrieves the current activity with the athlete's OAuth token, verifies ownership, and writes through the common MCP tools. A delete notification requires a 404 from the verified athlete's API session before the worker deletes the corresponding Watch Tower record and blocks replay. A deauthorization notification pauses collection for that state database and forwards a common authorization event. Existing Watch Tower records can be removed through Watch Tower's record deletion tools. After explicit reauthorization, use new collector state with the new credential and authorization time. [Strava webhook documentation](https://developers.strava.com/docs/webhooks/)

## Hevy

For API sync, set a Hevy personal API key in `HEVY_API_KEY` and the account ID in `HEVY_ACCOUNT_ID`. The collector checks the account through `/v1/user/info` before importing. Configure the Watch Tower source token and record mode above. Register a record type that accepts `resource_type`, optional `title`, and an object called `provenance`. Register the item schema for exercise name, exercise and set indexes, set type, and optional measurements. Each set is a record item. The Watch Tower record can contain up to 300 items. [Hevy authentication](https://developers.hevy.com/authentication) · [Hevy OpenAPI](https://developers.hevy.com/openapi.json)

```sh
python collectors/http-intake/hevy.py https://watch.example.com /path/to/hevy.db workout.session snapshot START_RFC3339 END_RFC3339
python collectors/http-intake/hevy.py https://watch.example.com /path/to/hevy.db workout.session changes SINCE_RFC3339
```

Use `snapshot` to import a workout interval of up to seven days. Use `changes` with an overlapping recent timestamp when scheduling recurring updates. This reads Hevy's change feed and applies explicit deletions. Repeated runs use Hevy's workout ID and update timestamp to avoid duplicate records and revisions. Use the same state database across runs to retain deletion history. A temporary error reports the recommended wait before retrying the same interval.

### Hevy webhooks

For new workouts, configure an OAuth app in Hevy with `read-workout` and `read-profile`. Set `HEVY_CLIENT_SECRET` and `HEVY_ACCOUNT_ID`. Use the same Watch Tower source, record mode, credentials, record type, and state database as the poller. Set `HEVY_CLIENT_ID` and `HEVY_TOKEN_FILE` for automatic refresh, or supply `HEVY_ACCESS_TOKEN` for a short-lived run.

```sh
python collectors/http-intake/hevy_webhook.py https://watch.example.com 8098 /path/to/hevy.db workout.session
```

Proxy a public HTTPS path to the collector's loopback `/hevy-webhook` and register the public URL in Hevy. The collector verifies the signature and places the workout ID in durable storage before returning HTTP 200. It verifies the account, fetches the workout details, and writes through MCP using the shared record importer. Use the change feed for edits and deletions. The poller can share the same OAuth configuration or use a personal API key. [Hevy app webhooks](https://developers.hevy.com/authentication#app-webhooks)

Initialize the private token file with Hevy's OAuth exchange response containing the access token, refresh token and `user_id`. Keep it under the collector account's permissions, with mode `0600` on Unix. Use a single token file and shared collector state for that Hevy account. The poller and webhook worker serialize refreshes, verify the account, and resume interrupted verification without reusing the old refresh token. [Hevy OAuth](https://developers.hevy.com/authentication)

## Liftosaur

Set `LIFTOSAUR_API_KEY` and configure the Watch Tower source token and record mode above. Pick the authorized account's key before first use. The state database pins its digest to the source, since the history response has no account ID. Use one state database per source. The record schema must accept `resource_type`, `reported_targets`, `unparsed_groups`, and `provenance`. The item schema can accept exercise name, set type, reps, and weight in source units and kilograms.

```sh
python collectors/http-intake/liftosaur.py https://watch.example.com /path/to/liftosaur.db workout.session START_RFC3339 END_RFC3339
```

Schedule runs with overlapping windows of up to seven days to import changes. Each documented weighted set becomes a record item, with warmups marked separately. Targets reported in an existing workout stay with the history record. Unsupported set notation is reported through `unparsed_groups`. Source ID and history ID identify the record, and a retry with the same source content skips the write. Remove records explicitly through Watch Tower because a history listing can omit activities for several reasons. [Liftosaur REST API](https://www.liftosaur.com/doc/api)
