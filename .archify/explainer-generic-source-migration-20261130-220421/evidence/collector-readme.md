# External HTTP intake client

This client sends normalized batches to a private Watch Tower instance. Register a source for an account and domain under `/ingest/v1/sources`, then set its token as `WATCH_TOWER_SOURCE_TOKEN` in the collector's environment.

For a collector that writes records, put its registered record type in the source's `allowed_record_types` list. Add event or series kinds when the collector also sends those inputs. The collector sends the scoped source token and the user MCP bearer on record calls. [Record and event intake](../../docs/generic-event-ingestion.md#connect-a-device-or-gateway)

```sh
python collectors/http-intake/send.py https://watch.example.com < batches.ndjson
```

Pass one JSON request per line. Set `stream` to `event` or `series` and `body` to the corresponding [intake request](../../docs/generic-event-ingestion.md#connect-a-device-or-gateway). Keep the event or request key stable.

The client retries temporary HTTP failures and lost acknowledgements with identical request bytes. Each output line confirms an accepted input line. Event acknowledgements indicate durable queue admission and series acknowledgements indicate a committed batch. Keep unacknowledged input in the external collector's queue and replay it after a restart. Owner and domain come from the source token.

## Oura

Register a heart-rate series for an authorized Oura account. Give your Watch Tower source permission for that series. With `OURA_ACCESS_TOKEN` and `OURA_ACCOUNT_ID` in the collector's environment, run:

```sh
python collectors/http-intake/oura.py https://watch.example.com watch.heart_rate START_RFC3339 END_RFC3339
```

The collector checks the upstream account before sending heart-rate data. Its Python module includes PKCE authorization URL generation, code exchange, and token refresh. The caller validates OAuth state and stores both new tokens together in its secret store after each refresh. [Oura OAuth documentation](https://cloud.ouraring.com/docs/authentication)

For change notifications, register an event type whose payload accepts `provider`, `operation`, `resource_type`, and `resource_id`. Give the source permission for that event kind, set `OURA_CLIENT_SECRET` and `OURA_WEBHOOK_VERIFY_TOKEN`, and run one collector process for that account and outbox:

```sh
python collectors/http-intake/oura_webhook.py https://watch.example.com 8095 /path/to/oura-outbox.db source.changed 1
```

Expose the collector's loopback `/oura-webhook` endpoint through your HTTPS proxy. Use that URL to create subscriptions in Oura. The callback authenticates and stores notifications before acknowledging them. A worker sends the normalized event and retries pending entries across restarts. It binds the outbox to the Oura account and the Watch Tower source returned by `GET /ingest/v1/source`, so a rotated token for that same source can resume delivery. The events describe upstream changes. A collector or workflow can use them to fetch document bodies. [Oura V2 API and webhook documentation](https://cloud.ouraring.com/v2/docs)

To synchronize document bodies in the same worker, set `OURA_RECORD_TYPE`, `OURA_ACCESS_TOKEN`, and `WATCH_TOWER_MCP_TOKEN`. Use an MCP bearer with read and write consent for the same Watch Tower account and domain as the source token. The gateway checks that both credentials resolve to the same account on every record request. The record type must accept a payload containing `resource_type`, `observation`, and `provenance`. The worker verifies that the Oura access token belongs to the configured Oura account before processing documents.

The worker fetches sleep, workout, daily activity, daily sleep, readiness, stress, and SpO₂ documents after signed create or update notifications. It writes selected fields through `write_data_record` and uses revision checks when correcting or deleting records. The durable queue tracks the latest processed notification and suppresses replay after deletion. Restart with a refreshed access token when needed.

## WHOOP

Register an event type that accepts `provider`, `operation`, `resource_type`, and `resource_id`. Allow the event kind on a dedicated Watch Tower source. Give the collector its `WATCH_TOWER_SOURCE_TOKEN` and set `WHOOP_ACCOUNT_ID` to the numeric user ID and `WHOOP_CLIENT_SECRET` to the webhook app secret.

```sh
python collectors/http-intake/whoop_webhook.py https://watch.example.com 8096 /path/to/whoop-outbox.db source.changed 1
```

Expose the collector's loopback `/whoop-webhook` through an HTTPS reverse proxy and configure that URL for v2 notifications in WHOOP. Use one outbox per account and source. The collector verifies WHOOP's signature and accepts only changes for the configured account. Its durable outbox deduplicates callbacks by trace ID and retries after failed delivery. [WHOOP webhook documentation](https://developer.whoop.com/docs/developing/webhooks/)

To sync document bodies, set `WHOOP_RECORD_TYPE`, `WHOOP_ACCESS_TOKEN`, and `WATCH_TOWER_MCP_TOKEN`. The Watch Tower record type must accept a `resource_type` string and two objects, `observation` and `provenance`. The MCP token needs read and write consent for the account and domain bound to the source. Authorize the WHOOP token with `read:profile`, `read:sleep`, `read:workout`, and `read:recovery`. The collector verifies the token's account and resolves recovery notifications through the sleep's cycle. It preserves the provider revision timestamp and honors record erasure on retry. Keep the outbox to preserve the upstream deletion history. Restart with a refreshed OAuth token when needed. [WHOOP API reference](https://developer.whoop.com/api/)

Set `WHOOP_RECONCILE_SECONDS` to enable periodic recovery of missed updates. For example, `3600` checks the preceding two days each hour. The collector pages through sleep, workout, and recovery, then applies each result through the same record revision and deletion checks as webhooks. It processes explicit deletions from signed notifications. HTTP 429 responses defer pending work until the provider's rate-limit window reopens. [WHOOP rate limits](https://developer.whoop.com/docs/developing/rate-limiting/)

## Strava

Register a source and a record type for activity summaries. The type must accept a `resource_type` string and `observation` and `provenance` objects. The collector uses `WATCH_TOWER_SOURCE_TOKEN` for its registered record type and `WATCH_TOWER_MCP_TOKEN` with read and write consent for the same account and domain. Set `STRAVA_ATHLETE_ID` and an authorized `STRAVA_ACCESS_TOKEN` with `activity:read`, or `activity:read_all` to include private activities. Keep a separate local state database for each account and source. [Strava API reference](https://developers.strava.com/docs/reference/)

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

For API sync, set a Hevy personal API key in `HEVY_API_KEY` and the account ID in `HEVY_ACCOUNT_ID`. The collector checks the account through `/v1/user/info` before importing. Set `WATCH_TOWER_SOURCE_TOKEN` and `WATCH_TOWER_MCP_TOKEN` for the same Watch Tower account and domain. Register a record type that accepts `resource_type`, optional `title`, and an object called `provenance`. Register the item schema for exercise name, exercise and set indexes, set type, and optional measurements. Each set is a record item. The Watch Tower record can contain up to 300 items. [Hevy authentication](https://developers.hevy.com/authentication) · [Hevy OpenAPI](https://developers.hevy.com/openapi.json)

```sh
python collectors/http-intake/hevy.py https://watch.example.com /path/to/hevy.db workout.session snapshot START_RFC3339 END_RFC3339
python collectors/http-intake/hevy.py https://watch.example.com /path/to/hevy.db workout.session changes SINCE_RFC3339
```

Use `snapshot` to import a workout interval of up to seven days. Use `changes` with an overlapping recent timestamp when scheduling recurring updates. This reads Hevy's change feed and applies explicit deletions. Repeated runs use Hevy's workout ID and update timestamp to avoid duplicate records and revisions. Use the same state database across runs to retain deletion history. A temporary error reports the recommended wait before retrying the same interval.

### Hevy webhooks

For new workouts, configure an OAuth app in Hevy with `read-workout` and `read-profile`. Set `HEVY_CLIENT_SECRET` and `HEVY_ACCOUNT_ID`. Use the same Watch Tower source, MCP credentials, record type and state database as the poller. Set `HEVY_CLIENT_ID` and `HEVY_TOKEN_FILE` for automatic refresh, or supply `HEVY_ACCESS_TOKEN` for a short-lived run.

```sh
python collectors/http-intake/hevy_webhook.py https://watch.example.com 8098 /path/to/hevy.db workout.session
```

Proxy a public HTTPS path to the collector's loopback `/hevy-webhook` and register the public URL in Hevy. The collector verifies the signature and places the workout ID in durable storage before returning HTTP 200. It verifies the account, fetches the workout details, and writes through MCP using the shared record importer. Use the change feed for edits and deletions. The poller can share the same OAuth configuration or use a personal API key. [Hevy app webhooks](https://developers.hevy.com/authentication#app-webhooks)

Initialize the private token file with Hevy's OAuth exchange response containing the access token, refresh token and `user_id`. Keep it under the collector account's permissions, with mode `0600` on Unix. Use a single token file and shared collector state for that Hevy account. The poller and webhook worker serialize refreshes, verify the account, and resume interrupted verification without reusing the old refresh token. [Hevy OAuth](https://developers.hevy.com/authentication)

## Liftosaur

Set `LIFTOSAUR_API_KEY` and the Watch Tower source and MCP credentials. Pick the authorized account's key before first use. The state database pins its digest to the source, since the history response has no account ID. Use one state database per source. The record schema must accept `resource_type`, `reported_targets`, `unparsed_groups`, and `provenance`. The item schema can accept exercise name, set type, reps, and weight in source units and kilograms.

```sh
python collectors/http-intake/liftosaur.py https://watch.example.com /path/to/liftosaur.db workout.session START_RFC3339 END_RFC3339
```

Schedule runs with overlapping windows of up to seven days to import changes. Each documented weighted set becomes a record item, with warmups marked separately. Targets reported in an existing workout stay with the history record. Unsupported set notation is reported through `unparsed_groups`. Source ID and history ID identify the record, and a retry with the same source content skips the write. Remove records explicitly through Watch Tower because a history listing can omit activities for several reasons. [Liftosaur REST API](https://www.liftosaur.com/doc/api)
