# FIT activity collector

Run this collector where the authorized FIT file is stored. It accepts raw FIT, gzip, or a ZIP with one FIT entry and validates the FIT checksum.

```sh
cargo run --locked --manifest-path collectors/fit/Cargo.toml -- personal watch-01 upstream-activity-id fit activity.fit > activity.ndjson
```

Use a stable source ID and the upstream activity ID. For a file without a supported activity timestamp, add the activity's RFC 3339 time as the last argument. Register compatible types and authorize them for the source. Use the [shared export sender](../http-intake/README.md#send-normalized-exports) to submit the file in order, or submit each line through an authorized MCP session.

- The first line creates a `fit.activity` record. Its payload includes the first session when available, counts, and source provenance. The first 30 strength sets use record items.
- Timed telemetry and compressed heart rate use `fit.telemetry` and `fit.heart_rate`. Additional details and overflow sets use `fit.details`. Sample values preserve the decoded fields and distinguish a source timestamp from an activity timestamp used for untimed detail.
- Register each used series with `requires_record: true` and an object value schema. The batches reference the parent by source identity. Erasing the parent removes the linked samples and blocks replay against that parent.

Replay the same output for transport retries. Check the activity's stored source version before submitting a changed export. The collector exposes a truncation flag when a decoder limit is reached.

External schedulers and webhook handlers can call the crate's `download::Downloader` with provider credentials they obtained. It supports Polar, Suunto, COROS, Garmin, Garmin Personal, and Intervals.icu files, with provider-specific URLs and headers. COROS requires an explicit allowlist of approved download hosts and returns numbered parts. Pass each file to `convert`; for multipart activities use a stable upstream ID that includes the part number. A rate-limited download returns `ProviderRateLimited` with the next retry time.
