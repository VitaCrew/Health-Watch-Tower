# Apple Health export collector

Run the collector where the authorized Apple Health ZIP or XML is stored.

```sh
cargo run --locked --manifest-path collectors/apple-health-export/Cargo.toml -- personal watch-01 watch export.zip > watch-import.ndjson
```

The arguments select the Watch Tower domain, a stable source ID for this device or export stream, and a prefix for the registered types. Inspect the output after the process succeeds. Each line contains a common MCP tool name and arguments. Register matching types and retention windows before submitting the lines with the [shared export sender](../http-intake/README.md#send-normalized-exports) or an authorized MCP session.

- Heart rate and other supported scalar measurements use series such as `watch.heart_rate`. Sample values contain the normalized value, unit, and provenance.
- Workouts, sleep segments, steps, and supported interval observations use records such as `watch.workout`. The payload contains `observation` and `provenance`.
- Add `--routes` to include timestamped points from the ZIP's workout GPX files in `watch.route`. Register this series with `requires_record: true`. Submit each workout before its route batches. The batches link to the workout by its upstream identity and are erased with it.

Replay the same output to retry. The destination account comes from the MCP session, and the collector reads no Watch Tower database credentials. An Apple Health export provides historical data. An authorized live device app or provider collector can send new measurements using the shared HTTP series endpoint.
