# Strong and Hevy CSV collector

Run this tool where the CSV is stored. It reads UTF-8 CSV from standard input and prints a JSON object containing common MCP record arguments under `writes` and counts of skipped rows under `skipped_rows`.

```sh
cargo run --locked --manifest-path collectors/workout-csv/Cargo.toml -- training workout.session Asia/Seoul kg total < export.csv
```

Use `kg` or `lb` for Strong exports without a unit column. Use `auto` when the CSV includes its units. Select `total` when you have confirmed barbell weights include the bar.

Register a record type that accepts a payload with `timezone` and `provenance` and item payloads containing the normalized sets. Save the result and send it with the [shared export sender](../http-intake/README.md#send-normalized-exports) in `--record-bundle` mode, or submit each element of `writes` with `write_data_record` through MCP. Retries reuse the source identity and request key. For a changed export, find the original record using its provenance with `get_data_records` and submit an `update_record` with its current revision. Review skipped rows before submitting.

To link imported sets to an existing plan, register a `plan_item_policy` for the record type. An authorized agent can link a matched item by adding `plan_target` with `plan_id`, `plan_revision`, and `position` before submitting the export. Watch Tower checks the target revision and match fields such as `exercise_id` and `variant_id`. The CSV converter leaves the plan selection to the agent or user.
