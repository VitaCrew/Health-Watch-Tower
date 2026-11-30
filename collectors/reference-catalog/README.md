# Reference catalog collector

Run this collector from an agent or from the machine that holds the provider credentials. It outputs normalized reference entries as a JSON object containing `writes` for the common `write_data_record` MCP tool.

```sh
cargo run --locked --manifest-path collectors/reference-catalog/Cargo.toml -- lookup references product.label open-food-facts 3017620422003
```

Choose a domain and record type that accepts a payload containing `entry` and `provenance`. The provider options are `open-food-facts` for a barcode, `usda` and `mfds-food` for food names, and `mfds-medication` for medication names. Set `WATCH_TOWER_CATALOG_USDA_API_KEY` or `WATCH_TOWER_CATALOG_MFDS_API_KEY` in the collector environment when required. To normalize a saved provider response, replace `lookup` with `normalize` and pass the JSON on standard input.

Submit the saved result with the [shared export sender](../http-intake/README.md#send-normalized-exports) in `--record-bundle` mode, or submit each write through MCP. Use `get_data_records` to find an existing entry by its `provenance.source_id` and `provenance.source_record_id`. Keep the original write arguments when retrying a failed submission. For a later fetch, compare `provenance.source_version` to the existing entry. Skip unchanged entries and correct changed entries with `update_record`, using the current record ID and revision. The entry keeps the original source URL, license, and available units.
