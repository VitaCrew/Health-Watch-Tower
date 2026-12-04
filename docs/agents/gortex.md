# Gortex for Super Planet development

Gortex indexes the local checkout for source navigation. Install the `gortex` binary from the [official releases](https://github.com/zzet/gortex/releases). This setup was verified with v0.64.12 on Windows.

From the repository root, start the daemon if it is not already running and register the checkout:

```sh
gortex daemon start --detach
gortex track . --loading-wait 20s --wait
gortex query callers ingest_authorized_events --depth 1
```

Merge this block into the checkout's `.codex/config.toml`. If the binary is outside `PATH`, use its absolute path. On Windows, use forward slashes in the TOML path.

```toml
[mcp_servers.gortex]
command = "gortex"
args = ["mcp", "--tools", "nav"]
```

Run `codex mcp get gortex` from the checkout, then open a new Codex session in that directory. Use `gortex repos` to check the indexed revision. The `nav` preset exposes read-only code navigation tools.
