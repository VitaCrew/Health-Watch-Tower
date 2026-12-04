# Super Planet common contracts

This Rust crate contains the domain-neutral contracts and primitives used by the Super Planet MCP server.

- `database` initializes the shared PostgreSQL schema and applies series retention.
- `records` describes source and actor provenance, revisions, and idempotency.
- `series` validates sample values and bounds query windows.
- `state_machine` evaluates registered CEL policies. `state_journal` provides transactional replay and redaction primitives.
- `followups` and `policy` define follow-up requests, external identity, consent, and payload-free audit data.

Users register their schemas and rules on the server. External collectors validate upstream data and submit it through the common ingestion APIs.
