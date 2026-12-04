# Write and read your first MCP record

This walkthrough stores a fictional 20-minute reading session. Use an empty development instance and a test identity. [Watch the 35-second demo](https://vitacrew.github.io/Super-Planet/demo/first-record.mp4).

## Start the server

Follow the [Docker Compose Quick Start](../README.md#quick-start) and check that `/healthz` returns HTTP 200.

## Authorize one client

Use **Super Planet** as the display label for a new connection. If you already connected this server, use the same URL, client ID, and authorization. If the client offers a separate display label, you can update that label in its settings.

Use an OIDC provider and [import the OpenFGA model](../services/watch-tower-api/openfga/README.md). Set the issuer, audience, JWKS URL, client ID, public URL, and OpenFGA settings listed in [`.env.example`](../.env.example). The standard Compose deployment requires HTTPS for the OIDC issuer, JWKS URL, and public URL. Use an HTTPS OpenFGA endpoint or a private Compose service named `openfga`. Apply the changed environment with `docker compose up -d --wait`.

Link the test user's identity. Replace the issuer, client ID, and subject with the values for your test user. The subject is the `sub` claim issued by the identity provider.

```sh
docker compose exec -T watch-tower-api watch-tower-api provision-person <<'JSON'
{
  "operation_id": "quickstart-identity",
  "issuer": "https://identity.example.org/realms/super-planet",
  "client_id": "your-mcp-client",
  "external_subject": "your-test-user-sub",
  "subject_id": "quickstart-user",
  "timezone": "UTC",
  "consent_scopes": ["quickstart.read", "quickstart.write"],
  "granted_by_identity": "quickstart-operator"
}
JSON

docker compose exec -T watch-tower-api watch-tower-api grant-role <<'JSON'
{
  "issuer": "https://identity.example.org/realms/super-planet",
  "client_id": "your-mcp-client",
  "external_subject": "your-test-user-sub",
  "domain": "quickstart",
  "role": "writer",
  "actor_identity": "quickstart-operator"
}
JSON
```

Connect to your HTTPS endpoint at `/mcp` with the authorized client. The access token must carry both `records.read` and `records.write` scopes. A scoped client can call tools for the `quickstart` domain once the identity, consent, and relationship are in place.

## Register, write, and read

Call `register_record_type` with these arguments. An empty instance starts without a schema for this record.

```json
{
  "domain_id": "quickstart",
  "kind": "reading.session",
  "unit": "minutes",
  "retention_seconds": 86400,
  "schema": {
    "type": "object",
    "properties": {"minutes": {"type": "integer", "minimum": 1}},
    "required": ["minutes"],
    "additionalProperties": false
  }
}
```

Call `write_data_record`. Use the returned `record_type` and replace the timestamp with the current UTC time. Save the ID from the response.

```json
{
  "domain_id": "quickstart",
  "record_type": "reading.session",
  "operation": "create_record",
  "request_key": "first-reading-session",
  "occurred_at": "YYYY-MM-DDTHH:MM:SSZ",
  "payload": {"minutes": 20}
}
```

Call `get_data_records` with the same type and the returned record ID.

```json
{
  "domain_id": "quickstart",
  "record_type": "reading.session",
  "record_id": "replace-with-the-saved-id"
}
```

The tutorial succeeds when the read contains the same ID and a payload of `{"minutes": 20}`. The sample expires after one day.

For an authentication error, check the issuer, audience, and client ID. For denied tool calls, check both the OAuth scopes and the separate domain consent and relationship. If tools are missing on a new instance, register the type and refresh the tool list.

Report the last successful step in [GitHub Issues](https://github.com/VitaCrew/Super-Planet/issues/new?template=first-setup.yml).
