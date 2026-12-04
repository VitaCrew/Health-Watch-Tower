# Set up your first Super Planet alert

Start with a private test channel and send one synthetic record. Once you see the alert in that channel, point the same rule at a feed you are authorized to use.

The [browser demo](https://vitacrew.github.io/Super-Planet/#cta) lets you try a match and a non-match with sample data. This guide runs the rule on your own instance and delivers through a worker you configure.

## 1. Connect a source

[Start Super Planet and authorize a test identity](first-record.md#authorize-one-client). Reuse the `quickstart` domain and its writer, read consent, and write consent. Use an authorized MCP client to call `register_record_type`:

```json
{
  "domain_id": "quickstart",
  "kind": "marketplace.bike",
  "retention_seconds": 86400,
  "schema": {
    "type": "object",
    "properties": {
      "name": {"type": "string", "minLength": 1},
      "price_usd": {"type": "integer", "minimum": 0}
    },
    "required": ["name", "price_usd"],
    "additionalProperties": false
  }
}
```

For the test, your MCP client supplies the record. For a live feed, [register a scoped source and connect an external adapter](generic-event-ingestion.md#connect-an-external-adapter). Forward only the fields your rule needs and keep a stable upstream ID for each listing. The marketplace and free event examples use sample data. Live feeds need their own authorized adapter.

## 2. Publish one rule

Register a follow-up role, and grant it to the test recipient. Replace the identity values with the issuer, client ID, and subject you provisioned in step 1.

```sh
docker compose exec -T watch-tower-api watch-tower-api register-followup-role <<'JSON'
{"domain":"quickstart","role":"listing_alert_recipient","actor_identity":"quickstart-operator"}
JSON

docker compose exec -T watch-tower-api watch-tower-api grant-followup-role <<'JSON'
{
  "issuer":"https://identity.example.org/realms/super-planet",
  "client_id":"your-mcp-client",
  "external_subject":"your-test-user-sub",
  "domain":"quickstart",
  "role":"listing_alert_recipient",
  "actor_identity":"quickstart-operator"
}
JSON
```

Publish a rule that queues a follow-up only at or below $150. Use the record type returned by registration if it differs from the example.

```sh
docker compose exec -T watch-tower-api watch-tower-api publish-rule <<'JSON'
{
  "domain_id":"quickstart",
  "rule_id":"used-bike-budget",
  "version":"v1",
  "record_types":["marketplace.bike"],
  "actor":"quickstart-operator",
  "result_cel":"{'follow_up': data.price_usd <= 150 ? {'reason_code': 'bike_price_match', 'role': 'listing_alert_recipient', 'urgency': 'routine'} : null}"
}
JSON
```

## 3. Connect an alert destination

In your private agent runtime or workflow, choose one destination, such as a Slack test channel. Configure its delivery credentials and recipient mapping in that runtime. Keep the private Super Planet control bearer and delivery credentials in its secret store.

Use `claim_followups` with a stable worker ID. For this rule, route `bike_price_match` for the test recipient to the selected channel. Link the claimed request to the run with `bind_followup_workflow`; use its idempotency key to recognize retries. Check that the run remains valid before delivery. Send the message through your configured channel and call `finish_followup_workflow` when the run reaches a terminal state. See [workflow delivery and cancellation](runtime.md#workflow-delivery) for leases and acknowledgement.

## 4. Verify the first alert

From the authorized MCP client, call `write_data_record`. Replace the timestamp with the current UTC time.

```json
{
  "domain_id":"quickstart",
  "record_type":"marketplace.bike",
  "operation":"create_record",
  "request_key":"first-alert-bike-135",
  "occurred_at":"YYYY-MM-DDTHH:MM:SSZ",
  "payload":{"name":"Sample city bike","price_usd":135}
}
```

Check that the record is readable and that one matching message arrived in the channel. Submit a $210 listing under a different request key and confirm the rule queues no alert for it. If the record exists but the message is missing, check rule evaluation, worker claims, the recipient mapping, and the destination's delivery result in that order. See [runtime delivery diagnostics](runtime.md#workflow-delivery).

For free events, use a record schema with the event's price, registration status, and local start date. Have your adapter calculate whether that date is in the upcoming weekend for your timezone, then require zero price, open registration, and a matching weekend in the rule.
