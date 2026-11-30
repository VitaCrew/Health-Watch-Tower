<div align="center">

<img src="docs/assets/health-watch-tower-logo.png" width="120" height="120" alt="Watch Tower logo">

# Watch Tower

**A self-hosted tracker for personal data, plans, and habits, with a shared MCP server for AI agents.**

[![License: GPLv3](https://img.shields.io/badge/license-GPLv3-blue.svg)](LICENSE)

<p align="center">
  Run your own Watch Tower MCP server and connect the AI assistant you already use. View health records, check your plans, and log your progress in that same conversation.
</p>

<p align="center">
  <a href="#quick-start"><strong>Quick Start</strong></a> ·
  <a href="#connect-an-ai-agent"><strong>Connect an AI Agent</strong></a> ·
  <a href="gitbook/data-catalog.md"><strong>Data Catalog</strong></a> ·
  <a href="#examples"><strong>Examples</strong></a> ·
  <a href="https://vitacrew.github.io/Health-Watch-Tower/#overview"><strong>Watch Tower Docs</strong></a>
</p>

[Features](#features) · [Architecture](#architecture) · [Documentation](#documentation) · [Issues](https://github.com/VitaCrew/Health-Watch-Tower/issues)

</div>

Watch Tower brings together personal health data, clinical records, and external data so AI can use them to help with everyday health management.

**Example** · Check your sleep and today's plan, then log your water intake in the same conversation.

> **You**　How did I sleep last night, and what's on my plan today? I just drank 500 mL of water. Log it and tell me how close I am to 2 L today.
>
> **AI**　Your tracker recorded 7 hours of sleep last night, and you have a workout planned today. I logged 500 mL of water, bringing your total to 1 L of your 2 L goal.

![How Watch Tower uses health data, from reading a workout plan and logging completed sets to comparing results and following up or requesting a review](docs/assets/health-watch-tower-overview-en.png)

## Quick Start

With Docker Compose available, clone the repository and create a local environment file.

```sh
git clone https://github.com/VitaCrew/Health-Watch-Tower.git
cd Health-Watch-Tower
cp .env.example .env
```

Set the local secrets in `.env` before starting Compose. [Runtime setup](docs/runtime.md#local-startup)

```sh
docker compose up --build --wait
curl --fail http://127.0.0.1:17842/healthz
```

The Watch Tower API is ready when `/healthz` returns HTTP 200.

## Getting Started

### Connect an AI Agent

1. Configure your OIDC provider, OpenFGA store, and HTTPS reverse proxy. Register the client's OAuth callback, allowlist its client ID in `WATCH_TOWER_OIDC_CLIENT_IDS`, and set `WATCH_TOWER_PUBLIC_URL` to the HTTPS origin. The proxy forwards to the local gateway on port `17842`. [Runtime setup](docs/runtime.md) · [Authorization model](services/watch-tower-api/openfga/README.md)
2. Link the authenticated identity to a Watch Tower subject. Grant `records.read` consent and a reader or writer relationship to read personal records. Grant `records.write` consent and a writer relationship to write them.
3. Add the reachable `/mcp` endpoint as a custom server, for example `https://health.example.com/mcp`. Sign in with OAuth, then use `list_data_types` to discover schemas and `get_data_timetable` to read the timeline. [MCP usage](docs/generic-event-ingestion.md#connect-an-ai-agent)

ChatGPT, Claude, Gemini CLI, and Gemini Enterprise document custom MCP setup. Watch Tower sign-in and tool calls in those clients remain unverified. [ChatGPT](https://help.openai.com/en/articles/12584461-connecting-custom-mcp-servers-in-chatgpt) · [Claude](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp) · [Gemini CLI](https://geminicli.com/docs/tools/mcp-server/) · [Gemini Enterprise](https://docs.cloud.google.com/gemini/enterprise/docs/connectors/custom-mcp-server/set-up-custom-mcp-server)

### Connect Devices and External Sources

An authorized AI agent can start a source connection over MCP and choose which registered data types the source can submit. A device, gateway, or background runtime claims that connection over HTTP and can keep syncing while the AI client is offline. Devices that already send the registered format can submit it directly over HTTP. [Background connection setup](docs/generic-event-ingestion.md#connect-a-background-runtime)

One optional Bento service handles MQTT, incoming webhooks, and scheduled API requests in the same Compose deployment. The `mqtt-scoped` profile uses Mosquitto to accept events and series samples with per-source broker credentials. The `mqtt` profile accepts events using one source credential. The `sync` profile polls Hevy and Liftosaur and writes workouts and sets as registered Watch Tower records and items. It also receives signed Hevy workout notifications when a signing secret is configured. [MQTT setup](docs/generic-event-ingestion.md#mqtt-devices-through-mosquitto-and-bento) · [Hevy setup](docs/generic-event-ingestion.md#sync-hevy-with-bento) · [Liftosaur setup](docs/generic-event-ingestion.md#sync-liftosaur-with-bento)

## Overview

Watch Tower gives AI agents and external sources a shared place to track what someone planned, what they did, and how they are progressing toward a goal. You can ask an assistant to show today's workout, log the sets you completed, and check your weekly target in the same conversation. Study sessions use the same record, plan, and habit tools with a different domain and schema.

## Features

### Identity and Access

- Link OIDC identities to subjects and apply per-client consent and OpenFGA relationships for each domain.
- Set retention by data type and erase individual records by subject, domain, and record ID.

### Data Types and Ingestion

- Register JSON Schemas for events, revisioned records, and sample series. Each event keeps the schema version it was validated against.
- Submit events and samples via MCP, HTTP, or the optional MQTT bridge. Read time-series samples by range and source, and retry writes using stable keys.

### Records, Plans, and Goals

- Create, correct, and query records by ID or payload fields. Filter summaries with CEL, count records or linked items, calculate sums or maxima, and group by day in a chosen time zone.
- Use Timetable to read records, events, plans, and habit progress together. Link actual records or events to one-off plans or to occurrences generated from recurring actions.
- Track daily or weekly goals with counts, totals, check-ins, or plan completion. Use CEL to filter which records and events count toward a goal.

### Rules and Follow-ups

- Evaluate registered CEL state transitions as records or events arrive. Matching transitions and closed-period goal evaluations can queue a follow-up for a registered role.
- A connected Workflow worker delivers queued follow-ups. The agent or worker schedules periodic checks. [CEL state machines](docs/generic-state-machines.md)

## Architecture

```mermaid
flowchart LR
    Agent[AI agent] <-->|MCP| API[Watch Tower API]
    Source[Device or collector] -->|HTTP| API
    Source -->|MQTT| Broker[Mosquitto]
    Broker --> Bento[Bento]
    Provider[External API] -->|Webhook| Bento
    Bento -->|Scheduled HTTP requests| Provider
    Bento -->|Source-authenticated HTTP| API
    API -->|Authorization| FGA[OpenFGA]
    API <-->|Records, series, and queries| DB["PostgreSQL with TimescaleDB"]
    API -->|Validated events| Queue[NATS JetStream]
    Queue -->|Event writer| DB
    API -->|Queued follow-ups| Worker[Workflow worker]
```

JetStream buffers validated events, and the writer acknowledges each message after its database transaction commits. Bento runs with the optional ingestion profiles. OIDC and OpenFGA are configured separately for personal-record access. [Runtime and deployment](docs/runtime.md) · [Event ingestion and storage](docs/generic-event-ingestion.md#storage-and-growth)

## Documentation

- [How it works](gitbook/README.md) and [data catalog](gitbook/data-catalog.md)
- [Runtime, deployment, and test commands](docs/runtime.md)
- [Event ingestion, source credentials, and retention](docs/generic-event-ingestion.md)
- [CEL state machines](docs/generic-state-machines.md) and [Timetable terminology](GLOSSARY.md)
- [Data and permissions](gitbook/data-and-permissions.md) and [erasure and backup restore](docs/privacy-erasure-and-backup-restore.md)

## Contributing

Report bugs and propose changes in [GitHub Issues](https://github.com/VitaCrew/Health-Watch-Tower/issues). Include reproduction steps and the intake path when a report concerns ingestion.

## License

Watch Tower is licensed under the [GNU General Public License v3.0](LICENSE).
