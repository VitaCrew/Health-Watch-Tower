<div align="center">

<img src="landing/public/homepage/assets/super-planet-logo.png" width="120" height="120" alt="Super Planet logo">

# Super Planet

### Life goes on. Your AI can catch up

Connect AI agents over MCP and send data from your own apps and devices over HTTP. Keep records, plans, and goals on a server you control.

**Made with ❤ by [VitaCrew](https://github.com/VitaCrew)**

[![GitHub Pages](https://github.com/VitaCrew/Super-Planet/actions/workflows/pages/pages-build-deployment/badge.svg?branch=gh-pages)](https://github.com/VitaCrew/Super-Planet/actions/workflows/pages/pages-build-deployment)
[![License: GPLv3](https://img.shields.io/badge/license-GPLv3-blue.svg)](LICENSE)

🚀 [Quick Start](#quick-start)&ensp;•&ensp;🌐 [Interactive Data Flow](https://vitacrew.github.io/Super-Planet/#demo)&ensp;•&ensp;📚 [Docs](https://vitacrew.github.io/Super-Planet/docs/)&ensp;•&ensp;🤝 [Contributing](#contributing)&ensp;•&ensp;[Glama](https://glama.ai/mcp/servers/VitaCrew/Super-Tower)

</div>

<a name="run-locally"></a>

<a name="quick-start"></a>

## 🚀 Quick Start

Run Super Planet locally with Docker Compose. The default stack starts the NGINX gateway, the Super Planet API, NATS JetStream, and PostgreSQL with TimescaleDB.

```sh
git clone https://github.com/VitaCrew/Super-Planet.git
cd Super-Planet
cp .env.example .env
```

Replace the database password and the two service bearers in `.env` with distinct secrets, then start the stack. See [Installation](#installation) for MCP authentication and remote access.

```sh
docker compose up --build --wait
curl --fail http://127.0.0.1:17842/healthz
```

<a name="connect-an-ai-agent"></a>

## 💡 Getting Started

Try the [first MCP record walkthrough](docs/first-record.md). It covers authorizing a client, writing a synthetic reading session, and checking that the same record comes back.

The health check confirms that the gateway is running. To work with personal records over MCP, first [configure identity, domain access, and client consent](services/watch-tower-api/openfga/README.md).

- [Connect an AI agent over MCP](docs/generic-event-ingestion.md#connect-an-ai-agent) and discover the registered data types it can use.
- [Register or claim a source](docs/generic-event-ingestion.md#connect-a-device-or-gateway), then send events or samples over HTTP. For another protocol or broker, [connect an external adapter](docs/generic-event-ingestion.md#connect-an-external-adapter).
- [Import a normalized file export](docs/generic-event-ingestion.md#submit-agent-normalized-source-records) or [set up a background collector](docs/generic-event-ingestion.md#connect-a-background-runtime).
- [Use Timetable](GLOSSARY.md#timetable) to connect plans with actual records and track recurring goals.
- [Define follow-up rules](docs/generic-state-machines.md) that react to new records and events.

## 🌍 Introduction

Super Planet is an open-source, self-hosted tracker for the data you log with AI and the data that comes from devices, apps, and files. It gives your AI clients access to a shared timeline of records, plans, and goals through MCP.

See how an agent can [link a completed workout to its plan](example/workout-plan-and-actual.md) or [track study time against a weekly goal](example/study-timetable.md). The [example library](example/README.md) uses fictional scenarios to show what an agent can read or write with the appropriate permissions.

---

## 🚀 Key Benefits

- **One timeline across your tools.** Read what you planned and what happened in the same view, even when different apps recorded them.
- **Collection between conversations.** Devices and authorized collectors can keep sending data after an AI session closes.
- **Progress you can act on.** Measure what counts toward a goal and queue a follow-up when a rule calls for one.
- **Control over access and retention.** Choose which clients can use each domain and how long its data is kept.

---

## ✨ Features

### 🔐 Identity & Access

- MCP access uses a linked OIDC identity, active client consent, and domain-level reader or writer relationships in OpenFGA.
- Source credentials bind a source to a subject, domain, and permitted event, record, and sample types. A short-lived, single-use claim code lets a device or collector obtain its token. Revoke the connection to block subsequent source requests.

### 🔌 Connectivity

- **MCP and HTTP uploads.** The Compose gateway forwards `/mcp` and source-authenticated uploads at `/ingest/v1/events` and `/ingest/v1/series` directly to the API.
- **Streams, queues, and device protocols.** External adapters map incoming messages to registered events or samples and send them over HTTP with the source credentials. [Connect an external adapter](docs/generic-event-ingestion.md#connect-an-external-adapter)
- **External collection.** External clients normalize provider data and submit it through the shared API. A managed source can write and reconcile its own records. [Source connections](docs/generic-event-ingestion.md#connect-a-background-runtime)
- **File imports.** Convert supported activity exports and reference catalogs into the shared record and sample formats, then submit them with their source identity and retry keys. [Import workflow](docs/generic-event-ingestion.md#submit-agent-normalized-source-records)

### 📦 Records & Data Types

- Domain-scoped JSON Schemas for events, revisioned records and their items, plans, and time-series samples. Preserve upstream identity and revisions when reconciling imported records.
- [Attach original files](docs/record-attachments.md) to a record revision and retrieve them with that record's current read permissions.
- Query records by ID or payload fields and samples by time range and source. Reuse stable request keys to retry event and sample batches.
- Apply per-type retention, erase records or subjects, and reapply an erasure manifest after restoring a backup. [Data and permissions](docs/data-and-permissions.md) · [Erasure and backup restore](docs/privacy-erasure-and-backup-restore.md)

### 🗓️ Plans & Goals

- One-off plans and occurrences generated from recurring actions, with actual records and events linked to their plans.
- Optional response windows and per-type plan requirements for linked records and events.
- Daily or weekly goals measured by counts, totals, check-ins, or plan completion.
- Record summaries with CEL filters, daily grouping, sums, and maxima.

### ⚙️ Processing & Automation

- CEL state machines evaluate events and record revisions. The journal supports replay and excludes expired or erased inputs along with state that depends on them.
- The record-rule queue retries transient database failures up to eight total attempts. Operators can inspect exhausted retries in processing alerts. [CEL state machines](docs/generic-state-machines.md#input-processing)
- Matching rules and unmet closed-period goals can queue follow-ups for registered roles. External Workflow workers claim and execute them, renew their leases, and acknowledge cancellation when needed. [Workflow delivery](docs/runtime.md#workflow-delivery)

### 🚀 Deployment & Operations

- The default Compose gateway listens on loopback port `17842`. Change it with `WATCH_TOWER_HOST_PORT` or put an HTTPS reverse proxy in front of it for remote access.
- JetStream durably queues validated events. The writer acknowledges delivery after the PostgreSQL transaction commits. Series batches commit in PostgreSQL during the request. [Runtime and test commands](docs/runtime.md)

---

## Installation

Use the [local startup guide](docs/runtime.md#local-startup) to configure `.env` before running Compose. Personal-record access also requires OIDC, OpenFGA, and an HTTPS endpoint for remote MCP clients. [Runtime configuration](docs/runtime.md) · [Authorization setup](services/watch-tower-api/openfga/README.md)

## Documentation

[Super Planet Docs](https://vitacrew.github.io/Super-Planet/docs/)

## Contributing

Report bugs and propose changes in [GitHub Issues](https://github.com/VitaCrew/Super-Planet/issues). Include reproduction steps and the intake path when a report concerns ingestion. If you tried the Quick Start, share your result using the [first setup feedback form](https://github.com/VitaCrew/Super-Planet/issues/new?template=first-setup.yml).

## License

Super Planet is licensed under the [GNU General Public License v3.0](LICENSE).
