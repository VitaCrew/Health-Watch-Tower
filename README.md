<div align="center">

<img src="docs/assets/super-tower-logo.png" width="120" height="120" alt="Super Tower logo">

# Super Tower

### Data from AI and beyond. One tracker.

**Made with ❤ by [VitaCrew](https://github.com/VitaCrew)**

[![GitHub Pages](https://github.com/VitaCrew/Super-Tower/actions/workflows/pages/pages-build-deployment/badge.svg?branch=gh-pages)](https://github.com/VitaCrew/Super-Tower/actions/workflows/pages/pages-build-deployment)
[![License: GPLv3](https://img.shields.io/badge/license-GPLv3-blue.svg)](LICENSE)

💡 [Get Started](#-quick-start)&ensp;•&ensp;📚 [Documentation](#documentation)&ensp;•&ensp;🤝 [Contributing](#contributing)&ensp;•&ensp;💬 [Issues](https://github.com/VitaCrew/Super-Tower/issues)

</div>

<a name="run-locally"></a>

<a name="quick-start"></a>

## 🚀 Quick Start

Run Super Tower locally with Docker Compose.

```sh
git clone https://github.com/VitaCrew/Super-Tower.git
cd Super-Tower
cp .env.example .env
```

Complete the [installation settings](#installation), then start the stack.

```sh
docker compose up --build --wait
curl --fail http://127.0.0.1:17842/healthz
```

<a name="connect-an-ai-agent"></a>

## 💡 Getting Started

Once the server is running, use the guides below to connect your first client and start tracking data.

- [Connect an AI agent over MCP](docs/generic-event-ingestion.md#connect-an-ai-agent) and discover the registered data types it can use.
- [Set up identity, consent, and access](services/watch-tower-api/openfga/README.md) for each client and domain.
- [Connect a device or collector](docs/generic-event-ingestion.md#connect-a-background-runtime) to send data over HTTP or [MQTT](docs/generic-event-ingestion.md#mqtt-devices-through-mosquitto-and-bento).
- [Use Timetable](GLOSSARY.md#timetable) to connect plans with actual records and track recurring goals.
- [Define follow-up rules](docs/generic-state-machines.md) that react to new records and events.

## 🌍 Introduction

Super Tower is an open-source, self-hosted tracker for the data you log with AI and the data that comes from devices, apps, and files. It gives your AI clients access to a shared timeline of records, plans, and goals through MCP.

Use Super Tower to record a workout set, compare your sleep across weeks, or track how much time you spend studying. Each domain defines its own data types and shares the same tools for recording activity, planning what comes next, and measuring progress.

---

## 🚀 Key Benefits

- **One timeline across your tools.** Read what you planned and what happened in the same view, even when different apps recorded them.
- **Collection between conversations.** Devices and authorized collectors can keep sending data after an AI session closes.
- **Progress you can act on.** Measure what counts toward a goal and queue a follow-up when a rule calls for one.
- **Control over access and retention.** Choose which clients can use each domain and how long its data is kept.

---

## ✨ Features

### 🔐 Identity & Access

- OIDC identity links, per-client consent, and domain-level reader and writer relationships via OpenFGA.
- Source credentials scoped to registered event, record, and sample types.

### 🔌 Connectivity

- A shared `/mcp` endpoint for AI agents and source-authenticated HTTP intake at `/ingest/v1/events` and `/ingest/v1/series`.
- Optional MQTT intake through Mosquitto and Bento. In the `mqtt-scoped` profile, request `"mqtt": true` when setting up a source to receive broker credentials and allowed publish topics with the source token. Bento forwards messages to the same HTTP intake. [MQTT setup](docs/generic-event-ingestion.md#mqtt-devices-through-mosquitto-and-bento)
- Optional Bento pipelines for scheduled external API polling and signed webhooks, with normalized records written through the managed source API. [Source connections](docs/generic-event-ingestion.md#connect-a-background-runtime)

### 📦 Records & Data Types

- Registered JSON Schemas for events, revisioned records, and time-series samples.
- Record queries by ID or payload fields, sample queries by time range and source, and idempotent retries using stable keys.
- Per-type retention and individual record erasure. [Data and permissions](gitbook/data-and-permissions.md) · [Erasure and backup restore](docs/privacy-erasure-and-backup-restore.md)

### 🗓️ Plans & Goals

- One-off plans and occurrences generated from recurring actions, with actual records and events linked to their plans.
- Daily or weekly goals measured by counts, totals, check-ins, or plan completion.
- Record summaries with CEL filters, daily grouping, sums, and maxima.

### ⚙️ Processing & Automation

- CEL state transitions that evaluate events and record changes.
- Follow-ups queued for registered roles when a transition matches or a closed goal period falls short. A connected Workflow worker delivers them.

### 🚀 Deployment & Operations

- Docker Compose for self-hosting, with optional profiles for MQTT intake and provider sync.
- Durable event intake through NATS JetStream and time-series storage in PostgreSQL with TimescaleDB.

---

## Installation

Use the [local startup guide](docs/runtime.md#local-startup) to configure `.env` before running Compose. Personal-record access also requires OIDC, OpenFGA, and an HTTPS endpoint for remote MCP clients. [Runtime configuration](docs/runtime.md) · [Authorization setup](services/watch-tower-api/openfga/README.md)

## Documentation

- [How it works](gitbook/README.md)
- [Runtime, deployment, and test commands](docs/runtime.md)
- [Event ingestion, source credentials, and retention](docs/generic-event-ingestion.md)
- [CEL state machines](docs/generic-state-machines.md) and [Timetable terminology](GLOSSARY.md)
- [Data and permissions](gitbook/data-and-permissions.md) and [erasure and backup restore](docs/privacy-erasure-and-backup-restore.md)

## Contributing

Report bugs and propose changes in [GitHub Issues](https://github.com/VitaCrew/Super-Tower/issues). Include reproduction steps and the intake path when a report concerns ingestion.

## License

Super Tower is licensed under the [GNU General Public License v3.0](LICENSE).
