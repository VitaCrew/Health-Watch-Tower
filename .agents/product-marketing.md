# Product Marketing Context

Document version v1

Updated 2026-12-01

## Product

Super Planet is an open-source, self-hosted data tracker for AI agents, apps, and devices. Agents work with records, plans, and goals over MCP. Devices and external collectors can send authorized events and samples over HTTP. Operators register data types and set domain access, consent, and retention.

The source is available under GPL-3.0. The first adoption path is Docker Compose on infrastructure the operator controls.

## Audience

The first audience is developers who run MCP-capable agents and can operate Docker Compose. They want to give an agent access to durable data across sessions and connect an external collector to the same system. The workout-plan and study-time examples show how to link a record to a plan or measure progress toward a goal.

Alternatives to evaluate in user interviews include maintaining a database and integration code, using a single-purpose tracker, or keeping manual logs. Treat audience pain points and switching costs as hypotheses until testers describe them.

## Message and proof

- Lead with self-hosting, MCP, and HTTP. Name what each connection can do.
- Use concrete records, plans, and goals in examples. Describe the data-flow visualization as an interactive walkthrough.
- Explain that personal-record access requires identity setup, domain permission, and client consent.
- The repository, license, source documentation, and scenario walkthroughs provide the initial proof. Track external client and real-device verification in [issue 15](https://github.com/VitaCrew/Super-Planet/issues/15).
- Use direct implementation language for developer docs and one concrete example in an announcement. Customer quotes and outcome metrics are still to be collected.

## First adoption goal

Guide visitors to the [Quick Start](../README.md#quick-start). Ask testers to share whether the gateway started, whether their authorized MCP client connected, and whether they could write and read a sample record. Count distinct successful setups and record the step where each blocked attempt stopped.

## Learnings

Add dated observations after testers report their setup experience.

## Changelog

- 2026-12-01. Drafted the initial positioning, audience, proof points, and adoption goal from the repository and published site.
