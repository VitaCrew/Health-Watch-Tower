<p align="center">
  <img src="docs/assets/health-watch-tower-logo.png" width="120" height="120" alt="">
</p>

<h1 align="center">Health Watch Tower</h1>

<p align="center"><strong>An All-in-One Platform for Personal Healthcare</strong></p>

<p align="center">
  Run your own Health Watch Tower MCP server and connect the AI assistant you already use. View health records, check your plans, and log your progress in that same conversation.
</p>

<p align="center">
  <a href="#run-locally"><strong>Run Locally</strong></a> ·
  <a href="#connect-an-ai-agent"><strong>Connect an AI Agent</strong></a> ·
  <a href="https://health-watch-tower.gitbook.io/health-watch-tower-docs/data-catalog"><strong>Data Catalog</strong></a> ·
  <a href="#examples"><strong>Examples</strong></a> ·
  <a href="https://health-watch-tower.gitbook.io/health-watch-tower-docs"><strong>How It Works (GitBook)</strong></a>
</p>

## Overview

Health Watch Tower brings together personal health data, clinical records, and external data so AI can use them to help with everyday health management.

**Example** · Check your sleep and today's plan, then log your water intake in the same conversation.

> **You**　How did I sleep last night, and what's on my plan today? I just drank 500 mL of water. Log it and tell me how close I am to 2 L today.
>
> **AI**　Your tracker recorded 7 hours of sleep last night, and you have a workout planned today. I logged 500 mL of water, bringing your total to 1 L of your 2 L goal.

![How Health Watch Tower uses health data, from reading a workout plan and logging completed sets to comparing results and following up or requesting a review](docs/assets/health-watch-tower-overview-en.png)

## Quick Start

### Run Locally

You need Docker Compose and a separate checkout of the runtime source. Follow the [local environment setup](docs/local-setup.md#%ED%99%98%EA%B2%BD-%EC%84%A4%EC%A0%95), then start the stack from the source root in PowerShell.

```powershell
docker compose --env-file target/avatar-docker.env -f docker-compose.avatar-mvp.yml up -d
curl.exe -f http://127.0.0.1:17842/healthz
```

The Health Watch Tower API is ready when `/healthz` returns HTTP 200.

### Connect an AI Agent

The local **Watch Tower MCP** endpoint is `http://127.0.0.1:17842/mcp`. AI agents use it to read health plans, log completed activities, and view personal health records together in Timetable.

To access personal records, first configure [account links, consent, and OpenFGA relationships](docs/local-setup.md#%EA%B0%9C%EC%9D%B8-%EA%B8%B0%EB%A1%9D-%EC%A0%91%EA%B7%BC-%EA%B6%8C%ED%95%9C). Once today's workout plan is in place, ask the AI agent **“Show me today's workout plan”** to see the exercises and target sets and reps.

## Examples

| Example | What you can do |
| --- | --- |
| [Workout plan and completed sets](example/workout-plan-and-actual.md) | Load today's plan and use the workout log in the next check-in or send it to a trainer for review. |
| [Import past workouts](example/workout-csv-import.md) | Preview and import Strong or Hevy CSV exports, then check the imported records. |
| [Compare sleep records](example/sleep-review.md) | Compare sleep across date ranges and identify missing dates. |
| [Log meals and check nutrition](example/meal-and-nutrition.md) | Confirm and save a meal, check daily nutrition totals, and see how staff review works. |
| [Log water intake](example/water-intake.md) | Record how much water you drank and total today's entries. |
| [Confirm medication intake](example/medication-confirmation.md) | View scheduled medication and record your response. |
| [Review wearable activity](example/wearable-activity.md) | Review step counts and workout sessions from connected devices. |
| [Update personal health state and follow up](example/health-state-follow-up.md) | See how a new record updates HSM and leads to a check-in or review. |
| [Check in after a fall event](example/fall-event-follow-up.md) | Target scenario for checking on a user after a connected device reports a suspected fall. |
| [Check in using multiple signals](example/combined-signal-check-in.md) | Target scenario for using sleep and workout records together to prompt a check-in about the next plan. |
| [AI access and consent revocation](example/ai-access-and-consent.md) | See how read and write permissions affect the outcome of requests. |
