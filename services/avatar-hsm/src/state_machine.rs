//! Deterministic HSM state reducer and PostgreSQL journal boundary.
//! Payloads are normalized facts or opaque source references, never credentials
//! or raw provider documents. Append, projection, snapshots, and outbox commit
//! in the caller's transaction.

use anyhow::{bail, Context, Result};
use ring::digest::{digest, SHA256};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_postgres::Transaction;

pub const REDUCER_VERSION: i32 = 6;
const SNAPSHOT_INTERVAL: i64 = 100;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StateEvent {
    pub event_id: String,
    pub event_type: String,
    pub event_version: i32,
    pub actor_id: String,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
    pub source_ref: Option<String>,
    pub correlation_id: Option<String>,
    pub causation_id: Option<String>,
    pub consent_version: Option<String>,
    pub rule_version: Option<String>,
    pub payload: Value,
}

/// Pure versioned transition shared by live writes and historical replay.
pub fn reduce(mut state: Value, sequence: i64, event: &StateEvent) -> Result<Value> {
    if sequence <= 0 || event.event_version != 1 {
        bail!("unsupported HSM event sequence or version");
    }
    if !matches!(
        event.event_type.as_str(),
        "medication_response_confirmed"
            | "acute_signal_evaluated"
            | "normalized_observation_batch_committed"
            | "confirmed_diary_fact_recorded"
            | "fitness_record_changed"
            | "completed_sleep_session_recorded"
            | "personal_health_record_changed"
            | "wearable_series_summary_changed"
            | "clinical_record_committed"
            | "rule_decision_recorded"
            | "rule_decision_redacted"
            | "personal_health_record_redacted"
            | "diary_entry_redacted"
            | "sleep_session_redacted"
            | "fitness_record_redacted"
    ) {
        bail!("unsupported HSM state event type");
    }
    let root = state
        .as_object_mut()
        .context("HSM state must be an object")?;
    let streams = root.entry("streams").or_insert_with(|| json!({}));
    let streams = streams
        .as_object_mut()
        .context("HSM streams must be an object")?;
    streams.insert(
        event.event_type.clone(),
        json!({
            "sequence": sequence,
            "event_id": event.event_id,
            "occurred_at": event.occurred_at,
            "source_ref": event.source_ref,
            "rule_version": event.rule_version,
            "fact": event.payload,
        }),
    );
    if event.event_type == "confirmed_diary_fact_recorded"
        || event.event_type == "fitness_record_changed"
        || event.event_type == "personal_health_record_changed"
    {
        let source_ref = event
            .source_ref
            .as_deref()
            .context("record state event requires a source reference")?;
        let (collection, record_id) = if let Some(id) = source_ref.strip_prefix("health-record:") {
            ("personal_health_records", id)
        } else if let Some(id) = source_ref.strip_prefix("diary-entry:") {
            ("diary_records", id)
        } else if let Some(id) = source_ref.strip_prefix("fitness-set:") {
            ("fitness_records", id)
        } else {
            bail!("unsupported record state reference")
        };
        let records = root.entry(collection).or_insert_with(|| json!({}));
        let records = records
            .as_object_mut()
            .context("HSM record projection must be an object")?;
        let revision = event.payload["revision"]
            .as_i64()
            .context("record state event requires a revision")?;
        let current_revision = records
            .get(record_id)
            .and_then(|record| record["revision"].as_i64())
            .unwrap_or_default();
        if revision > current_revision {
            let record_kind = event
                .payload
                .get("record_type")
                .or_else(|| event.payload.get("kind"));
            records.insert(
                record_id.to_owned(),
                json!({
                    "revision": revision,
                    "deleted": event.payload["deleted"].as_bool().unwrap_or(false),
                    "kind": record_kind,
                    "fact": event.payload["fact"],
                    "occurred_at": event.occurred_at,
                    "source_ref": source_ref,
                    "event_id": event.event_id,
                    "sequence": sequence,
                }),
            );
            let decisions = root.entry("rule_decisions").or_insert_with(|| json!({}));
            let decisions = decisions
                .as_object_mut()
                .context("HSM rule decisions must be an object")?;
            for decision in decisions.values_mut() {
                if decision["input_record_ref"].as_str() == Some(source_ref)
                    && decision["status"].as_str() == Some("active")
                    && decision["input_revision"].as_i64().unwrap_or_default() < revision
                {
                    decision["status"] = json!("superseded");
                    decision["superseded_by_revision"] = json!(revision);
                    decision["superseded_at_sequence"] = json!(sequence);
                }
            }
        }
    }
    if event.event_type == "rule_decision_recorded" {
        let decision_id = event
            .source_ref
            .as_deref()
            .and_then(|reference| reference.strip_prefix("rule-decision:"))
            .context("rule decision event requires a decision source reference")?;
        let input_record_ref = event.payload["input_record_ref"]
            .as_str()
            .context("rule decision event requires its source record reference")?;
        let input_revision = event.payload["input_revision"]
            .as_i64()
            .filter(|revision| *revision > 0)
            .context("rule decision event requires a positive input revision")?;
        let current = root["personal_health_records"]
            .as_object()
            .and_then(|records| {
                input_record_ref
                    .strip_prefix("health-record:")
                    .and_then(|record_id| records.get(record_id))
            });
        let current_revision = current
            .and_then(|record| record["revision"].as_i64())
            .unwrap_or_default();
        let status = if current_revision == input_revision
            && !current.is_some_and(|record| record["deleted"].as_bool().unwrap_or(false))
        {
            "active"
        } else {
            "superseded"
        };
        let decisions = root.entry("rule_decisions").or_insert_with(|| json!({}));
        let decisions = decisions
            .as_object_mut()
            .context("HSM rule decisions must be an object")?;
        if status == "active" {
            let rule_id = event.payload["rule_id"].as_str().unwrap_or_default();
            for decision in decisions.values_mut() {
                if decision["input_record_ref"].as_str() == Some(input_record_ref)
                    && decision["rule_id"].as_str() == Some(rule_id)
                    && decision["status"].as_str() == Some("active")
                {
                    decision["status"] = json!("superseded");
                    decision["superseded_by_decision_id"] = json!(decision_id);
                    decision["superseded_by_rule_version"] = json!(event.rule_version);
                    decision["superseded_at_sequence"] = json!(sequence);
                }
            }
        }
        decisions.insert(
            decision_id.to_owned(),
            json!({
                "sequence":sequence,
                "event_id":event.event_id,
                "rule_id":event.payload["rule_id"],
                "rule_version":event.rule_version,
                "model_sha256":event.payload["model_sha256"],
                "engine_version":event.payload["engine_version"],
                "input_record_ref":input_record_ref,
                "input_revision":input_revision,
                "input_sha256":event.payload["input_sha256"],
                "result":event.payload["result"],
                "status":status,
                "superseded_by_revision":(status == "superseded").then_some(current_revision),
            }),
        );
    }
    if event.event_type == "clinical_record_committed" {
        let reference = event.payload["record_ref"]
            .as_str()
            .context("clinical state event requires a record reference")?;
        let records = root.entry("clinical_records").or_insert_with(|| json!({}));
        let records = records
            .as_object_mut()
            .context("HSM clinical_records projection must be an object")?;
        if let Some(previous_ref) = event.payload["supersedes_record_ref"].as_str() {
            if let Some(previous) = records.get_mut(previous_ref) {
                previous["superseded_by"] = json!(reference);
                previous["superseded_at_sequence"] = json!(sequence);
            }
        }
        records.insert(
            reference.to_owned(),
            json!({
                "sequence": sequence,
                "event_id": event.event_id,
                "record_type": event.payload["record_type"],
                "clinical_status": event.payload["clinical_status"],
                "code": event.payload["code"],
                "display": event.payload["display"],
                "occurred_at": event.payload["occurred_at"],
                "source_ref": event.source_ref,
            }),
        );
    }
    if event.event_type == "wearable_series_summary_changed" {
        let source_ref = event
            .source_ref
            .as_deref()
            .context("wearable series event requires a source reference")?;
        let summaries = root
            .entry("wearable_series_summaries")
            .or_insert_with(|| json!({}));
        let summaries = summaries
            .as_object_mut()
            .context("wearable series projection must be an object")?;
        let revision = event.payload["revision"]
            .as_i64()
            .context("wearable series event requires a revision")?;
        let current_revision = summaries
            .get(source_ref)
            .and_then(|entry| entry["revision"].as_i64())
            .unwrap_or_default();
        if revision > current_revision {
            summaries.insert(
                source_ref.to_owned(),
                json!({
                    "revision":revision,
                    "deleted":event.payload["deleted"].as_bool().unwrap_or(false),
                    "fact":event.payload["fact"],
                    "occurred_at":event.occurred_at,
                    "event_id":event.event_id,
                    "sequence":sequence,
                }),
            );
        }
    }
    root.insert("sequence".into(), json!(sequence));
    root.insert("reducer_version".into(), json!(REDUCER_VERSION));
    Ok(state)
}

pub async fn append_personal_record_change(
    tx: &Transaction<'_>,
    subject_id: &str,
    record_id: &str,
    record_type: &str,
    revision: i64,
    deleted: bool,
    fact: Value,
    occurred_at: chrono::DateTime<chrono::Utc>,
    actor_id: &str,
) -> Result<i64> {
    append(
        tx,
        subject_id,
        &StateEvent {
            event_id: format!("health-record:{record_id}:{revision}"),
            event_type: "personal_health_record_changed".into(),
            event_version: 1,
            actor_id: actor_id.to_owned(),
            occurred_at,
            source_ref: Some(format!("health-record:{record_id}")),
            correlation_id: Some(record_id.to_owned()),
            causation_id: (revision > 1)
                .then(|| format!("health-record:{record_id}:{}", revision - 1)),
            consent_version: None,
            rule_version: None,
            payload: json!({
                "record_type":record_type,
                "revision":revision,
                "supersedes_revision":(revision > 1).then_some(revision - 1),
                "deleted":deleted,
                "fact":fact
            }),
        },
        None,
    )
    .await
}

/// Journal a rule decision against the exact record revision it evaluated.
/// The HSM reducer makes late decisions for superseded revisions inactive.
pub async fn append_rule_decision(
    tx: &Transaction<'_>,
    subject_id: &str,
    decision_id: &str,
    rule_id: &str,
    rule_version: &str,
    model_sha256: &str,
    engine_version: &str,
    record_id: &str,
    input_revision: i64,
    input_sha256: &str,
    result: Value,
    occurred_at: chrono::DateTime<chrono::Utc>,
) -> Result<i64> {
    anyhow::ensure!(
        !subject_id.trim().is_empty()
            && !decision_id.trim().is_empty()
            && !rule_id.trim().is_empty()
            && !rule_version.trim().is_empty()
            && model_sha256.len() == 64
            && model_sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
            && !engine_version.trim().is_empty()
            && !record_id.trim().is_empty()
            && input_revision > 0
            && input_sha256.len() == 64
            && input_sha256.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid rule decision provenance"
    );
    let event = StateEvent {
        event_id: format!("rule-decision:{decision_id}"),
        event_type: "rule_decision_recorded".into(),
        event_version: 1,
        actor_id: "service:watch-tower-rule-evaluator".into(),
        occurred_at,
        source_ref: Some(format!("rule-decision:{decision_id}")),
        correlation_id: Some(decision_id.to_owned()),
        causation_id: Some(format!("health-record:{record_id}:{input_revision}")),
        consent_version: None,
        rule_version: Some(rule_version.to_owned()),
        payload: json!({
            "rule_id":rule_id,
            "model_sha256":model_sha256.to_ascii_lowercase(),
            "engine_version":engine_version,
            "input_record_ref":format!("health-record:{record_id}"),
            "input_revision":input_revision,
            "input_sha256":input_sha256.to_ascii_lowercase(),
            "result":result,
        }),
    };
    append(tx, subject_id, &event, None).await
}

/// Append with optional optimistic sequence check and per-subject row locking.
pub async fn append(
    tx: &Transaction<'_>,
    subject_id: &str,
    event: &StateEvent,
    expected_sequence: Option<i64>,
) -> Result<i64> {
    tx.execute(
        "INSERT INTO avatar_hsm.state_current(subject_id) VALUES($1) ON CONFLICT DO NOTHING",
        &[&subject_id],
    )
    .await?;
    let current = tx
        .query_one(
            "SELECT sequence,state,reducer_version FROM avatar_hsm.state_current WHERE subject_id=$1 FOR UPDATE",
            &[&subject_id],
        )
        .await?;
    if current.get::<_, i32>(2) != REDUCER_VERSION {
        replay(tx, subject_id).await?;
    }
    let current = tx
        .query_one(
            "SELECT sequence,state FROM avatar_hsm.state_current WHERE subject_id=$1 FOR UPDATE",
            &[&subject_id],
        )
        .await?;
    let previous: i64 = current.get(0);
    let state: Value = current.get(1);
    if let Some(row) = tx.query_opt(
        "SELECT sequence,event_type,event_version,actor_id,occurred_at,source_ref,correlation_id,
                causation_id,consent_version,rule_version,payload
         FROM avatar_hsm.state_event WHERE subject_id=$1 AND event_id=$2",
        &[&subject_id, &event.event_id]).await? {
        let same = row.get::<_, String>(1) == event.event_type
            && row.get::<_, i32>(2) == event.event_version
            && row.get::<_, String>(3) == event.actor_id
            && row.get::<_, chrono::DateTime<chrono::Utc>>(4) == event.occurred_at
            && row.get::<_, Option<String>>(5) == event.source_ref
            && row.get::<_, Option<String>>(6) == event.correlation_id
            && row.get::<_, Option<String>>(7) == event.causation_id
            && row.get::<_, Option<String>>(8) == event.consent_version
            && row.get::<_, Option<String>>(9) == event.rule_version
            && row.get::<_, Value>(10) == event.payload;
        if !same { bail!("HSM event ID was reused with different content"); }
        return Ok(row.get(0));
    }
    if let Some(expected) = expected_sequence {
        if expected != previous {
            bail!("HSM state sequence conflict: expected {expected}, found {previous}");
        }
    }
    let sequence = previous + 1;
    let next = reduce(state, sequence, event)?;
    let state_hash = hash(&next)?;
    tx.execute(
        "INSERT INTO avatar_hsm.state_event
         (subject_id,sequence,event_id,event_type,event_version,actor_id,occurred_at,source_ref,
          correlation_id,causation_id,consent_version,rule_version,payload)
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
        &[
            &subject_id,
            &sequence,
            &event.event_id,
            &event.event_type,
            &event.event_version,
            &event.actor_id,
            &event.occurred_at,
            &event.source_ref,
            &event.correlation_id,
            &event.causation_id,
            &event.consent_version,
            &event.rule_version,
            &event.payload,
        ],
    )
    .await?;
    tx.execute(
        "UPDATE avatar_hsm.state_current SET sequence=$2,state=$3,state_sha256=$4,
         reducer_version=$5,updated_at=now() WHERE subject_id=$1",
        &[&subject_id, &sequence, &next, &state_hash, &REDUCER_VERSION],
    )
    .await?;
    if sequence % SNAPSHOT_INTERVAL == 0 {
        tx.execute("INSERT INTO avatar_hsm.state_snapshot(subject_id,sequence,state,state_sha256,reducer_version)
                    VALUES($1,$2,$3,$4,$5)",
                   &[&subject_id, &sequence, &next, &state_hash, &REDUCER_VERSION]).await?;
    }
    tx.execute(
        "INSERT INTO avatar_hsm.state_outbox(subject_id,sequence,event_id) VALUES($1,$2,$3)",
        &[&subject_id, &sequence, &event.event_id],
    )
    .await?;
    Ok(sequence)
}

/// Rebuild the current state from the newest compatible snapshot and event tail.
pub async fn replay(tx: &Transaction<'_>, subject_id: &str) -> Result<(i64, Value)> {
    tx.execute(
        "INSERT INTO avatar_hsm.state_current(subject_id) VALUES($1) ON CONFLICT DO NOTHING",
        &[&subject_id],
    )
    .await?;
    tx.query_one(
        "SELECT sequence FROM avatar_hsm.state_current WHERE subject_id=$1 FOR UPDATE",
        &[&subject_id],
    )
    .await?;
    let snapshot = tx.query_opt(
        "SELECT sequence,state,state_sha256 FROM avatar_hsm.state_snapshot WHERE subject_id=$1 AND reducer_version=$2
         ORDER BY sequence DESC LIMIT 1", &[&subject_id, &REDUCER_VERSION]).await?;
    let (mut sequence, mut state) = if let Some(row) = snapshot {
        let sequence: i64 = row.get(0);
        let state: Value = row.get(1);
        anyhow::ensure!(
            hash(&state)? == row.get::<_, String>(2),
            "HSM snapshot hash mismatch at sequence {sequence}"
        );
        (sequence, state)
    } else {
        (
            0,
            json!({"streams": {}, "sequence": 0, "reducer_version": REDUCER_VERSION}),
        )
    };
    let events = tx.query(
        "SELECT sequence,event_id,event_type,event_version,actor_id,occurred_at,source_ref,correlation_id,
                causation_id,consent_version,rule_version,payload FROM avatar_hsm.state_event
         WHERE subject_id=$1 AND sequence>$2 ORDER BY sequence", &[&subject_id, &sequence]).await?;
    for row in events {
        sequence = row.get(0);
        let event = StateEvent {
            event_id: row.get(1),
            event_type: row.get(2),
            event_version: row.get(3),
            actor_id: row.get(4),
            occurred_at: row.get(5),
            source_ref: row.get(6),
            correlation_id: row.get(7),
            causation_id: row.get(8),
            consent_version: row.get(9),
            rule_version: row.get(10),
            payload: row.get(11),
        };
        anyhow::ensure!(
            sequence == state["sequence"].as_i64().unwrap_or(0) + 1,
            "HSM event journal sequence gap at {sequence}"
        );
        state = reduce(state, sequence, &event)?;
    }
    let state_hash = hash(&state)?;
    tx.execute(
        "INSERT INTO avatar_hsm.state_current(subject_id,sequence,state,state_sha256,reducer_version)
         VALUES($1,$2,$3,$4,$5) ON CONFLICT(subject_id) DO UPDATE SET sequence=EXCLUDED.sequence,
         state=EXCLUDED.state,state_sha256=EXCLUDED.state_sha256,reducer_version=EXCLUDED.reducer_version,
         updated_at=now()", &[&subject_id, &sequence, &state, &state_hash, &REDUCER_VERSION])
        .await.context("storing replayed HSM state")?;
    Ok((sequence, state))
}

fn hash(state: &Value) -> Result<String> {
    let bytes = serde_json::to_vec(state)?;
    Ok(digest(&SHA256, &bytes)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}
