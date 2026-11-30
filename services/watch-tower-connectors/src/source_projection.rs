//! Shared journal projection for normalized source facts and record revisions.

use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::LazyLock;

use watch_tower_core::state_journal::{Journal, StateEvent, REDACTED_EVENT_TYPE};
use watch_tower_core::state_machine::ProjectionRules;

pub const SOURCE_FACT_CHANGED: &str = "source_fact_changed";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
pub struct SourceFactChange {
    pub collection: String,
    pub key: String,
    pub revision: Option<i64>,
    pub supersedes: Option<String>,
    pub value: Value,
    pub notice: Value,
}

impl SourceFactChange {
    pub fn decode(payload: &Value) -> Result<Self> {
        let change: Self =
            serde_json::from_value(payload.clone()).context("invalid source state event")?;
        ensure!(
            !change.collection.is_empty()
                && !change.key.is_empty()
                && change.value.is_object()
                && change.revision.is_none_or(|revision| revision > 0),
            "invalid source state change"
        );
        Ok(change)
    }
}

static RULES: LazyLock<Result<ProjectionRules>> =
    LazyLock::new(|| ProjectionRules::register(include_str!("source_projection_rules.json")));

pub const REDUCER_VERSION: i32 = 11;
const RECORD_REVISION_APPLIED: &str = "record_revision_applied";

/// Hex encoding keeps domain identifiers unambiguous when record IDs contain colons.
pub fn record_reference(domain: &str, record_id: &str) -> String {
    let encoded_domain: String = domain.bytes().map(|byte| format!("{byte:02x}")).collect();
    format!("record:{encoded_domain}:{record_id}")
}

fn record_domain_key(reference: &str) -> Option<&str> {
    let (domain, id) = reference.strip_prefix("record:")?.split_once(':')?;
    (!domain.is_empty()
        && domain.len() % 2 == 0
        && !id.is_empty()
        && domain.bytes().all(|byte| byte.is_ascii_hexdigit()))
    .then_some(domain)
}

/// Pure versioned transition shared by live writes and historical replay.
pub fn reduce(mut state: Value, sequence: i64, event: &StateEvent) -> Result<Value> {
    if sequence <= 0 || event.event_version != 1 {
        bail!("unsupported journal event sequence or version");
    }
    let source_change = (event.event_type == SOURCE_FACT_CHANGED)
        .then(|| SourceFactChange::decode(&event.payload))
        .transpose()?;
    if source_change.is_none()
        && !matches!(
            event.event_type.as_str(),
            RECORD_REVISION_APPLIED
                | "normalized_observation_batch_committed"
                | REDACTED_EVENT_TYPE
        )
    {
        bail!("unsupported journal state event type");
    }
    let root = state
        .as_object_mut()
        .context("journal state must be an object")?;
    root.insert("sequence".into(), json!(sequence));
    root.insert("reducer_version".into(), json!(REDUCER_VERSION));
    if event.event_type == REDACTED_EVENT_TYPE {
        return Ok(state);
    }
    let rules = RULES
        .as_ref()
        .map_err(|error| anyhow::anyhow!("invalid state rule registration: {error:#}"))?;
    let mut stream_key = match event.event_type.as_str() {
        RECORD_REVISION_APPLIED => event.source_ref.as_deref().and_then(record_domain_key),
        _ => None,
    }
    .map_or_else(
        || event.event_type.clone(),
        |domain| format!("{}:{domain}", event.event_type),
    );
    let mut stream_fact = &event.payload;
    if let Some(change) = &source_change {
        stream_key = format!("{}:{}", SOURCE_FACT_CHANGED, change.collection);
        stream_fact = &change.notice;
    }
    rules.apply(
        "notice",
        &mut state,
        &json!({
            "stream_key":stream_key,
            "notice":{
                "sequence":sequence,"event_id":event.event_id,"occurred_at":event.occurred_at,
                "source_ref":event.source_ref,"rule_version":event.rule_version,"fact":stream_fact
            }
        }),
    )?;

    if event.event_type == RECORD_REVISION_APPLIED {
        let record_ref = event
            .source_ref
            .as_deref()
            .context("record event requires its source reference")?;
        anyhow::ensure!(
            record_domain_key(record_ref).is_some(),
            "unsupported record state reference"
        );
        let revision = event.payload["revision"]
            .as_i64()
            .context("record event requires a revision")?;
        rules.apply(
            "record",
            &mut state,
            &json!({
                "record_ref":record_ref,"revision":revision,
                "deleted":event.payload["deleted"].as_bool().unwrap_or(false),
                "kind":event.payload.get("record_type"),
                "fact":event.payload["fact"],"occurred_at":event.occurred_at,
                "event_id":event.event_id,"sequence":sequence
            }),
        )?;
    }
    if let Some(change) = source_change {
        let mut value = change.value;
        let fields = value
            .as_object_mut()
            .context("source state value must be an object")?;
        fields
            .entry("occurred_at")
            .or_insert_with(|| json!(event.occurred_at));
        fields.insert("event_id".into(), json!(event.event_id));
        fields.insert("sequence".into(), json!(sequence));
        if let Some(revision) = change.revision {
            fields.insert("revision".into(), json!(revision));
        }
        let data = json!({
            "collection":change.collection,"key":change.key,"revision":change.revision,
            "supersedes":change.supersedes,"value":value,"sequence":sequence
        });
        if change.supersedes.is_some() {
            rules.apply("source_supersession", &mut state, &data)?;
        }
        rules.apply("source", &mut state, &data)?;
    }
    Ok(state)
}

pub fn journal<'a>(subject: &'a str, domain: &'a str, machine: &'a str) -> Journal<'a> {
    Journal {
        subject,
        domain,
        machine,
        definition_version: REDUCER_VERSION,
        reduce,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: &str, source: &str, payload: Value) -> StateEvent {
        StateEvent {
            event_id: format!("{kind}:{source}"),
            event_type: kind.to_owned(),
            event_version: 1,
            actor_id: "fixture".into(),
            occurred_at: chrono::DateTime::UNIX_EPOCH,
            source_ref: Some(source.to_owned()),
            correlation_id: None,
            causation_id: None,
            consent_version: None,
            rule_version: Some("one".into()),
            payload,
        }
    }

    #[test]
    fn registered_projection_rules_preserve_revisions_and_supersession() -> Result<()> {
        let reference = record_reference("health", "meal");
        let change = |revision, deleted, fact| {
            event(
                RECORD_REVISION_APPLIED,
                &reference,
                json!({"revision":revision,"deleted":deleted,"record_type":"meal","fact":fact}),
            )
        };
        let mut state = json!({});
        for (index, event) in [
            change(1, false, json!({"text":"first"})),
            change(2, true, Value::Null),
            change(1, false, json!({"text":"stale"})),
        ]
        .into_iter()
        .enumerate()
        {
            state = reduce(state, i64::try_from(index)? + 1, &event)?;
        }
        assert_eq!(state["records"][&reference]["revision"], 2);
        assert_eq!(state["records"][&reference]["deleted"], true);

        let source = |key: &str, supersedes: Option<&str>| {
            event(
                SOURCE_FACT_CHANGED,
                key,
                json!({
                    "collection":"source","key":key,"revision":null,"supersedes":supersedes,
                    "value":{"fact":"normalized"},"notice":{"kind":"fixture"}
                }),
            )
        };
        state = reduce(state, 4, &source("one", None))?;
        state = reduce(state, 5, &source("two", Some("one")))?;
        state = reduce(state, 6, &source("three", Some("missing")))?;
        assert_eq!(
            state["source_facts"]["source"]["one"]["value"]["superseded_by"],
            "two"
        );
        assert_eq!(
            state["source_facts"]["source"]["two"]["value"]["fact"],
            "normalized"
        );
        assert!(state["source_facts"]["source"].get("missing").is_none());
        Ok(())
    }
}
