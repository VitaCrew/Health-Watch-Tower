use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use ring::{
    digest,
    rand::{SecureRandom, SystemRandom},
};
use serde::Deserialize;
use serde_json::{json, Value};
use subtle::ConstantTimeEq;

use crate::jetstream::Event;

pub(crate) mod admission;
pub(crate) mod coverage;
mod source_failure;
pub(crate) mod connections;
mod mqtt_http;
mod mqtt_broker;
mod series_http;
pub(crate) mod rotation;
use admission::Rejection;

#[derive(Clone)]
struct StateData {
    pool: Pool,
    admin_token: Arc<String>,
    mqtt_bridge_token: Option<Arc<String>>,
    mqtt_broker: Option<mqtt_broker::Broker>,
}

pub fn router(pool: Pool, admin_token: String, event_ingest: bool) -> Router {
    let app = Router::new()
        .route("/ingest/v1/types", post(register_type))
        .route("/ingest/v1/sources", post(register_source))
        .route("/ingest/v1/source", get(source_scope))
        .route("/ingest/v1/source/coverage", post(coverage::report))
        .route("/ingest/v1/source/sync-runs", post(coverage::sync_run))
        .route("/ingest/v1/connections/claim", post(connections::claim))
        .route("/ingest/v1/connections/records/{operation}", post(connections::records))
        .route("/ingest/v1/sources/{source_id}/revoke", post(revoke_source))
        .route("/ingest/v1/sources/{source_id}/rotation", post(rotation::change))
        .route("/ingest/v1/source/series-empty-window", post(series_http::report_empty))
        .route("/ingest/v1/series", post(series_http::write));
    let app = if event_ingest {
        app.route("/ingest/v1/events", post(ingest_event))
    } else {
        app
    };
    let mqtt_bridge_token = mqtt_bridge_secret().map(Arc::new);
    let mqtt_broker = mqtt_bridge_token.as_ref().and_then(|_| mqtt_broker::Broker::configured());
    if let Some(broker) = mqtt_broker.clone() {
        broker.start(pool.clone());
    }
    app
        .layer(axum::extract::DefaultBodyLimit::max(256 * 1024))
        .with_state(StateData {
            pool,
            admin_token: Arc::new(admin_token),
            mqtt_bridge_token,
            mqtt_broker,
        })
}

fn mqtt_bridge_secret() -> Option<String> {
    std::env::var("WATCH_TOWER_MQTT_BRIDGE_TOKEN")
        .ok()
        .filter(|secret| secret.len() >= 32)
}

pub(crate) fn write_tool(storage: &str) -> Option<Value> {
    Some(match storage {
        "event" => json!({"name":"write_data_event","description":"Validate and queue one event against its registered immutable JSON Schema. The authenticated person's subject is attached by Watch Tower. Optionally link it to a matching occurrence plan.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"kind":{"type":"string"},"schema_version":{"type":"integer","minimum":1},"source_id":{"type":"string"},"event_key":{"type":"string"},"occurred_at":{"type":"string","format":"date-time"},"payload":{},"plan_id":{"type":"string"},"include_trace":{"type":"boolean"},"workload":{"enum":["interactive","backfill"]}},
            "required":["domain_id","kind","schema_version","source_id","event_key","occurred_at","payload"],"additionalProperties":false}}),
        "series" => json!({
            "name":"write_data_series",
            "description":"Store a replay-safe batch of samples validated against a registered series schema.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "domain_id":{"type":"string"},"kind":{"type":"string"},
                    "source_id":{"type":"string"},"request_key":{"type":"string"},"workload":{"enum":["interactive","backfill"]},
                    "parent_record_id":{"type":"string","description":"Link the batch to an active record in the same subject and domain."},
                    "parent_source_identity":{"type":"object","description":"Link by the upstream identity used to create the parent record.",
                        "properties":{"source_id":{"type":"string"},"source_record_id":{"type":"string"}},
                        "required":["source_id","source_record_id"],"additionalProperties":false},
                    "snapshot_revision":{"type":"integer","minimum":1,"description":"Replace this parent's complete series for the source at the specified current record revision. An empty batch clears the snapshot."},
                    "samples":{"type":"array","maxItems":10000,"items":{
                        "type":"object","properties":{
                            "occurred_at":{"type":"string","format":"date-time"},
                            "sample_key":{"type":"string"},"value":{}
                        },"required":["occurred_at","sample_key","value"],"additionalProperties":false
                    }}
                },
                "required":["domain_id","kind","source_id","request_key","samples"],
                "additionalProperties":false
            }
        }),
        "record" => {
            let mut definition = json!({"name":"write_data_record","description":"Create, correct, or delete a versioned record of a registered type in any authorized domain. The domain's registered record contract validates payloads; records share revision history, plan links, retention controls, and domain-scoped consent.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"record_type":{"type":"string"},"operation":{"enum":["create_record","update_record","delete_record"]},"request_key":{"type":"string"},"id":{"type":"string"},"expected_revision":{"type":"integer","minimum":1},"source_mapping":{"type":"object","properties":{"source_id":{"type":"string"},
                "version":{"type":"string"},"code":{"type":"string"}},"required":["source_id","version","code"],"additionalProperties":false},"payload_patch":{"type":"object"},"source_change_id":{"type":"string"},"source_order":{"type":"object","properties":{"upstream_id":{"type":"string"},"position":{"type":"integer","minimum":0}},"required":["upstream_id","position"],"additionalProperties":false},"workload":{"enum":["interactive","backfill"]},"occurred_at":{"type":"string","format":"date-time"},"plan_id":{"type":"string"},"payload":{"type":"object"},
                "source_identity":{"type":"object","description":"Stable upstream identity supplied on record creation. Reuse it on retries. A permanent erasure blocks new imports of this identity.","properties":{
                    "source_id":{"type":"string","minLength":1,"maxLength":160},
                    "source_record_id":{"type":"string","minLength":1,"maxLength":160}},
                    "required":["source_id","source_record_id"],"additionalProperties":false},
                "started_at":{"type":"string","format":"date-time"},"ended_at":{"type":"string","format":"date-time"},
                "items":{"type":"array","maxItems":crate::timetable::record_formats::MAX_RECORD_ITEMS,"description":"Record details. On update omit to keep the current items, or supply their full list.",
                    "items":{"type":"object","properties":{"payload":{"type":"object"},"plan_target":{"type":"object","properties":{
                        "plan_id":{"type":"string","minLength":1},"plan_revision":{"type":"integer","minimum":1},
                        "position":{"type":"integer","minimum":1,"maximum":30}
                    },"required":["plan_id","plan_revision","position"],"additionalProperties":false}},
                    "required":["payload"],"additionalProperties":false}}},
            "required":["domain_id","record_type","operation"],"additionalProperties":false}});
            definition["inputSchema"]["properties"]["attachment_ids"] = json!({"type":"array",
                "maxItems":20,"uniqueItems":true,"items":{"type":"string","pattern":"^[a-f0-9]{48}$"},
                "description":"Replace this revision's attachment list. Omit to retain existing attachments."});
            definition["inputSchema"]["properties"]["restore_attachments_from"] = json!({
                "type":"integer","minimum":1,
                "description":"Copy the attachments of this earlier revision into a new revision. Requires update_record, id and expected_revision. Omit payload, timestamps, items and attachment_ids."
            });
            definition
        },
        _ => return None,
    })
}

pub fn mcp_tools() -> Vec<Value> {
    let mut tools = vec![
        json!({"name":"list_data_types","description":"List Watch Tower's registered data types, schema versions, units and retention rules.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"}},"additionalProperties":false},
            "annotations":{"readOnlyHint":true}}),
        write_tool("event").expect("registered write tool"),
        json!({"name":"get_data_events","description":"Read a bounded time range of events for a registered data type.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"kind":{"type":"string"},"start":{"type":"string","format":"date-time"},"end":{"type":"string","format":"date-time"},"limit":{"type":"integer","minimum":1,"maximum":1000},"offset":{"type":"integer","minimum":0},"pagination":{"enum":["cursor","snapshot"]},"cursor":{"type":"string","maxLength":4096}},
            "required":["domain_id","kind","start","end"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        json!({"name":"issue_followup_delegation","description":"Approve a short-lived execution check for one leased follow-up and executor.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"idempotency_key":{"type":"string"},
                "worker_id":{"type":"string"},"executor_actor":{"type":"string"},"executor_client":{"type":"string"},
                "ttl_seconds":{"type":"integer","minimum":15,"maximum":300}},
                "required":["domain_id","idempotency_key","worker_id","executor_actor","executor_client"],"additionalProperties":false}}),
        json!({"name":"check_followup_delegation","description":"Check a delegation bound to this executor for this exact follow-up.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"idempotency_key":{"type":"string"},
                "token":{"type":"string"},"action":{"const":"execute_followup"}},
                "required":["domain_id","idempotency_key","token","action"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        json!({"name":"get_data_record_history","description":"Read the latest retained record revisions known at a historical cutoff.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"record_type":{"type":"string"},
                "start":{"type":"string","format":"date-time"},"end":{"type":"string","format":"date-time"},
                "known_at":{"type":"string","format":"date-time"},"sum_field":{"type":"string"}},
                "required":["domain_id","record_type","start","end","known_at"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        json!({"name":"read_shared_records","description":"Read a time-bounded record view for this client.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"record_type":{"type":"string"},
                "start":{"type":"string"},"end":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100}},
                "required":["domain_id","record_type"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        json!({"name":"export_shared_records","description":"Export up to 1000 projected records from one shared type and time range.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"record_type":{"type":"string"},
                "start":{"type":"string"},"end":{"type":"string"}},
                "required":["domain_id","record_type","start","end"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        json!({"name":"summarize_shared_records","description":"Summarize only fields allowed by this client's share.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"record_type":{"type":"string"},
                "start":{"type":"string"},"end":{"type":"string"},"sum_field":{"type":"string"},"include_evidence":{"type":"boolean"}},
                "required":["domain_id","record_type"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        write_tool("series").expect("registered write tool"),
        json!({
            "name":"get_data_series",
            "description":"Read a bounded time range of samples for a registered data series.",
            "inputSchema":{
                "type":"object",
                "properties":{
                    "domain_id":{"type":"string"},"kind":{"type":"string"},
                    "source_id":{"type":"string"},"start":{"type":"string","format":"date-time"},
                    "end":{"type":"string","format":"date-time"},"limit":{"type":"integer","minimum":1,"maximum":1000},
                    "offset":{"type":"integer","minimum":0},"pagination":{"enum":["cursor","snapshot"]},"cursor":{"type":"string","maxLength":4096}
                },
                "required":["domain_id","kind","start","end"],
                "additionalProperties":false
            },
            "annotations":{"readOnlyHint":true}
        }),
        json!({"name":"register_data_series","description":"Register a reusable sample JSON Schema, unit, and retention window for a series.",
            "inputSchema":{"type":"object","properties":{
                "domain_id":{"type":"string"},"kind":{"type":"string"},"unit":{"type":"string"},
                "schema":{"type":"object"},"retention_seconds":{"type":"integer","minimum":1,"maximum":31536000000_i64},
                "requires_record":{"type":"boolean","description":"Require batches to link to a parent record and erase them with that record."}
            },"required":["domain_id","kind","unit","schema","retention_seconds"],"additionalProperties":false}}),
        json!({"name":"create_data_habit","description":"Create a daily or weekly habit. Set coverage_source_id on event goals to require confirmed source coverage before making a closed-period decision.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"kind":{"type":"string"},"record_type":{"type":"string"},"aggregation":{"enum":["count","sum","event_count","event_sum","checkin","plan_completion"]},"quantity_field":{"type":"string"},"coverage_source_id":{"type":"string","minLength":1,"maxLength":160},"title":{"type":"string","minLength":1,"maxLength":120},"cadence":{"enum":["daily","weekly"]},"target_value":{"type":"integer","minimum":1,"maximum":1000000},"timezone":{"type":"string"},"starts_on":{"type":"string","format":"date"},"followup_role":{"type":"string","pattern":"^[a-z0-9_]{1,64}$","description":"Optional registered review role for missed periods."},"filter":{"type":"string","minLength":1,"maxLength":2048,"description":"Optional CEL predicate over data, the record or event payload."},"schedule":{"type":"object","properties":{"local_time":{"type":"string","pattern":"^([01][0-9]|2[0-3]):[0-5][0-9]$"},"weekdays":{"type":"array","items":{"type":"integer","minimum":1,"maximum":7},"minItems":1,"maxItems":7,"uniqueItems":true},"payload":{"type":"object"},"exceptions":{"type":"object","maxProperties":366}},"required":["local_time"],"additionalProperties":false}},
            "required":["domain_id","aggregation","title","cadence","target_value","timezone","starts_on"],"additionalProperties":false}}),
        json!({"name":"write_data_habit","description":"Update or retire a habit, or record a manual check-in in a selected domain.",
            "inputSchema":{"type":"object","properties":{
                "domain_id":{"type":"string"},"recurring_action_id":{"type":"string"},
                "operation":{"enum":["update_habit","delete_habit","check_in","set_occurrence_exception"]},
                "occurrence_date":{"type":"string","format":"date"},
                "exception":{"oneOf":[{"type":"null"},{"type":"object","properties":{"action":{"enum":["skip","move"]},"planned_at":{"type":"string","format":"date-time"}},"required":["action"],"additionalProperties":false}]},
                "expected_revision":{"type":"integer","minimum":1},
                "title":{"type":"string","minLength":1,"maxLength":120},
                "target_value":{"type":"integer","minimum":1,"maximum":1000000},
                "local_date":{"type":"string","format":"date"},"status":{"enum":["completed","skipped"]}
            },"required":["domain_id","recurring_action_id","operation"],"additionalProperties":false}}),
        json!({"name":"get_data_habits","description":"Read daily or weekly progress for habits in an authorized domain.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"start":{"type":"string","format":"date"},"end":{"type":"string","format":"date"}},
            "required":["domain_id","start","end"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        json!({"name":"summarize_data_intervals","description":"Measure visible record time intervals in one authorized domain. Clip started_at and ended_at to the requested range. Return seconds per source, total elapsed seconds counting each instant once, and overlap seconds with two or more distinct sources. This measures stored observations; an empty result does not establish source coverage.",
            "inputSchema":{"type":"object","properties":{
                "domain_id":{"type":"string"},"record_types":{"type":"array","minItems":1,"maxItems":16,"uniqueItems":true,
                    "items":{"type":"string","minLength":1,"maxLength":160}},
                "start":{"type":"string","format":"date-time"},"end":{"type":"string","format":"date-time"},
                "sources":{"type":"array","minItems":1,"maxItems":32,"uniqueItems":true,
                    "items":{"type":"string","minLength":1,"maxLength":160}},
                "filter":{"type":"string","minLength":1,"maxLength":2048},
                "target_seconds":{"type":"integer","minimum":0,"maximum":4294967295_i64},
                "include_evidence":{"type":"boolean","description":"Return up to 100 contributing record IDs, revisions, and sources."}
            },"required":["domain_id","record_types","start","end"],"additionalProperties":false},
            "annotations":{"readOnlyHint":true}}),
        json!({"name":"get_data_records","description":"Read current records of one registered type in an authorized domain. Look up a record by ID or match exact fields in its payload, including nested fields such as provenance.",
            "inputSchema":{"type":"object","properties":{
                "domain_id":{"type":"string","minLength":1,"maxLength":160},
                "record_type":{"type":"string","minLength":1,"maxLength":160},
                "record_id":{"type":"string","minLength":1,"maxLength":160},
                "payload_contains":{"type":"object"},
                "limit":{"type":"integer","minimum":1,"maximum":100}
            },"required":["domain_id","record_type"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        json!({"name":"register_data_source","description":"Issue a one-time token for a new source belonging to the authenticated account. Choose allowed events, series, and record types. Record calls still require an authorized user bearer.",
            "inputSchema":{"type":"object","properties":{
                "domain_id":{"type":"string","minLength":1,"maxLength":160},
                "source_id":{"type":"string","minLength":1,"maxLength":160},
                "mqtt":{"type":"boolean","description":"Also provision broker credentials and allowed publish topics."},
                "allowed_kinds":{"type":"array","maxItems":100,"items":{"type":"string","minLength":1,"maxLength":160}},
                "allowed_series_kinds":{"type":"array","maxItems":100,"items":{"type":"string","minLength":1,"maxLength":160}},
                "allowed_record_types":{"type":"array","maxItems":100,
                    "items":{"type":"string","minLength":1,"maxLength":160}}
            },"required":["domain_id","source_id"],"additionalProperties":false}}),
        json!({"name":"get_data_timetable","description":"Read records with linked details, events, habits, and plans in an authorized domain. Date boundaries for records and events are UTC.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"start":{"type":"string","format":"date"},"end":{"type":"string","format":"date"}},
            "required":["domain_id","start","end"],"additionalProperties":false},"annotations":{"readOnlyHint":true}}),
        json!({"name":"register_record_type","description":"Register record and optional plan JSON Schemas, retention, and scheduled response rules for a kind in an authorized domain.",
            "inputSchema":{"type":"object","properties":{
                "domain_id":{"type":"string","minLength":1},"kind":{"type":"string","minLength":1},
                "unit":{"type":"string","minLength":1},"retention_seconds":{"type":"integer","minimum":1,"maximum":31536000000_i64},
                "schema":{"type":"object"},"quantity_field":{"type":"string"},
                "plan_schema":{"type":"object"},"item_schema":{"type":"object","description":"Optional JSON Schema for each record item payload."},"requires_plan":{"type":"boolean"},
                "deduplicate_interval":{"type":"boolean"},
                "correction_requires_approval":{"type":"boolean","description":"Require approval for record corrections. Once enabled, subsequent type registration cannot disable it."},
                "confirm_once_per_plan":{"type":"boolean","description":"Keep one confirmed response per plan and replay matching confirmations. Requires allowed_responses and a response window on each plan."},
                "plan_item_policy":{"type":"object","properties":{
                    "match_fields":{"type":"array","maxItems":16,"uniqueItems":true,"items":{"type":"string","minLength":1,"maxLength":64}},
                    "positive_quantity_field":{"type":"string","minLength":1,"maxLength":64}
                },"additionalProperties":false,"description":"Enable completion by record items. Define plan targets in payload.targets."},
                "allowed_responses":{"type":"array","minItems":1,"maxItems":32,"uniqueItems":true,
                    "items":{"type":"string","minLength":1,"maxLength":64}}
            },"required":["domain_id","kind","unit","retention_seconds","schema"],"additionalProperties":false}}),
        write_tool("record").expect("registered write tool"),
        json!({"name":"write_data_plan","description":"Create, revise, or delete a plan for a registered record type or event-count habit in any authorized domain. Link a matching record or event with its plan_id.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"record_type":{"type":"string"},"operation":{"enum":["create_plan","update_plan","delete_plan"]},"request_key":{"type":"string"},"id":{"type":"string"},"expected_revision":{"type":"integer","minimum":1},"planned_at":{"type":"string","format":"date-time"},"payload":{"type":"object"}},
            "required":["domain_id","record_type","operation"],"additionalProperties":false}}),
        json!({"name":"evaluate_data_habit","description":"Evaluate a closed habit period and reconcile any follow-up for its configured review role. CEL-filtered count and sum habits are supported.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"recurring_action_id":{"type":"string"},"period_start":{"type":"string","format":"date"}},"required":["domain_id","recurring_action_id","period_start"],"additionalProperties":false}}),
        json!({"name":"submit_data_followup","description":"Request follow-up for a current record revision using a registered review role.",
            "inputSchema":{"type":"object","properties":{"domain_id":{"type":"string"},"record_id":{"type":"string"},
                "record_revision":{"type":"integer","minimum":1},"idempotency_key":{"type":"string"},
                "reason_code":{"type":"string"},"role":{"type":"string","pattern":"^[a-z0-9_]{1,64}$"},"urgency":{"enum":["routine","soon","urgent"]}},
                "required":["domain_id","record_id","record_revision","idempotency_key","reason_code","role","urgency"],
                "additionalProperties":false}}),
    ];
    tools.extend(connections::tools());
    tools
}

#[cfg(test)]
pub async fn write_record(pool: &Pool, subject: &str, actor: &str, args: &Value) -> Result<Value> {
    write_registered_record(pool, subject, actor, args, &Default::default()).await
}

#[cfg(test)]
pub async fn write_registered_record(
    pool: &Pool,
    subject: &str,
    actor: &str,
    args: &Value,
    bindings: &crate::store::AccountBindings,
) -> Result<Value> {
    write_registered_record_from_source(pool, subject, actor, args, bindings, None).await
}

pub async fn write_registered_record_from_source(
    pool: &Pool,
    subject: &str,
    actor: &str,
    args: &Value,
    bindings: &crate::store::AccountBindings,
    source_hash: Option<&[u8]>,
) -> Result<Value> {
    crate::timetable::domain_records::write(
        pool, subject, actor, args, bindings, source_hash,
    )
        .await
        .map_err(crate::timetable::domain_records::response_policy_error)
}

pub async fn register_type_mcp(pool: &Pool, args: &Value, registrant: &str) -> Result<Value> {
    let request: TypeRequest = serde_json::from_value(args.clone()).context("invalid event type")?;
    let mut registered = register_type_shared(pool, &request)
        .await
        .map_err(|(_, message)| anyhow::anyhow!(message))?;
    registered["registered_by"] = json!(registrant);
    Ok(registered)
}

fn validate_type(request: &TypeRequest) -> std::result::Result<(), (StatusCode, String)> {
    let domain = request.domain_id.as_str();
    let kind = request.kind.as_str();
    let unit = request.unit.as_str();
    for (value, field) in [(domain, "domain_id"), (kind, "kind"), (unit, "unit")] {
        ensure_identifier(value, field)?;
    }
    if !(1..=31_536_000_000).contains(&request.retention_seconds) {
        return Err((
            StatusCode::BAD_REQUEST,
            "retention_seconds must be between 1 and 31536000000".into(),
        ));
    }
    if !request.schema.is_object() || contains_ref(&request.schema) {
        return Err((
            StatusCode::BAD_REQUEST,
            "JSON Schema must be a self-contained object without $ref".into(),
        ));
    }
    jsonschema::validator_for(&request.schema)
        .map_err(|error| (StatusCode::BAD_REQUEST, format!("invalid JSON Schema: {error}")))?;
    if let Some(field) = request.quantity_field.as_deref() {
        ensure_identifier(field, "quantity_field")?;
        if request.schema["properties"][field]["type"] != "integer" {
            return Err((
                StatusCode::BAD_REQUEST,
                "quantity_field must name an integer JSON Schema property".into(),
            ));
        }
    }
    Ok(())
}

pub async fn register_record_type(pool: &Pool, args: &Value) -> Result<Value> {
    let mut fields = args.as_object().context("invalid record type")?.clone();
    let correction_requires_approval: Option<bool> = fields.remove("correction_requires_approval")
        .map(serde_json::from_value).transpose()?;
    let plan_schema = fields.remove("plan_schema");
    let item_schema = fields.remove("item_schema");
    let requires_plan: Option<bool> = fields.remove("requires_plan").map(serde_json::from_value).transpose()?;
    let allowed_responses: Option<Vec<String>> = fields.remove("allowed_responses")
        .map(serde_json::from_value).transpose()?;
    let deduplicate_interval: Option<bool> = fields.remove("deduplicate_interval")
        .map(serde_json::from_value).transpose()?;
    let confirm_once_per_plan: Option<bool> = fields.remove("confirm_once_per_plan")
        .map(serde_json::from_value).transpose()?;
    let plan_item_policy = fields.remove("plan_item_policy");
    if let Some(policy) = &plan_item_policy {
        crate::timetable::record_formats::validate_plan_item_policy(policy)?;
        anyhow::ensure!(requires_plan != Some(true),
            "plan item completion cannot require a whole-record plan link");
    }
    let request: TypeRequest = serde_json::from_value(Value::Object(fields)).context("invalid record type")?;
    validate_type(&request).map_err(|(_, message)| anyhow::anyhow!(message))?;
    anyhow::ensure!(request.schema["type"] == "object", "record schema must declare type object");
    if let Some(schema) = &plan_schema {
        anyhow::ensure!(schema["type"]=="object" && !contains_ref(schema),
            "plan schema must be a self-contained JSON Schema of type object");
        jsonschema::validator_for(schema).map_err(|error| anyhow::anyhow!("invalid plan JSON Schema: {error}"))?;
    }
    if let Some(schema) = &item_schema {
        anyhow::ensure!(schema["type"]=="object" && !contains_ref(schema),
            "item schema must be a self-contained JSON Schema of type object");
        jsonschema::validator_for(schema).map_err(|error| anyhow::anyhow!("invalid item JSON Schema: {error}"))?;
    }
    if let Some(responses) = &allowed_responses {
        let unique = responses.iter().collect::<std::collections::HashSet<_>>();
        anyhow::ensure!((1..=32).contains(&responses.len()) && unique.len()==responses.len()
            && responses.iter().all(|value| !value.trim().is_empty() && value.len()<=64),
            "allowed_responses must contain 1 to 32 distinct nonempty strings of at most 64 bytes");
    }
    if confirm_once_per_plan == Some(true) {
        anyhow::ensure!(requires_plan == Some(true) && allowed_responses.is_some(),
            "confirm_once_per_plan requires requires_plan and allowed_responses");
    }
    let domain = request.domain_id.as_str();
    let kind = request.kind.as_str();
    let unit = request.unit.as_str();
    let quantity_field = request.quantity_field.as_deref();
    let retention = i64::try_from(request.retention_seconds)?;
    let client = pool.get().await?;
    let record_unit = quantity_field.map(|_| unit);
    let registered = client.query_opt(
        "INSERT INTO watch_tower.timetable_record_type AS record_type
            (id,quantity_field,unit,domain_id,record_schema,retention,plan_schema,requires_plan,
             allowed_responses,deduplicate_interval,confirm_once_per_plan,plan_item_policy,plan_change_policy,item_schema,correction_requires_approval)
         VALUES ($2,$3,$4,$1,$5,$6::bigint*interval '1 second',$7,coalesce($8,false),$9,
                 coalesce($10,false),coalesce($11,false),$12::jsonb,
                 CASE WHEN $12::jsonb IS NULL THEN 'require_unlinked' ELSE 'preserve_linked_window' END,$13,coalesce($14,false))
         ON CONFLICT (domain_id,id) DO UPDATE SET record_schema=excluded.record_schema, retention=excluded.retention,
             plan_schema=coalesce(excluded.plan_schema,record_type.plan_schema),
             correction_requires_approval=record_type.correction_requires_approval OR excluded.correction_requires_approval
         WHERE record_type.write_adapter IS NULL AND record_type.record_schema IS NOT NULL
           AND record_type.quantity_field IS NOT DISTINCT FROM excluded.quantity_field
           AND record_type.unit IS NOT DISTINCT FROM excluded.unit
           AND ($8 IS NULL OR record_type.requires_plan=excluded.requires_plan)
           AND ($9 IS NULL OR record_type.allowed_responses=excluded.allowed_responses)
           AND ($10 IS NULL OR record_type.deduplicate_interval=excluded.deduplicate_interval)
           AND ($11 IS NULL OR record_type.confirm_once_per_plan=excluded.confirm_once_per_plan)
           AND ($12 IS NULL OR record_type.plan_item_policy=excluded.plan_item_policy)
           AND ($13 IS NULL OR record_type.item_schema=excluded.item_schema)
         RETURNING id,correction_requires_approval,contract_version",
        &[&domain,&kind,&quantity_field,&record_unit,&request.schema,&retention,&plan_schema,&requires_plan,&allowed_responses,&deduplicate_interval,&confirm_once_per_plan,&plan_item_policy,&item_schema,&correction_requires_approval],
    ).await?.context("record type is already registered with different semantics in this domain")?;
    Ok(json!({"domain_id":domain,"kind":kind,"record_type":registered.get::<_,String>(0),
        "schema":request.schema,"correction_requires_approval":registered.get::<_,bool>(1),
        "contract_version":registered.get::<_,i64>(2)}))
}

async fn register_type_shared(
    pool: &Pool,
    request: &TypeRequest,
) -> std::result::Result<Value, (StatusCode, String)> {
    validate_type(request)?;
    let domain = request.domain_id.as_str();
    let kind = request.kind.as_str();
    let unit = request.unit.as_str();
    let quantity_field = request.quantity_field.as_deref();
    let retention = i64::try_from(request.retention_seconds).map_err(internal)?;
    let mut client = pool.get().await.map_err(internal)?;
    let tx = client.transaction().await.map_err(internal)?;
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(
             jsonb_build_array('event-type',$1::text,$2::text)::text,0))",
        &[&domain, &kind],
    )
    .await
    .map_err(internal)?;
    let previous = tx.query_opt(
        "SELECT unit,quantity_field,schema_version FROM watch_tower.ingest_type
         WHERE domain_id=$1 AND kind=$2 ORDER BY schema_version DESC LIMIT 1",
        &[&domain, &kind],
    ).await.map_err(internal)?;
    let version = if let Some(row) = previous {
        if row.get::<_, &str>(0) != unit || row.get::<_, Option<&str>>(1) != quantity_field {
            return Err((
                StatusCode::CONFLICT,
                "register a new kind to change the unit or quantity field".into(),
            ));
        }
        row.get::<_, i32>(2).checked_add(1).ok_or_else(|| {
            (StatusCode::CONFLICT, "the type has reached its version limit".into())
        })?
    } else {
        1
    };
    tx.execute(
        "INSERT INTO watch_tower.ingest_type(domain_id,kind,schema_version,schema,unit,retention,quantity_field)
         VALUES ($1,$2,$3,$4,$5,$6::bigint*interval '1 second',$7)",
        &[&domain,&kind,&version,&request.schema,&unit,&retention,&quantity_field],
    ).await.map_err(internal)?;
    let event_plan_record_type = ensure_event_habit_rules(&tx, domain, kind, unit, quantity_field)
        .await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(json!({
        "domain_id":domain, "kind":kind, "schema_version":version,
        "event_plan_record_type":event_plan_record_type
    }))
}

async fn ensure_event_habit_rules(
    tx: &tokio_postgres::Transaction<'_>,
    domain: &str,
    kind: &str,
    unit: &str,
    quantity_field: Option<&str>,
) -> std::result::Result<String, tokio_postgres::Error> {
    let record_type: String = tx.query_one(
        "SELECT 'generic_event_plan:' || md5($1 || chr(31) || $2)",
        &[&domain, &kind],
    ).await?.get(0);
    tx.execute(
        "INSERT INTO watch_tower.timetable_record_type(id,quantity_field,unit,domain_id)
         VALUES ($1,$2,$3,$4) ON CONFLICT(domain_id,id) DO NOTHING",
        &[&record_type,&quantity_field,&quantity_field.map(|_| unit),&domain],
    ).await?;
    let count_id = habit_rule_id("event_count", domain, kind, None);
    tx.execute(
        "INSERT INTO watch_tower.timetable_goal_rule(id,record_type,aggregation,domain_id,ingest_kind)
         VALUES ($1,$2,'event_count',$3,$4) ON CONFLICT(id) DO NOTHING",
        &[&count_id,&record_type,&domain,&kind],
    ).await?;
    if let Some(field) = quantity_field {
        let sum_id = habit_rule_id("event_sum", domain, kind, Some(field));
        tx.execute(
            "INSERT INTO watch_tower.timetable_goal_rule(id,record_type,aggregation,domain_id,ingest_kind)
             VALUES ($1,$2,'event_sum',$3,$4) ON CONFLICT(id) DO NOTHING",
            &[&sum_id,&record_type,&domain,&kind],
        ).await?;
    }
    Ok(record_type)
}

fn habit_rule_id(
    aggregation: &str,
    domain: &str,
    kind: &str,
    field: Option<&str>,
) -> String {
    let material = format!("{domain}\0{kind}\0{}", field.unwrap_or_default());
    let digest = ring::digest::digest(&ring::digest::SHA256, material.as_bytes());
    let hash = digest
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    format!("{aggregation}:{hash}")
}

pub async fn create_habit(
    pool: &Pool,
    subject: &str,
    args: &Value,
) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let aggregation = required(args, "aggregation")?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    anyhow::ensure!(crate::store::lock_active_subject(&*tx, subject).await?, "subject is unavailable");
    let goal_rule_id = if aggregation == "checkin" {
        let source = habit_rule_id(aggregation, domain, "manual", None);
        tx.execute(
            "INSERT INTO watch_tower.timetable_goal_rule(id,aggregation,domain_id)
             VALUES ($1,'checkin',$2) ON CONFLICT(id) DO NOTHING",
            &[&source,&domain],
        ).await?;
        source
    } else if matches!(aggregation, "count" | "sum" | "plan_completion") {
        let record_type = required(args, "record_type")?;
        let row = tx.query_opt(
            "SELECT quantity_field FROM watch_tower.timetable_record_type WHERE (id,domain_id)=($1,$2)",
            &[&record_type,&domain],
        ).await?.context("unknown record type for this domain")?;
        let registered_field: Option<String> = row.get(0);
        let field = if aggregation == "sum" {
            let field = args["quantity_field"].as_str().context("sum habits require quantity_field")?;
            anyhow::ensure!(registered_field.as_deref()==Some(field), "quantity_field does not match the registered record type");
            Some(field)
        } else {
            None
        };
        let source = habit_rule_id(aggregation, domain, record_type, field);
        tx.execute(
            "INSERT INTO watch_tower.timetable_goal_rule(id,record_type,aggregation,domain_id) VALUES($1,$2,$3,$4) ON CONFLICT(id) DO NOTHING",
            &[&source,&record_type,&aggregation,&domain],
        ).await?;
        source
    } else {
        anyhow::ensure!(matches!(aggregation, "event_count" | "event_sum"), "unsupported habit aggregation");
        let kind = required(args, "kind")?;
        let registered = tx.query_opt(
            "SELECT unit,quantity_field FROM watch_tower.ingest_type
             WHERE (domain_id,kind)=($1,$2) AND enabled ORDER BY schema_version DESC LIMIT 1",
            &[&domain,&kind],
        ).await?.context("unknown event type for this domain")?;
        let quantity_field: Option<&str> = registered.get(1);
        let field = if aggregation == "event_sum" {
            let field = required(args, "quantity_field")?;
            anyhow::ensure!(quantity_field == Some(field), "quantity_field does not match the registered event type");
            Some(field)
        } else {
            None
        };
        ensure_event_habit_rules(&tx, domain, kind, registered.get(0), quantity_field).await?;
        habit_rule_id(aggregation, domain, kind, field)
    };
    let mut result =
        crate::timetable::goals::create_for_domain(&*tx, subject, domain, &goal_rule_id, args).await?;
    if args.get("coverage_source_id").is_some() {
        anyhow::ensure!(matches!(aggregation, "event_count" | "event_sum"),
            "coverage_source_id requires an automatic event goal");
        let source = required(args, "coverage_source_id")?;
        let kind = required(args, "kind")?;
        anyhow::ensure!(tx.query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.ingest_source s
                WHERE (subject_id,domain_id,source_id)=($1,$2,$3)
                AND $4=ANY(s.allowed_kinds) AND watch_tower.ingest_source_active(s))",
            &[&subject,&domain,&source,&kind],
        ).await?.get::<_,bool>(0), "source is unavailable for the goal event type");
        let action = required(&result,"recurring_action_id")?;
        tx.execute("UPDATE watch_tower.recurring_action SET coverage_source_id=$4
            WHERE (subject_id,domain_id,id)=($1,$2,$3)", &[&subject,&domain,&action,&source]).await?;
        result["coverage_source_id"] = json!(source);
    }
    tx.commit().await?;
    Ok(result)
}

pub async fn read_habits(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    crate::timetable::goals::timetable_for_domain(pool, subject, domain, args).await
}

pub async fn write_plan(
    pool: &Pool,
    subject: &str,
    actor: &str,
    args: &Value,
    bindings: &crate::store::AccountBindings,
) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let record_type = required(args, "record_type")?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let row = tx
        .query_opt(
            "SELECT coalesce(plan_schema,record_schema) FROM watch_tower.timetable_record_type WHERE (id,domain_id)=($1,$2) FOR SHARE",
            &[&record_type,&domain],
        )
        .await?
        .context("unknown record type for this domain")?;
    let schema: Option<Value> = row.get(0);
    let validator = crate::timetable::plan_formats::payload_validator(schema.as_ref())?;
    let result = crate::timetable::domain_plans::write(
        &tx,
        subject,
        actor,
        domain,
        Some(record_type),
        args,
        bindings,
        |payload| {
            crate::timetable::plan_formats::validate_payload(validator.as_ref(), payload)?;
            Ok(payload.clone())
        },
    )
    .await
    .map_err(crate::timetable::domain_records::response_policy_error)?;
    tx.commit().await?;
    Ok(result)
}

pub async fn evaluate_habit(
    pool: &Pool,
    subject: &str,
    client_id: &str,
    consent: &watch_tower_core::policy::ConsentGrant,
    args: &Value,
) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    anyhow::ensure!(crate::store::lock_active_subject(&*tx,subject).await?, "subject is unavailable");
    let (write_grant, consent_version) = crate::store::lock_domain_consent(
        &tx,subject,client_id,domain,"records.write",Some(&consent.grant_id),
    ).await?;
    let (read_grant, _) =
        crate::store::lock_domain_consent(&tx,subject,client_id,domain,"records.read",None).await?;
    let result = crate::timetable::goal_followups::Evaluation {
        subject,
        domain,
        consent_client: client_id,
        consent_version,
        read_grant: Some(&read_grant),
        write_grant: Some(&write_grant),
    }
    .run(&tx, args)
    .await?;
    tx.commit().await?;
    Ok(result)
}

pub async fn domains(pool: &Pool) -> Result<Vec<String>> {
    Ok(pool.get().await?.query("SELECT domain_id FROM (SELECT DISTINCT domain_id FROM watch_tower.ingest_type WHERE enabled UNION SELECT DISTINCT domain_id FROM watch_tower.timetable_record_type UNION SELECT DISTINCT domain_id FROM watch_tower.series_profile) domains ORDER BY domain_id",&[]).await?
        .into_iter().map(|row|row.get(0)).collect())
}

pub async fn list_types(pool: &Pool, domain: Option<&str>) -> Result<Value> {
    Ok(Value::Array(type_entries(pool, domain, None).await?))
}

pub(crate) async fn describe_type(
    pool: &Pool, domain: &str, storage: &str, id: &str, version: Option<i32>,
) -> Result<Value> {
    type_entries(pool, Some(domain), Some((storage, id, version))).await?
        .pop().context("registered data type not found")
}

async fn type_entries(
    pool: &Pool, domain: Option<&str>, selection: Option<(&str, &str, Option<i32>)>,
) -> Result<Vec<Value>> {
    let db = pool.get().await?;
    let id = selection.map(|(_, id, _)| id);
    let includes = |storage| selection.is_none_or(|(selected, _, _)| selected == storage);
    let mut types = Vec::new();
    if includes("event") {
        let version = selection.and_then(|(_, _, version)| version);
        let rows = db.query(
            "SELECT t.domain_id,t.kind,t.schema_version,t.schema,t.unit,extract(epoch from t.retention)::bigint,t.quantity_field
         FROM watch_tower.ingest_type t WHERE t.enabled AND ($1::text IS NULL OR t.domain_id=$1)
           AND ($2::text IS NULL OR t.kind=$2) AND ($3::integer IS NULL OR t.schema_version=$3)
         ORDER BY t.domain_id,t.kind,CASE WHEN $2 IS NULL THEN t.schema_version ELSE -t.schema_version END
         LIMIT CASE WHEN $2 IS NOT NULL THEN 1 END",
            &[&domain,&id,&version],
        )
        .await?;
        types.extend(rows.iter().map(|row|json!({"storage":"event","domain_id":row.get::<_,String>(0),"kind":row.get::<_,String>(1),
        "schema_version":row.get::<_,i32>(2),"schema":row.get::<_,Value>(3),"unit":row.get::<_,String>(4),
        "retention_seconds":row.get::<_,i64>(5),"quantity_field":row.get::<_,Option<String>>(6)})));
    }
    if includes("record") {
        let record_rows = db.query(
        "SELECT id,domain_id,record_schema,unit,quantity_field,extract(epoch from retention)::bigint,
                plan_schema,requires_plan,allowed_responses,deduplicate_interval,confirm_once_per_plan,plan_item_policy,item_schema,
                correction_requires_approval,contract_version
           FROM watch_tower.timetable_record_type
          WHERE ($1::text IS NULL OR domain_id=$1)
            AND ($2::text IS NULL OR id=$2)
            AND id NOT LIKE 'generic_event_plan:%'
          ORDER BY domain_id,id",
        &[&domain,&id],
    ).await?;
    types.extend(record_rows.iter().map(|row|json!({
        "storage":"record","domain_id":row.get::<_,String>(1),"record_type":row.get::<_,String>(0),
        "schema":row.get::<_,Option<Value>>(2),"unit":row.get::<_,Option<String>>(3),
        "quantity_field":row.get::<_,Option<String>>(4),"retention_seconds":row.get::<_,i64>(5),
        "plan_schema":row.get::<_,Option<Value>>(6),"requires_plan":row.get::<_,bool>(7),
        "allowed_responses":row.get::<_,Option<Vec<String>>>(8),"deduplicate_interval":row.get::<_,bool>(9),
        "confirm_once_per_plan":row.get::<_,bool>(10),"plan_item_policy":row.get::<_,Option<Value>>(11),
        "item_schema":row.get::<_,Option<Value>>(12),"correction_requires_approval":row.get::<_,bool>(13),
        "contract_version":row.get::<_,i64>(14)
    })));
    }
    if includes("series") {
        let profiles = db.query(
        "SELECT domain_id,kind,unit,extract(epoch from retention)::bigint,sample_schema,requires_record,contract_version
           FROM watch_tower.series_profile WHERE ($1::text IS NULL OR domain_id=$1)
             AND ($2::text IS NULL OR kind=$2)
          ORDER BY domain_id,kind",
        &[&domain,&id],
    ).await?;
    types.extend(profiles.iter().map(|row|json!({
        "storage":"series","domain_id":row.get::<_,String>(0),"kind":row.get::<_,String>(1),
        "unit":row.get::<_,String>(2),"retention_seconds":row.get::<_,i64>(3),"schema":row.get::<_,Value>(4),
        "requires_record":row.get::<_,bool>(5),"contract_version":row.get::<_,i64>(6)
    })));
    }
    Ok(types)
}

pub async fn write_mcp_event(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let kind = required(args, "kind")?;
    let source_id = required(args, "source_id")?;
    let event_key = required(args, "event_key")?;
    for (name, value) in [
        ("domain_id", domain),
        ("kind", kind),
        ("source_id", source_id),
        ("event_key", event_key),
    ] {
        ensure_identifier(value, name).map_err(|(_, message)| anyhow::anyhow!(message))?;
    }
    let version = i32::try_from(
        args["schema_version"]
            .as_i64()
            .context("missing schema_version")?,
    )?;
    let occurred_at: DateTime<Utc> = args["occurred_at"]
        .as_str()
        .context("missing occurred_at")?
        .parse()?;
    let payload = args.get("payload").context("missing payload")?.clone();
    let plan_id = args
        .get("plan_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let event = Event {
        subject_id: subject.to_owned(),
        domain_id: domain.to_owned(),
        kind: kind.to_owned(),
        schema_version: version,
        source_id: source_id.to_owned(),
        event_key: event_key.to_owned(),
        occurred_at,
        payload,
        plan_id,
    };
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    anyhow::ensure!(crate::store::lock_active_subject(&*tx,subject).await?, "subject is unavailable");
    let rejection = |error: Rejection| error.into_error("payload does not match registered JSON Schema");
    admission::admit(&tx,std::slice::from_ref(&event)).await.map_err(|error| rejection(error.rejection))?;
    tx.commit().await?;
    drop(db);
    let stream = crate::jetstream::enqueue(pool, &event).await?;
    let mut result=json!({"status":"queued","stream":stream,"event_key":event.event_key});
    if args["include_trace"]==true {
        result["trace_id"]=json!(crate::jetstream::trace_id(pool,&event).await.ok().flatten());
    }
    Ok(result)
}

pub async fn read_events(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let kind = required(args, "kind")?;
    let start: DateTime<Utc> = args["start"].as_str().context("missing start")?.parse()?;
    let end: DateTime<Utc> = args["end"].as_str().context("missing end")?.parse()?;
    anyhow::ensure!(
        start < end && end - start <= chrono::Duration::days(31),
        "event query range must be within 31 days"
    );
    let limit = args["limit"].as_i64().unwrap_or(100).clamp(1, 1000);
    let offset = args["offset"].as_i64().unwrap_or(0).max(0);
    let client = pool.get().await?;
    let (events, truncated) =
        event_window(&**client, subject, domain, Some(kind), start..end, limit, offset).await?;
    Ok(json!({"events":events, "next_offset":truncated.then(||offset.saturating_add(limit))}))
}

pub(crate) async fn event_window(
    client: &impl tokio_postgres::GenericClient,
    subject: &str,
    domain: &str,
    kind: Option<&str>,
    range: std::ops::Range<DateTime<Utc>>,
    limit: i64,
    offset: i64,
) -> Result<(Vec<Value>, bool)> {
    let rows=client.query(
        "SELECT e.kind,e.schema_version,e.source_id,e.event_key,e.occurred_at,e.payload,link.plan_id FROM watch_tower.retained_ingest_event e
         LEFT JOIN watch_tower.timetable_plan_event_actual link
           ON (link.subject_id,link.domain_id,link.kind,link.source_id,link.event_key)=(e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key)
         WHERE e.subject_id=$1 AND e.domain_id=$2 AND ($3::text IS NULL OR e.kind=$3)
           AND e.occurred_at >= $4 AND e.occurred_at<$5
         ORDER BY e.occurred_at,e.kind,e.source_id,e.event_key LIMIT $6 OFFSET $7",
        &[&subject,&domain,&kind,&range.start,&range.end,&(limit+1),&offset],
    ).await?;
    let events = rows.iter().take(limit as usize).map(|r|json!({
        "kind":r.get::<_,String>(0),"schema_version":r.get::<_,i32>(1),
        "source_id":r.get::<_,String>(2),"event_key":r.get::<_,String>(3),
        "occurred_at":r.get::<_,DateTime<Utc>>(4),"payload":r.get::<_,Value>(5),
        "plan_id":r.get::<_,Option<String>>(6)
    })).collect();
    Ok((events, rows.len() as i64>limit))
}

pub(crate) async fn validate_event_plan(
    client: &impl tokio_postgres::GenericClient,
    event: &crate::jetstream::Event,
    plan_id: &str,
) -> std::result::Result<String, tokio_postgres::Error> {
    let row = client.query_one(
        "SELECT watch_tower.validate_event_plan_actual($1,$2,$3,$4,$5,$6,$7)",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,
          &event.event_key,&plan_id,&event.occurred_at],
    ).await?;
    Ok(row.get(0))
}

fn required<'a>(args: &'a Value, name: &str) -> anyhow::Result<&'a str> {
    Ok(args[name]
        .as_str()
        .with_context(|| format!("missing {name}"))?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TypeRequest {
    domain_id: String,
    kind: String,
    unit: String,
    retention_seconds: u64,
    schema: Value,
    #[serde(default)]
    quantity_field: Option<String>,
}

async fn register_type(
    State(state): State<StateData>,
    headers: HeaderMap,
    Json(request): Json<TypeRequest>,
) -> std::result::Result<Json<Value>, (StatusCode, String)> {
    admin(&state, &headers)?;
    register_type_shared(&state.pool, &request).await.map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceRequest {
    subject_id: String,
    domain_id: String,
    source_id: String,
    #[serde(default)]
    mqtt: bool,
    #[serde(default)]
    allowed_kinds: Vec<String>,
    #[serde(default)]
    allowed_series_kinds: Vec<String>,
    #[serde(default)]
    allowed_record_types: Vec<String>,
}

async fn register_source(
    State(state): State<StateData>,
    headers: HeaderMap,
    Json(request): Json<SourceRequest>,
) -> std::result::Result<([(axum::http::HeaderName, &'static str); 1], Json<Value>), (StatusCode, String)> {
    admin(&state, &headers)?;
    let mut client = state.pool.get().await.map_err(internal)?;
    let tx = client.transaction().await.map_err(internal)?;
    let registration = issue_source_with_publisher(
        &state.pool, &tx, &request, None, false,
        state.mqtt_broker.as_ref(), state.mqtt_bridge_token.as_deref().map(String::as_str),
    ).await?;
    tx.commit().await.map_err(internal)?;
    Ok(([(axum::http::header::CACHE_CONTROL, "no-store")], Json(registration)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DataSourceRequest {
    domain_id: String,
    source_id: String,
    #[serde(default)]
    mqtt: bool,
    #[serde(default)]
    allowed_kinds: Vec<String>,
    #[serde(default)]
    allowed_series_kinds: Vec<String>,
    #[serde(default)]
    allowed_record_types: Vec<String>,
}

impl DataSourceRequest {
    fn for_subject(self, subject_id: &str) -> SourceRequest {
        SourceRequest {
            subject_id: subject_id.to_owned(),
            domain_id: self.domain_id,
            source_id: self.source_id,
            mqtt: self.mqtt,
            allowed_kinds: self.allowed_kinds,
            allowed_series_kinds: self.allowed_series_kinds,
            allowed_record_types: self.allowed_record_types,
        }
    }
}

pub(crate) async fn register_data_source(
    pool: &Pool,
    subject: &str,
    identity: &watch_tower_core::policy::ExternalIdentity,
    expected_grant: &str,
    args: &Value,
) -> Result<Value> {
    let request: DataSourceRequest = serde_json::from_value(args.clone()).context("invalid source registration")?;
    let request = request.for_subject(subject);
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(crate::store::lock_active_subject(&*tx, subject).await?, "subject is unavailable");
    crate::store::lock_domain_consent(&tx, subject, &identity.client_id, &request.domain_id,
                                     "records.write", Some(expected_grant)).await?;
    ensure!(tx.query_opt(
        "SELECT 1 FROM watch_tower.identity_link
         WHERE (issuer,client_id,external_subject,subject_id)=($1,$2,$3,$4) AND revoked_at IS NULL
         FOR SHARE",
        &[&identity.issuer,&identity.client_id,&identity.subject,&subject],
    ).await?.is_some(), "source issuer identity is no longer active");
    let broker = request.mqtt.then(mqtt_broker::Broker::configured).flatten();
    let secret = request.mqtt.then(mqtt_bridge_secret).flatten();
    let registration = issue_source_with_publisher(
        pool, &tx, &request, Some((identity,expected_grant)), false, broker.as_ref(), secret.as_deref(),
    ).await
        .map_err(|(_, message)| anyhow::anyhow!(message))?;
    tx.commit().await?;
    Ok(registration)
}

async fn validate_source_scope(
    db: &impl tokio_postgres::GenericClient,
    request: &SourceRequest,
) -> std::result::Result<(), (StatusCode, String)> {
    ensure_identifier(&request.subject_id, "subject_id")?;
    ensure_identifier(&request.domain_id, "domain_id")?;
    ensure_identifier(&request.source_id, "source_id")?;
    let kind_count = request.allowed_kinds.len() + request.allowed_series_kinds.len()
        + request.allowed_record_types.len();
    if request.mqtt && request.allowed_kinds.is_empty() && request.allowed_series_kinds.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "MQTT requires at least one event or series kind".into()));
    }
    if !(1..=100).contains(&kind_count) {
        return Err((
            StatusCode::BAD_REQUEST,
            "allow 1 to 100 event, series, and record kinds in total".into(),
        ));
    }
    for kind in request.allowed_kinds.iter().chain(&request.allowed_series_kinds)
        .chain(&request.allowed_record_types)
    {
        ensure_identifier(kind, "kind")?;
    }
    let registered: bool = db
        .query_one(
            "SELECT NOT EXISTS (
                 SELECT unnest($2::text[])
                 EXCEPT SELECT kind FROM watch_tower.ingest_type WHERE domain_id=$1 AND enabled
             ) AND NOT EXISTS (
                 SELECT unnest($3::text[])
                 EXCEPT SELECT kind FROM watch_tower.series_profile WHERE domain_id=$1 AND write_adapter IS NULL
             ) AND NOT EXISTS (
                 SELECT unnest($4::text[])
                 EXCEPT SELECT id FROM watch_tower.timetable_record_type
                     WHERE domain_id=$1 AND write_adapter IS NULL AND record_schema IS NOT NULL
             )",
            &[&request.domain_id, &request.allowed_kinds, &request.allowed_series_kinds,
              &request.allowed_record_types],
        )
        .await
        .map_err(internal)?
        .get(0);
    if !registered {
        return Err((
            StatusCode::BAD_REQUEST,
            "all allowed event, series, and record kinds must already be registered for this domain".into(),
        ));
    }
    Ok(())
}

async fn issue_source_with_publisher(
    pool: &Pool,
    tx: &tokio_postgres::Transaction<'_>,
    request: &SourceRequest,
    delegation: Option<(&watch_tower_core::policy::ExternalIdentity, &str)>,
    reconnect: bool,
    broker: Option<&mqtt_broker::Broker>,
    secret: Option<&str>,
) -> std::result::Result<Value, (StatusCode, String)> {
    let mut registration = issue_source(tx, request, delegation, reconnect).await?;
    if request.mqtt {
        let (broker, secret) = broker.zip(secret).ok_or_else(mqtt_http::publisher_unavailable)?;
        let token = registration["token"].as_str().ok_or_else(|| internal("source token missing"))?;
        registration["mqtt"] = mqtt_http::provision_publisher(pool, tx, request, token, broker, secret).await?;
    }
    Ok(registration)
}

async fn issue_source(
    db: &impl tokio_postgres::GenericClient,
    request: &SourceRequest,
    delegation: Option<(&watch_tower_core::policy::ExternalIdentity, &str)>,
    reconnect: bool,
) -> std::result::Result<Value, (StatusCode, String)> {
    validate_source_scope(db, request).await?;
    let rng = SystemRandom::new();
    let mut secret = [0u8; 32];
    rng.fill(&mut secret).map_err(internal)?;
    let token = URL_SAFE_NO_PAD.encode(secret);
    let hash = digest::digest(&digest::SHA256, token.as_bytes())
        .as_ref()
        .to_vec();
    let (issuer, client, external, grant) = delegation.map_or((None,None,None,None), |(id, grant)| {
        (Some(id.issuer.as_str()),Some(id.client_id.as_str()),Some(id.subject.as_str()),Some(grant))
    });
    let changed = db.execute(
        "INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds,
            allowed_series_kinds,allowed_record_types,issuer,issuer_client_id,issuer_subject,write_grant_id)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
         ON CONFLICT(subject_id,domain_id,source_id) DO UPDATE
           SET token_hash=excluded.token_hash,allowed_kinds=excluded.allowed_kinds,
               allowed_series_kinds=excluded.allowed_series_kinds,
               allowed_record_types=excluded.allowed_record_types,enabled=true,created_at=now(),
               next_token_hash=NULL,rotation_expires_at=NULL,completed_rotation_hash=NULL,
                issuer=excluded.issuer,issuer_client_id=excluded.issuer_client_id,
                issuer_subject=excluded.issuer_subject,write_grant_id=excluded.write_grant_id
           WHERE $11::text IS NULL OR ($12 AND NOT ingest_source.enabled AND
             (ingest_source.issuer,ingest_source.issuer_client_id,ingest_source.issuer_subject)=
             (excluded.issuer,excluded.issuer_client_id,excluded.issuer_subject))",
        &[&hash,&request.subject_id,&request.domain_id,&request.source_id,&request.allowed_kinds,
          &request.allowed_series_kinds,&request.allowed_record_types,&issuer,&client,&external,&grant,&reconnect],
    ).await.map_err(|_| (StatusCode::CONFLICT,"could not register ingestion source".into()))?;
    if changed == 0 {
        return Err((StatusCode::CONFLICT,"ingestion source ID is already registered".into()));
    }
    Ok(json!({"subject_id":request.subject_id,"domain_id":request.domain_id,
        "source_id":request.source_id,"token":token,"warning":"Store this source token now; it cannot be retrieved again."}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeSource {
    subject_id: String,
    domain_id: String,
}
async fn revoke_source(
    State(state): State<StateData>,
    Path(source_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<RevokeSource>,
) -> std::result::Result<Json<Value>, (StatusCode, String)> {
    admin(&state, &headers)?;
    ensure_identifier(&request.subject_id, "subject_id")?;
    ensure_identifier(&request.domain_id, "domain_id")?;
    ensure_identifier(&source_id, "source_id")?;
    let changed=state.pool.get().await.map_err(internal)?.execute(
        "UPDATE watch_tower.ingest_source SET enabled=false,next_token_hash=NULL,rotation_expires_at=NULL,completed_rotation_hash=NULL WHERE subject_id=$1 AND domain_id=$2 AND source_id=$3 AND enabled",
        &[&request.subject_id,&request.domain_id,&source_id],
    ).await.map_err(internal)?;
    if changed == 0 {
        return Err((
            StatusCode::NOT_FOUND,
            "active ingestion source was not found".into(),
        ));
    }
    Ok(Json(json!({"status":"revoked","source_id":source_id})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EventRequest {
    kind: String,
    schema_version: i32,
    event_key: String,
    occurred_at: DateTime<Utc>,
    payload: Value,
    plan_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EventBatch {
    events: Vec<EventRequest>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum EventIntake {
    Batch(EventBatch),
    Single(EventRequest),
}

async fn ingest_event(
    State(state): State<StateData>,
    headers: HeaderMap,
    Json(request): Json<EventIntake>,
) -> std::result::Result<axum::response::Response, (StatusCode, String)> {
    use axum::response::IntoResponse;
    let hash = mqtt_http::ingest_source_hash(&state, &headers, "event").await?;
    let (requests, batch) = match request {
        EventIntake::Single(event) => (vec![event], false),
        EventIntake::Batch(batch) if (1..=500).contains(&batch.events.len()) => (batch.events, true),
        EventIntake::Batch(_) => {
            return Err((StatusCode::BAD_REQUEST, "event batches must contain 1 to 500 events".into()));
        }
    };
    let _permit=crate::workload::acquire(batch,&hash).map_err(|error|(StatusCode::TOO_MANY_REQUESTS,error.to_string()))?;
    let kinds: Vec<_> = requests.iter().map(|request| request.kind.clone()).collect();
    let trace = headers.get("x-watch-tower-include-trace").is_some_and(|value|value=="true");
    let response = ingest_authorized_events(&state.pool, &hash, requests, batch, trace).await;
    if let Err(error) = &response {
        let kinds: Vec<_> = kinds.iter().map(String::as_str).collect();
        source_failure::record(&state.pool,&hash,"event",&kinds,error.response.0,
            error.reason,error.rejected_kind.as_deref()).await;
    }
    match response {
        Ok(receipt) => Ok(receipt.into_response()),
        Err(error) if error.reason=="event_ingest_temporarily_unavailable" => Ok((
            StatusCode::SERVICE_UNAVAILABLE, [(axum::http::header::RETRY_AFTER,"2")],
            Json(json!({"code":error.reason,"retryable":true,"retry_after_seconds":2})),
        ).into_response()),
        Err(error) => Err(error.response),
    }
}

async fn ingest_authorized_events(
    pool: &Pool,
    hash: &[u8],
    requests: Vec<EventRequest>,
    batch: bool,
    trace: bool,
) -> std::result::Result<(StatusCode, Json<Value>), source_failure::RequestFailure> {
    let mut client = pool.get().await.map_err(internal)?;
    let tx = client.transaction().await.map_err(internal)?;
    let row = tx
        .query_opt(
            "SELECT subject_id,domain_id,source_id,allowed_kinds,coalesce(next_token_hash=$1,false)
               FROM watch_tower.lock_ingest_source($1)",
            &[&hash],
        )
        .await
        .map_err(internal)?
        .ok_or((StatusCode::UNAUTHORIZED, "invalid source token".into()))?;
    let subject_id: String = row.get(0);
    let domain_id: String = row.get(1);
    let source_id: String = row.get(2);
    let allowed: Vec<String> = row.get(3);
    let mut events = Vec::with_capacity(requests.len());
    for request in requests {
        if !allowed.contains(&request.kind) {
            return Err((StatusCode::FORBIDDEN, "source is not allowed to write this kind".into()).into());
        }
        ensure_identifier(&request.kind, "kind")?;
        ensure_identifier(&request.event_key, "event_key")?;
        let event = Event {
            subject_id: subject_id.clone(),
            domain_id: domain_id.clone(),
            source_id: source_id.clone(),
            kind: request.kind,
            schema_version: request.schema_version,
            event_key: request.event_key,
            occurred_at: request.occurred_at,
            payload: request.payload,
            plan_id: request.plan_id,
        };
        events.push(event);
    }
    let rotation_hash = row.get::<_,bool>(4).then_some(hash);
    admission::admit_with_token(&tx,&events,rotation_hash).await
        .map_err(|error| source_failure::RequestFailure {
            reason:error.rejection.code(),
            rejected_kind:Some(error.kind.to_owned()),
            response:admission_http_error(error.rejection,"payload does not match registered JSON Schema"),
        })?;
    let kinds: Vec<_> = events.iter().map(|event| event.kind.as_str()).collect();
    let keys: Vec<_> = events.iter().map(|event| event.event_key.as_str()).collect();
    tx.execute(
        "UPDATE watch_tower.ingest_event_key k SET authenticated_source=true
         FROM unnest($4::text[],$5::text[]) e(kind,event_key)
         WHERE (k.subject_id,k.domain_id,k.source_id,k.kind,k.event_key)=($1,$2,$3,e.kind,e.event_key)
           AND NOT k.authenticated_source",
        &[&subject_id,&domain_id,&source_id,&kinds,&keys],
    ).await.map_err(internal)?;
    // A retry can publish the same reservation after interrupted publication.
    tx.commit().await.map_err(internal)?;
    drop(client);
    let unavailable = |_error: anyhow::Error| source_failure::RequestFailure {
        response:(StatusCode::SERVICE_UNAVAILABLE,"event broker could not confirm admission".into()),
        reason:"event_ingest_temporarily_unavailable", rejected_kind:None,
    };
    let receipt = if batch {
        crate::jetstream::enqueue_many(pool, &events).await.map_err(unavailable)?;
        json!({"status":"queued","accepted":events.len()})
    } else {
        let event = &events[0];
        let stream = crate::jetstream::enqueue(pool, event).await.map_err(unavailable)?;
        let mut result=json!({"status":"queued","stream":stream,"event_key":event.event_key});
        if trace {
            result["trace_id"]=json!(crate::jetstream::trace_id(pool,event).await.ok().flatten());
        }
        result
    };
    Ok((StatusCode::ACCEPTED, Json(receipt)))
}

fn admission_http_error(error: Rejection, payload_message: &str) -> (StatusCode, String) {
    let status = match &error {
        Rejection::UnknownType => StatusCode::BAD_REQUEST,
        Rejection::Timestamp | Rejection::Payload | Rejection::Plan(_) | Rejection::Replay => StatusCode::UNPROCESSABLE_ENTITY,
        Rejection::Internal(_) => return internal(error.into_error(payload_message)),
    };
    (status, error.into_error(payload_message).to_string())
}

async fn source_scope(
    State(state): State<StateData>,
    headers: HeaderMap,
) -> std::result::Result<([(axum::http::HeaderName, &'static str); 1], Json<Value>), (StatusCode, String)> {
    let hash = source_token_hash(&headers)?;
    let source = state.pool.get().await.map_err(internal)?.query_opt(
        "SELECT s.subject_id,s.domain_id,s.source_id
           FROM watch_tower.ingest_source s
          WHERE (s.token_hash=$1 OR s.next_token_hash=$1) AND watch_tower.source_token_matches(s,$1) AND watch_tower.ingest_source_active(s)",
        &[&hash],
    ).await.map_err(internal)?
        .ok_or((StatusCode::UNAUTHORIZED,"invalid source token".into()))?;
    Ok(([(axum::http::header::CACHE_CONTROL,"no-store")],Json(json!({
        "subject_id":source.get::<_,&str>(0),
        "domain_id":source.get::<_,&str>(1),
        "source_id":source.get::<_,&str>(2)
    }))))
}

fn source_bearer(headers: &HeaderMap) -> std::result::Result<&str, (StatusCode, String)> {
    headers
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .filter(|v| v.len() >= 32)
        .ok_or((
            StatusCode::UNAUTHORIZED,
            "missing source bearer token".into(),
        ))
}

fn source_token_hash(headers: &HeaderMap) -> std::result::Result<Vec<u8>, (StatusCode, String)> {
    let bearer = source_bearer(headers)?;
    Ok(digest::digest(&digest::SHA256, bearer.as_bytes())
        .as_ref()
        .to_vec())
}

pub(crate) fn mcp_source_hash(headers: &HeaderMap) -> Result<Option<Vec<u8>>> {
    let mut values = headers.get_all("x-watch-tower-source-token").iter();
    let Some(token) = values.next() else { return Ok(None) };
    ensure!(values.next().is_none(), "expected one record source token");
    let token = token.to_str().context("invalid record source token")?;
    ensure!(token.len()==43 && token.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte==b'-' || byte==b'_'),
        "invalid record source token");
    Ok(Some(digest::digest(&digest::SHA256, token.as_bytes()).as_ref().to_vec()))
}

pub(crate) async fn lock_record_source(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    kind: &str,
    hash: Option<&[u8]>,
) -> Result<Option<String>> {
    let Some(hash) = hash else { return Ok(None) };
    let grant = tx.query_opt(
        "SELECT s.source_id FROM watch_tower.lock_ingest_source($1) s
         WHERE (s.subject_id,s.domain_id)=($2,$3) AND $4=ANY(s.allowed_record_types)",
        &[&hash,&subject,&domain,&kind],
    ).await?.context("record source is unavailable or not permitted for this scope")?;
    Ok(Some(grant.get(0)))
}

fn admin(state: &StateData, headers: &HeaderMap) -> std::result::Result<(), (StatusCode, String)> {
    let bearer = headers
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or_default();
    if bool::from(state.admin_token.as_bytes().ct_eq(bearer.as_bytes())) {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            "admin bearer token required".into(),
        ))
    }
}

pub(crate) fn ensure_identifier(value: &str, name: &str) -> std::result::Result<(), (StatusCode, String)> {
    if value.trim().is_empty() || value.len() > 160 || value.chars().any(char::is_control) {
        Err((StatusCode::BAD_REQUEST, format!("invalid {name}")))
    } else {
        Ok(())
    }
}
pub(crate) fn contains_ref(value: &Value) -> bool {
    match value {
        Value::Object(object) => object
            .iter()
            .any(|(key, value)| key == "$ref" || contains_ref(value)),
        Value::Array(values) => values.iter().any(contains_ref),
        _ => false,
    }
}
fn internal(error: impl std::fmt::Display) -> (StatusCode, String) {
    eprintln!("Watch Tower generic ingestion error: {error}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "ingestion service unavailable".into(),
    )
}

#[cfg(test)]
mod admission_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn registered_plan_response_policy_validates_record_creates_and_corrections() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let subject = "library-reader";
        pool.get().await?.execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
            &[&subject],
        ).await?;
        let domain = "new-library";
        let record_type = register_record_type(&pool, &json!({
            "domain_id":domain,"kind":"book-return","unit":"book","retention_seconds":86400,
            "schema":{"type":"object","required":["response"],
                      "properties":{"response":{"type":"string"},"condition":{"type":"string"}},"additionalProperties":false},
            "plan_schema":{"type":"object","required":["title","response_window"],
                "properties":{"title":{"type":"string"},"response_window":{"type":"object"},
                              "collection":{"type":"string"}},
                "additionalProperties":false},
            "requires_plan":true,"allowed_responses":["returned","extended"],"confirm_once_per_plan":true
        })).await?["record_type"].clone();
        let now = DateTime::<Utc>::from_timestamp(Utc::now().timestamp(), 0).context("fixture timestamp")?;
        let open = now - chrono::Duration::minutes(10);
        let close = now - chrono::Duration::minutes(5);
        let mut plan = json!({
            "domain_id":domain,"record_type":record_type,"operation":"create_plan",
            "request_key":"return-plan","planned_at":open,
            "payload":{"title":"Return borrowed book","response_window":{"opens_at":open,"closes_at":open}}
        });
        let invalid = write_plan(&pool, subject, "fixture", &plan, &Default::default()).await
            .expect_err("plan windows need positive length");
        assert!(invalid.to_string().contains("positive length"), "{invalid:#}");
        plan["payload"]["response_window"]["closes_at"] = json!(close);
        let created_plan = write_plan(&pool, subject, "fixture", &plan, &Default::default()).await?;
        let db = pool.get().await?;
        let missing_window = db.execute(
            "UPDATE watch_tower.timetable_plan SET payload=payload-'response_window'
             WHERE (subject_id,domain_id,id)=($1,$2,$3)",
            &[&subject,&domain,&created_plan["id"].as_str().unwrap()],
        ).await.expect_err("registered confirmation policy requires a window on every plan");
        assert_eq!(missing_window.as_db_error().unwrap().message(), "plan response window is required");
        let original_request = plan.clone();
        plan["operation"] = json!("update_plan");
        plan["id"] = created_plan["id"].clone();
        plan["expected_revision"] = json!(1);
        plan["payload"]["title"] = json!("Return library book");
        let plan = write_plan(&pool, subject, "fixture-plan-editor", &plan, &Default::default()).await?;
        assert_eq!(plan["revision"], 2);
        let replay = write_plan(&pool, subject, "fixture-retry", &original_request, &Default::default()).await?;
        assert_eq!(replay["id"], plan["id"]);
        assert_eq!(replay["revision"], 1);
        assert_eq!(replay["status"], "replayed");
        let mut conflicting = original_request;
        conflicting["payload"]["title"] = json!("Different plan");
        assert!(write_plan(&pool, subject, "fixture", &conflicting, &Default::default()).await.is_err());
        let mut record = json!({
            "domain_id":domain,"record_type":record_type,"operation":"create_record",
            "request_key":"book-return","occurred_at":open,"payload":{"response":"returned"},
            "source_identity":{"source_id":"library-scanner","source_record_id":"return-1"}
        });
        let missing = write_record(&pool, subject, "fixture", &record).await
            .expect_err("record type requires a linked plan");
        assert!(missing.to_string().contains("requires a Timetable plan"), "{missing:#}");
        record["plan_id"] = plan["id"].clone();
        record["payload"]["response"] = json!("other");
        let unsupported = write_record(&pool, subject, "fixture", &record).await
            .expect_err("unregistered response");
        assert!(unsupported.to_string().contains("unsupported record response"), "{unsupported:#}");
        record["payload"]["response"] = json!("returned");
        record["occurred_at"] = json!(close);
        let late = write_record(&pool, subject, "fixture", &record).await
            .expect_err("window excludes the closing instant");
        assert!(late.to_string().contains("outside the plan response window"), "{late:#}");
        record["occurred_at"] = json!(open);
        let accepted = write_record(&pool, subject, "fixture", &record).await?;
        assert_eq!(write_record(&pool, subject, "fixture", &record).await?["id"], accepted["id"]);
        record["occurred_at"] = json!(close);
        let late_retry = write_record(&pool, subject, "fixture", &record).await
            .expect_err("a replay must still be within the response window");
        assert!(late_retry.to_string().contains("outside the plan response window"));
        record["occurred_at"] = json!(open + chrono::Duration::seconds(1));
        assert_eq!(write_record(&pool, subject, "fixture", &record).await?["status"], "replayed");
        record["request_key"] = json!("other-client-key");
        let retry = write_record(&pool, subject, "fixture-other-client", &record).await?;
        assert_eq!(retry["id"], accepted["id"]);
        assert_eq!(retry["status"], "replayed");
        record["payload"]["response"] = json!("extended");
        let conflict = write_record(&pool, subject, "fixture-other-client", &record).await
            .expect_err("the plan already has a different response");
        assert!(conflict.to_string().contains("different confirmed fact"), "{conflict:#}");
        let mut deletion = json!({
            "domain_id":domain,"record_type":record_type,"operation":"delete_plan",
            "id":plan["id"],"expected_revision":2
        });
        assert!(write_plan(&pool, subject, "fixture", &deletion, &Default::default()).await.is_err());
        let link = db.query_one(
            "SELECT r.plan_revision,p.actor_id,p.operation,r.occurred_at,h.actor_id,
                    h.snapshot->>'source', h.snapshot->>'source_record_id' FROM watch_tower.record r
             JOIN watch_tower.timetable_plan_revision p ON (p.subject_id,p.domain_id,p.plan_id,p.revision)=
               (r.subject_id,r.domain_id,r.timetable_plan_id,r.plan_revision)
             JOIN watch_tower.record_revision h ON (h.subject_id,h.domain_id,h.record_id,h.revision)=
               (r.subject_id,r.domain_id,r.id,1)
             WHERE (r.subject_id,r.domain_id,r.id)=($1,$2,$3)",
            &[&subject,&domain,&accepted["id"].as_str().unwrap()],
        ).await?;
        assert_eq!(link.get::<_, i64>(0),2);
        assert_eq!(link.get::<_, &str>(1),"fixture-plan-editor");
        assert_eq!(link.get::<_, &str>(2),"corrected");
        assert_eq!(link.get::<_, DateTime<Utc>>(3), open);
        assert_eq!(link.get::<_, &str>(4), "fixture");
        assert_eq!(link.get::<_, &str>(5), "library-scanner");
        assert_eq!(link.get::<_, &str>(6), "return-1");
        let mut patch = json!({
            "domain_id":domain,"record_type":record_type,"operation":"update_record",
            "id":accepted["id"],"expected_revision":1,"occurred_at":close,"payload":{"response":"extended"}
        });
        assert!(write_record(&pool, subject, "fixture", &patch).await.is_err());
        patch["occurred_at"] = json!(open+chrono::Duration::seconds(1));
        assert_eq!(write_record(&pool, subject, "fixture", &patch).await?["revision"], 2);
        record["payload"]["response"] = json!("returned");
        assert_eq!(
            write_record(&pool, subject, "fixture-other-client", &record).await?,
            json!({"id":accepted["id"],"revision":1,"status":"replayed"})
        );
        patch["operation"] = json!("delete_record");
        patch["expected_revision"] = json!(2);
        write_record(&pool, subject, "fixture", &patch).await?;
        deletion["expected_revision"] = json!(2);
        assert_eq!(write_plan(&pool, subject, "fixture-plan-editor", &deletion, &Default::default()).await?["revision"],3);

        db.batch_execute(r#"
            INSERT INTO watch_tower.plan_source_adapter(id,response_policy,definition_policy)
            VALUES ('circulation', '{
                "record_id_from_plan":true,
                "request_namespace":"circulation",
                "payload_fields":{"record_id":"loan_id","occurred_at":"checked_in_at"},
                "source":"library-desk"
            }','{"schema":{"type":"object","required":["collection"],
                           "properties":{"collection":{"type":"string","default":"general"}}}}');
            CREATE TABLE public.fixture_plan_response_journal (input jsonb);
            CREATE FUNCTION public.fixture_plan_response(input jsonb) RETURNS jsonb LANGUAGE sql AS $$
                INSERT INTO public.fixture_plan_response_journal VALUES (input) RETURNING 'null'::jsonb;
            $$;
            INSERT INTO watch_tower.record_lifecycle_consumer(id,journal_handler)
            VALUES ('fixture-plan-journal','public.fixture_plan_response(jsonb)');
            INSERT INTO watch_tower.plan_response_journal_subscription(source_adapter,consumer)
            VALUES ('circulation','fixture-plan-journal');
        "#).await?;
        db.execute(
            "UPDATE watch_tower.timetable_record_type SET confirm_once_per_plan=false
             WHERE (id,domain_id)=($1,$2)",
            &[&record_type.as_str().unwrap(),&domain],
        ).await?;
        db.execute(
            "INSERT INTO watch_tower.timetable_plan
                 (subject_id,domain_id,id,request_key,record_type,planned_at,payload,source_adapter)
             SELECT subject_id,domain_id,'loan-desk','loan-desk',record_type,planned_at,payload,'circulation'
             FROM watch_tower.timetable_plan WHERE (subject_id,domain_id,id)=($1,$2,$3)",
            &[&subject,&domain,&plan["id"].as_str().unwrap()],
        ).await?;
        db.execute(
            "UPDATE watch_tower.plan_source_adapter SET read_policy=$1
             WHERE id='circulation'", &[&json!({
                 "domain":"new-library",
                 "requires_binding":true,"response_field":"response","owner_binding_type":"library.account",
                 "states":{"returned":"completed"}
             })],
        ).await?;
        db.execute(
            "INSERT INTO watch_tower.plan_source_identity(subject_id,domain_id,plan_id,source_adapter,source_owner,request_key)
             VALUES ($1,$2,'loan-desk','circulation','library-owner','loan-desk-owner')",
            &[&subject,&domain],
        ).await?;
        let wrong_binding = crate::store::AccountBindings::from([
            ("other.account".into(), "library-owner".into()),
        ]);
        let bindings = crate::store::AccountBindings::from([
            ("library.account".into(), "library-owner".into()),
            ("other.account".into(), "someone-else".into()),
        ]);
        let desk_edit = json!({
            "domain_id":domain,"record_type":record_type,"operation":"update_plan",
            "id":"loan-desk","expected_revision":1,"planned_at":open + chrono::Duration::minutes(4),
            "payload":{"title":"Return at the desk","response_window":{"opens_at":open,"closes_at":close}}
        });
        assert!(write_plan(&pool, subject, "fixture", &desk_edit, &wrong_binding).await.is_err());
        let edited_desk_plan = write_plan(&pool, subject, "fixture", &desk_edit, &bindings).await?;
        assert_eq!(edited_desk_plan["revision"],2);
        let collection: String = db.query_one(
            "SELECT payload->>'collection' FROM watch_tower.timetable_plan
             WHERE (subject_id,domain_id,id)=($1,$2,'loan-desk')",
            &[&subject,&domain],
        ).await?.get(0);
        assert_eq!(collection, "general");
        record["plan_id"] = json!("loan-desk");
        record.as_object_mut().unwrap().remove("source_identity");
        let wrong = write_registered_record(&pool, subject, "fixture", &record, &wrong_binding)
            .await.expect_err("a different account binding must not confirm the plan");
        assert!(wrong.to_string().contains("plan is not available to this account"));
        let mut with_items = record.clone();
        with_items["items"] = json!([{"payload":{"book":"fixture"}}]);
        let items_error = write_registered_record(&pool, subject, "fixture", &with_items, &bindings).await
            .expect_err("plan response may not silently discard record items");
        assert!(items_error.to_string().contains("do not accept record items"));
        record["payload"]["condition"] = json!("good");
        let desk = write_registered_record(&pool, subject, "fixture:desk", &record, &bindings).await?;
        assert_eq!(desk, json!({"id":"loan-desk","revision":1,"status":"created"}));
        record["occurred_at"] = json!(open + chrono::Duration::seconds(2));
        let retry = write_registered_record(&pool, subject, "fixture:retry", &record, &bindings).await?;
        assert_eq!(retry, json!({"id":"loan-desk","revision":1,"status":"replayed"}));
        record["payload"]["condition"] = json!("damaged");
        let different = write_registered_record(&pool, subject, "fixture:retry", &record, &bindings).await
            .expect_err("a retry cannot change additional response fields");
        assert!(different.to_string().contains("different confirmed fact"), "{different:#}");
        let journal = db.query("SELECT input FROM public.fixture_plan_response_journal",&[]).await?;
        assert_eq!(journal.len(),1);
        let event: Value=journal[0].get(0);
        assert_eq!(event["domain_id"],domain);
        assert_eq!(event["record_id"],"loan-desk");
        assert_eq!(event["operation"],"confirmed");
        assert_eq!(event["actor_id"],"fixture:desk");
        let saved = db.query_one(
            "SELECT r.payload,r.source,r.idempotency_key,h.actor_id,
                    (SELECT count(*) FROM watch_tower.state_machine_journal e
                     WHERE (e.subject_id,e.actor_id,e.correlation_id)=(r.subject_id,h.actor_id,r.id))
             FROM watch_tower.record r
             JOIN watch_tower.record_revision h
                 ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(r.subject_id,r.domain_id,r.id,1)
             WHERE (r.subject_id,r.domain_id,r.id)=($1,$2,'loan-desk')",
            &[&subject,&domain],
        ).await?;
        assert_eq!(saved.get::<_, Value>(0),json!({
            "loan_id":"loan-desk","response":"returned","condition":"good",
            "checked_in_at":open + chrono::Duration::seconds(1)
        }));
        assert_eq!(saved.get::<_, &str>(1),"library-desk");
        assert_eq!(saved.get::<_, &str>(2),"circulation:loan-desk");
        assert_eq!(saved.get::<_, &str>(3),"fixture:desk");
        assert_eq!(saved.get::<_, i64>(4),0);
        let date = open.date_naive();
        let range = json!({"start":date,"end":date});
        let timeline = crate::timetable::domain_records::timeline(&pool,subject,domain,&bindings,&range).await?;
        assert!(!timeline["plans"].as_array().unwrap().iter().any(|plan|plan["id"]=="loan-desk"));
        db.execute(
            "INSERT INTO watch_tower.plan_source_binding(subject_id,domain_id,plan_id,source_adapter)
             VALUES ($1,$2,'loan-desk','circulation')",
            &[&subject,&domain],
        ).await?;
        let hidden = crate::timetable::domain_records::timeline(&pool,subject,domain,&wrong_binding,&range).await?;
        assert!(!hidden["plans"].as_array().unwrap().iter().any(|plan|plan["id"]=="loan-desk"));
        let timeline = crate::timetable::domain_records::timeline(&pool,subject,domain,&bindings,&range).await?;
        let plan = timeline["plans"].as_array().unwrap().iter().find(|plan|plan["id"]=="loan-desk")
            .context("bound source plan is missing")?;
        assert_eq!(plan["actual_id"],"loan-desk");
        assert_eq!(plan["state"],"completed");
        let health = crate::timetable::domain_records::timeline(&pool,subject,"health",&Default::default(),&range).await?;
        assert!(!health["plans"].as_array().unwrap().iter().any(|plan|plan["id"]=="loan-desk"));

        db.execute(
            "UPDATE watch_tower.timetable_record_type SET retention='7 minutes' WHERE domain_id=$1",
            &[&domain],
        ).await?;
        record["occurred_at"] = json!(open + chrono::Duration::minutes(4));
        let replacement = write_registered_record(&pool, subject, "fixture:desk", &record, &bindings).await?;
        assert_eq!(replacement["status"],"created");
        assert_ne!(replacement["id"],"loan-desk");
        let replacement_id = replacement["id"].as_str().context("replacement ID")?;
        let replay = write_registered_record(&pool, subject, "fixture:retry", &record, &bindings).await?;
        assert_eq!(replay,json!({"id":replacement_id,"revision":1,"status":"replayed"}));
        let completion = db.query_one(
            "SELECT c.actual_id,r.plan_actual_released,h.snapshot->>'timetable_plan_id'
             FROM watch_tower.timetable_plan_completion c
             JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=(c.subject_id,c.domain_id,'loan-desk')
             JOIN watch_tower.record_revision h
               ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(r.subject_id,r.domain_id,r.id,1)
             WHERE (c.subject_id,c.domain_id,c.plan_id)=($1,$2,'loan-desk')",
            &[&subject,&domain],
        ).await?;
        assert_eq!(completion.get::<_, &str>(0),replacement_id);
        assert!(completion.get::<_, bool>(1));
        assert_eq!(completion.get::<_, &str>(2),"loan-desk");
        let journal_record: String = db.query_one(
            "SELECT input->>'record_id' FROM public.fixture_plan_response_journal WHERE input->>'record_id'=$1",
            &[&replacement_id],
        ).await?.get(0);
        assert_eq!(journal_record,replacement_id);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn record_registration_replaces_only_the_current_record_schema() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let subject = "schema-check-owner";
        pool.get().await?.execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
            &[&subject],
        ).await?;
        let domain = "schema-check";
        let kind = "exercise.practice";
        let registration = |field: &str| json!({
            "domain_id":domain,"kind":kind,"unit":"count","retention_seconds":86400,
            "schema":{"type":"object","required":[field],"properties":{(field):{"type":"integer"}},
                      "additionalProperties":false}
        });
        let first = register_record_type(&pool, &registration("minutes")).await?;
        let current = register_record_type(&pool, &registration("duration_seconds")).await?;
        assert_eq!(first["record_type"], current["record_type"]);
        assert!(current.get("schema_version").is_none());
        let event = register_type_mcp(&pool, &registration("event_value"), "fixture").await?;
        assert_eq!(event["schema_version"], 1);
        assert!(event.get("record_type").is_none());
        let types = list_types(&pool, Some(domain)).await?;
        let records: Vec<_> = types.as_array().context("expected registered types")?
            .iter().filter(|entry| entry["storage"] == "record").collect();
        assert_eq!(records.len(), 1, "{types}");
        assert_eq!(records[0]["schema"], current["schema"]);
        assert!(records[0].get("schema_version").is_none());

        let occurred_at = DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("fixture timestamp")?;
        let input = |payload| json!({
            "operation":"create_record","domain_id":domain,"record_type":current["record_type"],
            "request_key":"schema-check-record","occurred_at":occurred_at,"payload":payload
        });
        let rejected = write_record(&pool, subject, "fixture", &input(json!({"minutes":5})))
            .await.expect_err("obsolete record shape must be rejected");
        assert!(rejected.to_string().contains("registered JSON Schema"), "{rejected:#}");
        let created = write_record(&pool, subject, "fixture", &input(json!({"duration_seconds":300}))).await?;
        assert_eq!(created["status"], "created");
        assert_eq!(current["record_type"], kind);
        let mut sibling = registration("minutes");
        sibling["domain_id"] = json!("schema-sibling");
        let sibling = register_record_type(&pool, &sibling).await?;
        assert_eq!(sibling["record_type"], kind);
        let mut sibling_record = input(json!({"minutes":5}));
        sibling_record["domain_id"] = json!("schema-sibling");
        assert_eq!(write_record(&pool, subject, "fixture", &sibling_record).await?["status"], "created");
        sibling_record["payload"] = json!({"duration_seconds":300});
        assert!(write_record(&pool, subject, "fixture", &sibling_record).await.is_err());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn filtered_event_habits_count_and_sum_visible_events() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let mut headers = HeaderMap::new();
        headers.insert("Authorization", "Bearer fixture-admin".parse()?);
        let Json(registered) = register_type(
            State(StateData {
                pool: pool.clone(),
                admin_token: Arc::new("fixture-admin".into()),
                mqtt_bridge_token: None,
                mqtt_broker: None,
            }),
            headers,
            Json(TypeRequest {
                domain_id: "reading".into(),
                kind: "reading.session".into(),
                unit: "seconds".into(),
                retention_seconds: 86_400 * 10,
                schema: json!({"type":"object","properties":{"seconds":{"type":"integer"}}}),
                quantity_field: Some("seconds".into()),
            }),
        )
        .await
        .map_err(|(status, message)| anyhow::anyhow!("{status}: {message}"))?;
        let client = pool.get().await?;
        client.batch_execute(
            r#"INSERT INTO watch_tower.subject(id,timezone) VALUES ('reader','UTC'),('other-reader','UTC');
             INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
             VALUES ('reading-test-write','reader','reading-agent','records.write',1,'operator');
             INSERT INTO watch_tower.ingest_event
                (subject_id,domain_id,kind,schema_version,source_id,event_key,occurred_at,payload)
             SELECT subject,'reading','reading.session',1,source,key,now()-age,payload::jsonb
               FROM (VALUES
                ('reader','device','one',interval '1 day','{"seconds":600,"category":"paper"}'),
                ('reader','agent','two',interval '1 day','{"seconds":800,"category":"book"}'),
                ('reader','device','three',interval '1 day','{"seconds":750,"category":"feed"}'),
                ('reader','agent','four',interval '1 day','{"seconds":300,"category":"book"}'),
                ('reader','agent','five',interval '1 day','{"category":"paper"}'),
                ('other-reader','device','one',interval '1 day','{"seconds":600,"category":"paper"}'),
                ('reader','device','expired',interval '11 days','{"seconds":600,"category":"paper"}')
               ) AS fixture(subject,source,key,age,payload)"#,
        ).await?;
        let date = Utc::now().date_naive();
        let start = date - chrono::Duration::days(11);
        let filter =
            "has(data.seconds) && data.seconds >= 600 && data.category in ['book', 'paper']";
        for aggregation in ["event_count", "event_sum"] {
            create_habit(&pool, "reader", &json!({
                "domain_id":"reading","kind":"reading.session","aggregation":aggregation,
                "quantity_field":"seconds","title":aggregation,"cadence":"daily","target_value":1,
                "timezone":"UTC","starts_on":start,"filter":filter
            })).await?;
        }
        let timetable = read_habits(
            &pool,
            "reader",
            &json!({"domain_id":"reading","start":start,"end":date}),
        )
        .await?;
        let plan_types: Vec<String> = client.query_one(
            "SELECT array_agg(DISTINCT record_type) FROM watch_tower.timetable_goal_rule
             WHERE (domain_id,ingest_kind)=('reading','reading.session')",
            &[],
        ).await?.get(0);
        assert_eq!(plan_types, [registered["event_plan_record_type"].as_str().unwrap()]);
        register_type_mcp(&pool, &json!({
            "domain_id":"study","kind":"study.focus_session","unit":"seconds",
            "retention_seconds":86400,"quantity_field":"seconds",
            "schema":{"type":"object","properties":{"seconds":{"type":"integer"}}}
        }), "fixture").await?;
        let study_habit = create_habit(&pool, "reader", &json!({
            "domain_id":"study","kind":"study.focus_session","aggregation":"event_sum",
            "quantity_field":"seconds","title":"Study duration","cadence":"daily","target_value":60,
            "timezone":"UTC","starts_on":date
        })).await?;
        assert!(study_habit["recurring_action_id"].is_string());
        let wrong_quantity = create_habit(&pool, "reader", &json!({
            "domain_id":"study","kind":"study.focus_session","aggregation":"event_sum",
            "quantity_field":"minutes","title":"Study duration","cadence":"daily","target_value":60,
            "timezone":"UTC","starts_on":date
        })).await.expect_err("sum habits must use the registered event quantity");
        assert!(wrong_quantity.to_string().contains("quantity_field does not match"));
        let items = timetable["items"].as_array().context("expected habits")?;
        assert_eq!(items.len(), 2);
        for item in items {
            let expected = if item["aggregation"] == "event_count" {
                2
            } else {
                1400
            };
            assert_eq!(item["filter"], filter);
            assert!(item.get("source").is_none());
            assert_eq!(item["periods"][0]["actual"], 0);
            let total: i64 = item["periods"]
                .as_array()
                .context("expected periods")?
                .iter()
                .map(|period| period["actual"].as_i64().unwrap())
                .sum();
            assert_eq!(total, expected, "{item}");
        }
        Ok(())
    }
}
