#[cfg(test)]
use std::sync::Arc;

use crate::{
    cloud_wearables, wearable_oauth, wearable_sync, wearables,
};
use anyhow::{bail, ensure, Context, Result};
#[cfg(test)]
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};

pub struct App {
    pub db: Pool,
    pub read_token: String,
    pub control_token: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    Read,
    Control,
}

#[cfg(test)]
pub async fn handle(
    State(app): State<Arc<App>>,
    Path(surface): Path<String>,
    headers: HeaderMap,
    Json(message): Json<Value>,
) -> Response {
    let surface = match surface.as_str() {
        "wearable-read" => Surface::Read,
        "wearable-control" => Surface::Control,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    if headers.get("Origin").is_some_and(|origin| {
        !origin.to_str().is_ok_and(wearable_oauth::is_portal_origin)
    }) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let supplied = headers
        .get("Authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default();
    let subject = match wearable_oauth::authenticate(&app.db, supplied, surface == Surface::Control).await {
        Ok(Some(subject)) => subject,
        Ok(None) => return StatusCode::UNAUTHORIZED.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let id = message["id"].clone();
    let method = message["method"].as_str().unwrap_or_default();
    if message["jsonrpc"] != "2.0"
        || method.is_empty()
        || (!id.is_null() && !id.is_number() && !id.is_string())
    {
        return rpc_error(id, -32600, "Invalid request");
    }
    if id.is_null() {
        return StatusCode::ACCEPTED.into_response();
    }
    let output = match method {
        "initialize" => {
            let offered = message["params"]["protocolVersion"]
                .as_str()
                .unwrap_or_default();
            let version = match offered {
                "2025-03-26" | "2025-06-18" | "2025-11-25" => offered,
                _ => "2025-06-18",
            };
            json!({
                "protocolVersion": version, "capabilities": { "tools": {} },
                "serverInfo": { "name": "watch-tower-connectors", "version": env!("CARGO_PKG_VERSION") }
            })
        }
        "ping" => json!({}),
        "tools/list" => {
            json!({ "tools": wearable_tools(surface) })
        }
        "tools/call" => {
            let params = &message["params"];
            let Some(tool) = params["name"].as_str() else {
                return rpc_error(id, -32602, "Missing tool name");
            };
            let result = scoped_call(&app.db, surface, &subject, tool, &params["arguments"]).await;
            match result {
                Ok(value) => json!({
                    "content": [{"type": "text", "text": value.to_string()}],
                    "structuredContent": value
                }),
                Err(error) => {
                    let message = if error.downcast_ref::<tokio_postgres::Error>().is_some() {
                        "connector storage unavailable".to_owned()
                    } else {
                        error.to_string()
                    };
                    json!({ "isError": true, "content": [{"type": "text", "text": message}] })
                }
            }
        }
        _ => return rpc_error(id, -32601, "Method not found"),
    };
    Json(json!({ "jsonrpc": "2.0", "id": id, "result": output })).into_response()
}

#[cfg(test)]
fn rpc_error(id: Value, code: i32, message: &str) -> Response {
    Json(json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } }))
        .into_response()
}

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    json!({
        "name": name, "description": description,
        "inputSchema": { "type": "object", "properties": properties,
                         "required": required, "additionalProperties": false }
    })
}

fn schedule_tool() -> Value {
    let timestamp = json!({"type":"string","format":"date-time"});
    tool(
        "schedule_cloud_sync",
        "Queue a historical date range and enable recurring sync.",
        json!({
            "provider":{"type":"string"}, "start":timestamp, "end":timestamp
        }),
        &["provider"],
    )
}

#[cfg(test)]
fn wearable_tools(surface: Surface) -> Vec<Value> {
    let provider = json!({"provider":{"type":"string"}});
    if surface == Surface::Control {
        return vec![
            schedule_tool(),
            tool(
                "connect_cloud_oauth",
                "Start linking your cloud health account in a browser.",
                provider.clone(),
                &["provider"],
            ),
            tool(
                "revoke_cloud_device",
                "Delete your provider connection and imported wearable records.",
                provider,
                &["provider"],
            ),
        ];
    }
    list(surface)
        .into_iter()
        .filter(|tool| {
            matches!(
                tool["name"].as_str(),
                Some(
                    "cloud_device_status"
                        | "wearable_samples"
                        | "wearable_series"
                        | "wearable_daily"
                        | "wearable_sessions"
                        | "wearable_fit_details"
                        | "wearable_goals"
                        | "polar_physical_info"
                )
            )
        })
        .collect()
}

pub async fn scoped_call(
    pool: &Pool,
    surface: Surface,
    subject: &str,
    name: &str,
    arguments: &Value,
) -> Result<Value> {
    match (surface, name) {
        (Surface::Read, "cloud_device_status") => {
            wearable_sync::status(
                pool,
                subject,
                args::<cloud_wearables::Request>(arguments)?.provider,
            )
            .await
        }
        (Surface::Read, "device_status") => {
            let request = if arguments.is_null() {
                wearables::DeviceSource::default()
            } else {
                args(arguments)?
            };
            wearables::status_for(pool, subject, request.mobile_provider()?).await
        }
        (Surface::Read, "wearable_samples") => {
            wearables::records_for(pool, subject, args(arguments)?, false).await
        }
        (Surface::Read, "wearable_series") => {
            crate::wearable_series::query(pool, subject, args(arguments)?).await
        }
        (Surface::Read, "wearable_sessions") => sessions(pool, subject, arguments).await,
        (Surface::Read, "wearable_daily") => {
            wearables::daily_for(pool, subject, args(arguments)?).await
        }
        (Surface::Read, "wearable_fit_details") => {
            crate::wearable_fit_details::query(pool, subject, args(arguments)?).await
        }
        (Surface::Read, "wearable_goals") => crate::samsung_goals::query(pool, subject).await,
        (Surface::Read, "polar_physical_info") => {
            crate::wearable_webhook_documents::current_polar_physical_info(pool, subject).await
        }
        (Surface::Control, "connect_cloud_oauth") => {
            wearable_oauth::begin(
                pool,
                subject,
                args::<cloud_wearables::Request>(arguments)?.provider,
            )
            .await
        }
        (Surface::Control, "request_oura_due_sync") => {
            let slot = arguments
                .get("slot_at")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("missing Oura UTC slot"))?;
            let slot_at = DateTime::parse_from_rfc3339(slot)?.with_timezone(&Utc);
            let queued = wearable_sync::request_oura_due_sync(pool, subject, slot_at).await?;
            Ok(
                json!({"state": if queued { "queued" } else { "already_queued_or_disconnected" }, "slot_at": slot_at}),
            )
        }
        (Surface::Control, "sync_cloud_device") => {
            let provider = args::<cloud_wearables::Request>(arguments)?.provider;
            wearable_sync::sync_now(pool, subject, provider).await
        }
        (Surface::Control, "schedule_cloud_sync") => {
            wearable_sync::schedule(pool, subject, args(arguments)?).await
        }
        (Surface::Control, "issue_health_connect_lease") => {
            let request = if arguments.is_null() {
                wearables::DeviceSource::default()
            } else {
                args(arguments)?
            };
            let expected = request
                .expected_generation
                .as_deref()
                .map(str::parse::<i64>)
                .transpose()
                .context("invalid device connection generation")?;
            ensure!(
                expected.is_none_or(|value| request.require_active && value > 0),
                "a positive generation requires an active connection"
            );
            if request.require_active {
                wearables::issue_active_lease_for(
                    pool,
                    subject,
                    request.mobile_provider()?,
                    expected,
                )
                .await
            } else {
                wearables::issue_lease_for(pool, subject, request.mobile_provider()?).await
            }
        }
        (Surface::Control, "commit_health_connect_snapshot") => {
            let snapshot: wearables::Snapshot = args(arguments)?;
            let provider = snapshot.mobile_provider()?;
            wearables::commit_for(pool, subject, provider, snapshot).await
        }
        (Surface::Control, "revoke_health_connect") => {
            let request = if arguments.is_null() {
                wearables::DeviceSource::default()
            } else {
                args(arguments)?
            };
            wearables::revoke_for(pool, subject, request.mobile_provider()?).await
        }
        (Surface::Control, "revoke_cloud_device") => {
            let provider = args::<cloud_wearables::Request>(arguments)?.provider;
            if matches!(provider, cloud_wearables::Provider::Garmin) {
                return crate::garmin_push::disconnect(pool, subject).await;
            }
            wearables::revoke_for(pool, subject, provider.slug()).await
        }
        _ => bail!("tool unavailable on this wearable surface"),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteRequest {
    route: crate::samsung_routes::Query,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GoogleRouteRequest {
    google_route: crate::google_workout_tcx::RouteQuery,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkoutSamplesRequest {
    samples: crate::garmin_workouts::Query,
}

async fn sessions(pool: &Pool, subject: &str, arguments: &Value) -> Result<Value> {
    if arguments.get("route").is_some() {
        return crate::samsung_routes::query(pool, subject, args::<RouteRequest>(arguments)?.route)
            .await;
    }
    if arguments.get("google_route").is_some() {
        return crate::google_workout_tcx::query_route(
            pool,
            subject,
            args::<GoogleRouteRequest>(arguments)?.google_route,
        )
        .await;
    }
    if arguments.get("samples").is_some() {
        return crate::garmin_workouts::query(
            pool,
            subject,
            args::<WorkoutSamplesRequest>(arguments)?.samples,
        )
        .await;
    }
    wearables::records_for(pool, subject, args(arguments)?, true).await
}

pub fn list(surface: Surface) -> Vec<Value> {
    let string = json!({"type": "string"});
    let timestamp = json!({"type": "string", "format": "date-time"});
    let mut tools = match surface {
        Surface::Read => vec![
            tool("device_status", "Read the connection and permission status for one provider (default: Health Connect).", json!({"provider":string}), &[]),
            tool("cloud_device_status", "Read cloud device connection status.", json!({"provider":string}), &["provider"]),
            tool("wearable_samples", "Read steps, heart-rate samples or provider metrics. Use metric to filter a named provider measurement.",
                 json!({"kind": {"enum":["steps","heart_rate","metric"]}, "start": timestamp, "end": timestamp, "provider": string, "source": string, "metric":string, "offset":{"type":"integer"}}), &["kind","start","end"]),
            {
                let mut series=tool("wearable_series", "Read recomputed heart-rate, HRV, or GPS summaries. Set details=true and provide provider/source/source_id to page through raw samples after ordinary record access has been authorized.",
                    json!({"kind":{"enum":["heart_rate","hrv","gps"]},"start":timestamp,"end":timestamp,"provider":string,"source":string,"source_id":string,"details":{"type":"boolean"},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":1000}}), &["kind","start","end"]);
                series["inputSchema"]["allOf"]=json!([{
                    "if":{"properties":{"details":{"const":true}},"required":["details"]},
                    "then":{"required":["provider","source","source_id"]}
                }]);
                series
            },
            tool("wearable_daily", "Read daily steps (default), heart rate, or provider activity totals over an inclusive local date range.",
                 json!({"start_day": string,"end_day": string,"provider":string,"source":string,"kind":{"enum":["steps","heart_rate","activity"]}}), &["start_day","end_day"]),
            {
                let detail_query = json!({"type":"object","properties":{"source":string,"source_id":string,
                    "offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":100}},
                    "required":["source","source_id"],"additionalProperties":false});
                let mut route_query = detail_query.clone();
                route_query["properties"]["provider"] = json!({"enum":["samsung_health","health_connect","healthkit"]});
                let mut google_query = detail_query.clone();
                google_query["properties"]["section"] = json!({"enum":["route","telemetry"],"default":"route"});
                let mut sessions = tool("wearable_sessions", "Read completed sleep and workout sessions. Use route for Samsung, Health Connect, or HealthKit GPS, google_route for Google Health GPS or TCX telemetry, or samples for Garmin workout measurements, by source and source_id.",
                    json!({"kind":{"enum":["sleep","workout"]},"start":timestamp,"end":timestamp,"provider":string,"source":string,"offset":{"type":"integer"},
                      "route":route_query,"google_route":google_query,"samples":detail_query}), &[]);
                sessions["inputSchema"]["oneOf"] = json!([
                    {"required":["kind","start","end"],"not":{"anyOf":[{"required":["route"]},{"required":["google_route"]},{"required":["samples"]}]}},
                    {"required":["route"],"maxProperties":1},
                    {"required":["google_route"],"maxProperties":1},
                    {"required":["samples"],"maxProperties":1}
                ]);
                sessions
            },
            tool("wearable_fit_details", "Page through FIT sessions, laps, splits and summaries, climb events, swim lengths, sensor samples, heart rate, untimestamped HRV, dive summaries, zone reports, devices, or strength sets and exercise titles. Records may include source-defined developer fields with their original names and units.",
                 json!({"provider":string,"source_id":string,"part":{"type":"integer"},"section":{"enum":["sessions","laps","lengths","samples","zones","dives","events","devices","hrv","compressed_heart_rate","sets","exercise_titles","splits","split_summaries","climb_events"]},"offset":{"type":"integer"},"limit":{"type":"integer","minimum":1,"maximum":100}}), &["provider","source_id"]),
            tool("wearable_goals", "Read current Samsung Health targets or device defaults. Values are goals, not recorded activity.",
                 json!({}), &[]),
            tool("polar_physical_info", "Read the current Polar physical profile, including body measurements, heart rate settings and training settings.", json!({}), &[]),
        ],
        Surface::Control => vec![
            schedule_tool(),
            tool(
                "connect_cloud_oauth",
                "Start linking your cloud health account in a browser.",
                json!({"provider":string}),
                &["provider"],
            ),
            tool("request_oura_due_sync", "Queue one UTC hourly Oura sync slot requested by OpenHuman Cron. Duplicate slots are ignored.", json!({"slot_at": timestamp}), &["slot_at"]),
            tool("sync_cloud_device", "Import from a provisioned cloud wearable account.", json!({"provider":string}), &["provider"]),
            tool("revoke_cloud_device", "Remove one cloud provider's imported records.", json!({"provider":string}), &["provider"]),
            tool("issue_health_connect_lease", "Authorize a mobile health snapshot. A continuation requires the same active connection generation.", json!({"provider":string,"require_active":{"type":"boolean"},"expected_generation":string}), &[]),
            tool("commit_health_connect_snapshot", "Commit the authorized mobile device snapshot.",
                 json!({"provider":string,"lease": string,"start": timestamp,"end": timestamp,"historical":{"type":"boolean"},"grants":{"type":"array"},
                        "metric_grants":{"type":"array","items":string},"metric_grants_version":{"type":"integer"},
                        "samsung_activity":{"type":"object"},"samsung_routes":{"type":"object"},"health_connect_routes":{"type":"object"},"healthkit_routes":{"type":"object"},
                        "samsung_goals":{"type":"object"},
                        "samsung_sleep_deletions":{"type":"array","items":{"type":"object",
                            "properties":{"uid":string,"changed_at":timestamp},"required":["uid","changed_at"]}},
                        "samsung_sleep_revision":{"type":"object",
                            "properties":{"uid":string,"changed_at":timestamp},"required":["uid","changed_at"]},
                        "samsung_session_changes":{"type":"object",
                            "properties":{"kind":{"enum":["sleep","workout","heart_rate","metric"]},"deletions":{"type":"array"},"revision":{"type":"object"},"revisions":{"type":"array"}},"required":["kind"]},
                        "records":{"type":"array"}}), &["lease","start","end","grants","records"]),
            tool("revoke_health_connect", "Disconnect the specified mobile health provider and remove its imported records.", json!({"provider":string}), &[]),
        ],
    };
    if surface == Surface::Read {
        for entry in &mut tools {
            entry["annotations"] = json!({"readOnlyHint": true});
        }
    }
    tools
}

fn args<T: DeserializeOwned>(value: &Value) -> Result<T> {
    serde_json::from_value(value.clone()).map_err(|_| anyhow::anyhow!("invalid tool arguments"))
}

#[cfg(test)]
#[path = "mcp_tests.rs"]
mod tests;
