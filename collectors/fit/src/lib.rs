mod details;
pub mod download;
pub mod fit_file;
#[cfg(any(test, feature = "test-fixtures"))]
pub mod test_fixtures;

use anyhow::{ensure, Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{json, Value};

pub const MAX_INPUT_BYTES: usize = 16 * 1024 * 1024;
pub const RECORD_ITEM_LIMIT: usize = 30;
const BATCH_LIMIT: usize = 100;

pub struct Mapping<'a> {
    pub domain: &'a str,
    pub source: &'a str,
    pub upstream_id: &'a str,
    pub prefix: &'a str,
    pub activity_time: Option<DateTime<Utc>>,
}

fn hash(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn time(value: &Value) -> Option<DateTime<Utc>> {
    value.as_str()?.parse().ok()
}

fn stamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn activity_time(data: &Value) -> Option<DateTime<Utc>> {
    for key in [
        "sessions",
        "samples",
        "compressed_heart_rate",
        "laps",
        "sets",
        "events",
    ] {
        if let Some(at) = data[key]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| time(&row["started_at"]).or_else(|| time(&row["timestamp"])))
            .min()
        {
            return Some(at);
        }
    }
    None
}

pub fn convert(
    input: Vec<u8>,
    mapping: &Mapping<'_>,
    mut emit: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    for (value, max) in [
        (mapping.domain, 160),
        (mapping.source, 160),
        (mapping.upstream_id, 160),
        (mapping.prefix, 80),
    ] {
        ensure!(
            !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control),
            "invalid destination identifier"
        );
    }
    ensure!(
        input.len() <= MAX_INPUT_BYTES,
        "FIT input exceeds size limit"
    );
    let original = fit_file::normalize(input)?;
    let version = hash(&original);
    let detail = details::read_fit(&original)?;
    let anchor = mapping
        .activity_time
        .or_else(|| activity_time(&detail))
        .context("FIT has no activity timestamp; provide an explicit activity timestamp")?;
    emit_calls(&detail, mapping, anchor, &version, &mut emit)
}

fn emit_calls(
    detail: &Value,
    mapping: &Mapping<'_>,
    anchor: DateTime<Utc>,
    version: &str,
    emit: &mut impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    let identity = json!({"source_id":mapping.source,"source_record_id":mapping.upstream_id});
    let key = hash(&serde_json::to_vec(&identity)?);
    let sets = detail["sets"].as_array().context("missing decoded sets")?;
    let items: Vec<_> = sets
        .iter()
        .take(RECORD_ITEM_LIMIT)
        .map(|set| json!({"payload":set}))
        .collect();
    let counts: serde_json::Map<_, _> = detail
        .as_object()
        .context("invalid decoded activity")?
        .iter()
        .filter_map(|(key, value)| {
            value
                .as_array()
                .map(|rows| (key.clone(), json!(rows.len())))
        })
        .collect();
    emit(json!({"name":"write_data_record","arguments":{
        "domain_id":mapping.domain,"record_type":format!("{}.activity",mapping.prefix),
        "operation":"create_record","request_key":format!("fit:{key}"),
        "occurred_at":stamp(anchor),"source_identity":identity,"items":items,
        "payload":{"session":detail["sessions"].get(0),"counts":counts,
            "truncated":detail["truncated"],
            "decoder":{"developer_fields_included":detail["developer_fields_included"],
                "cycling_dynamics_included":detail["cycling_dynamics_included"],
                "respiration_included":detail["respiration_included"]},
            "provenance":{"format":"fit","source_id":mapping.source,
                "source_record_id":mapping.upstream_id,"source_version":version}}
    }}))?;

    for (category, value) in detail.as_object().context("invalid decoded activity")? {
        let Some(rows) = value.as_array() else {
            continue;
        };
        let skip = match category.as_str() {
            "sets" => RECORD_ITEM_LIMIT,
            "sessions" => 1,
            _ => 0,
        }
        .min(rows.len());
        let suffix = match category.as_str() {
            "samples" => "telemetry",
            "compressed_heart_rate" => "heart_rate",
            _ => "details",
        };
        for (batch_index, batch) in rows[skip..].chunks(BATCH_LIMIT).enumerate() {
            let start = skip + batch_index * BATCH_LIMIT;
            let samples: Vec<_> = batch
                .iter()
                .enumerate()
                .map(|(offset, row)| {
                    let index = start + offset;
                    let measured_at = time(&row["timestamp"]).or_else(|| time(&row["started_at"]));
                    json!({
                        "occurred_at":stamp(measured_at.unwrap_or(anchor)),
                        "sample_key":format!("{key}:{category}:{index}"),
                        "value":{"category":category,"fields":row,
                            "time_basis":if measured_at.is_some() {"source"} else {"activity"},
                            "source_version":version}
                    })
                })
                .collect();
            emit(json!({"name":"write_data_series","arguments":{
                "domain_id":mapping.domain,"kind":format!("{}.{suffix}",mapping.prefix),
                "source_id":mapping.source,"request_key":format!("fit:{key}:{category}:{batch_index}"),
                "parent_source_identity":identity,"samples":samples
            }}))?;
        }
    }
    Ok(())
}
