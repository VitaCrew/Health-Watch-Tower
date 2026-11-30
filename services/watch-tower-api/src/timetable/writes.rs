use anyhow::{ensure, Result};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;

pub(crate) fn check_payload(payload: &Value) -> Result<()> {
    ensure!(
        payload.is_object() && payload.to_string().len() <= 65_536,
        "payload must be a JSON object of at most 64 KiB"
    );
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResponseWindow {
    pub opens_at: DateTime<Utc>,
    pub closes_at: DateTime<Utc>,
}

pub(super) fn response_window(payload: &Value) -> Result<Option<ResponseWindow>> {
    let window: Option<ResponseWindow> = payload
        .get("response_window")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?;
    if let Some(window) = &window {
        ensure!(
            window.opens_at < window.closes_at,
            "response window must have positive length"
        );
    }
    Ok(window)
}

pub(super) fn check_request_key(key: &str) -> Result<()> {
    ensure!(
        !key.trim().is_empty() && key.len() <= 160,
        "invalid request_key"
    );
    Ok(())
}
