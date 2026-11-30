use anyhow::{Context, Result};
use serde_json::json;
use crate::source_projection::SourceFactChange;
pub use crate::source_projection::SOURCE_FACT_CHANGED as EVENT_TYPE;

use watch_tower_core::state_journal::StateEvent;

pub fn series(mut event: StateEvent) -> Result<StateEvent> {
    let fact = &event.payload;
    let change = SourceFactChange {
        collection: "series".into(),
        key: event
            .source_ref
            .as_deref()
            .context("missing source series reference")?
            .into(),
        revision: Some(
            fact["revision"]
                .as_i64()
                .context("missing source revision")?,
        ),
        supersedes: None,
        value: json!({"deleted":fact["deleted"].as_bool().unwrap_or(false),"fact":fact["fact"]}),
        notice: fact.clone(),
    };
    event.payload = serde_json::to_value(change)?;
    Ok(event)
}
