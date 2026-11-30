use chrono::{Duration, Utc};
use serde_json::Value;

use crate::jetstream::Event;

pub(crate) enum Rejection {
    UnknownType,
    Timestamp,
    Payload,
    Plan(String),
    Internal(anyhow::Error),
}

impl Rejection {
    pub(crate) fn into_error(self, payload_message: &str) -> anyhow::Error {
        match self {
            Self::UnknownType => anyhow::anyhow!("unknown or disabled event type version"),
            Self::Timestamp => anyhow::anyhow!("event timestamp is outside the registered window"),
            Self::Payload => anyhow::anyhow!("{payload_message}"),
            Self::Plan(message) => anyhow::anyhow!("{message}"),
            Self::Internal(error) => error,
        }
    }
}

pub(crate) async fn validate(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
) -> Result<Option<String>, Rejection> {
    let profile = client
        .query_opt(
            "SELECT schema,extract(epoch from retention)::bigint FROM watch_tower.ingest_type
             WHERE (domain_id,kind,schema_version)=($1,$2,$3) AND enabled",
            &[&event.domain_id, &event.kind, &event.schema_version],
        )
        .await
        .map_err(|error| Rejection::Internal(error.into()))?
        .ok_or(Rejection::UnknownType)?;
    let retention = Duration::seconds(profile.get(1));
    let occurred_at = event.occurred_at;
    let now = Utc::now();
    if occurred_at.timestamp_subsec_nanos() % 1000 != 0
        || occurred_at < now - retention
        || occurred_at > now + Duration::minutes(5)
    {
        return Err(Rejection::Timestamp);
    }
    let schema: Value = profile.get(0);
    let validator =
        jsonschema::validator_for(&schema).map_err(|error| Rejection::Internal(error.into()))?;
    if !validator.is_valid(&event.payload) {
        return Err(Rejection::Payload);
    }
    if let Some(plan_id) = event.plan_id.as_deref() {
        let record_type = super::validate_event_plan(client, event, plan_id)
            .await
            .map_err(|error| match error.as_db_error() {
                Some(db) if db.code() == &tokio_postgres::error::SqlState::CHECK_VIOLATION => {
                    Rejection::Plan(db.message().to_owned())
                }
                _ => Rejection::Internal(error.into()),
            })?;
        return Ok(Some(record_type));
    }
    Ok(None)
}
