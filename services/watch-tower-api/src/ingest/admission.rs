use std::collections::{BTreeMap, HashMap};

use ring::digest;
use serde_json::Value;

use crate::jetstream::Event;

pub(crate) enum Rejection {
    UnknownType,
    Timestamp,
    Payload,
    Plan(String),
    Replay,
    Internal(anyhow::Error),
}

#[derive(Debug)]
pub(crate) struct RejectedEvent {
    pub(crate) code: &'static str,
    message: String,
}

impl std::fmt::Display for RejectedEvent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for RejectedEvent {}

impl Rejection {
    pub(crate) fn into_error(self, payload_message: &str) -> anyhow::Error {
        let (code, message) = match self {
            Self::UnknownType => ("event_type_unavailable", "unknown or disabled event type version"),
            Self::Timestamp => ("event_timestamp_outside_window", "event timestamp is outside the registered window"),
            Self::Payload => ("event_payload_invalid", payload_message),
            Self::Replay => ("event_replay_conflict", "event key was replayed with different timestamp, schema, payload, or plan"),
            Self::Plan(message) => return RejectedEvent { code: "event_plan_rejected", message }.into(),
            Self::Internal(error) => return error,
        };
        RejectedEvent { code, message: message.to_owned() }.into()
    }
}

pub(crate) fn payload_hash(event: &Event) -> Result<digest::Digest, serde_json::Error> {
    Ok(digest::digest(&digest::SHA256, &serde_json::to_vec(&event.payload)?))
}

pub(crate) async fn reserve_receipts(
    client: &impl tokio_postgres::GenericClient,
    events: &[Event],
) -> Result<(), Rejection> {
    let mut ordered: Vec<_> = events.iter().collect();
    ordered.sort_by_key(|event| (&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key));
    for event in ordered {
        let hash = payload_hash(event).map_err(|error| Rejection::Internal(error.into()))?;
        reserve_receipt(client,event,hash.as_ref()).await?;
    }
    Ok(())
}

pub(crate) async fn reserve_receipt(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
    hash: &[u8],
) -> Result<(), Rejection> {
    let reserved = client.execute(
        "INSERT INTO watch_tower.ingest_event_key AS k(subject_id,domain_id,kind,source_id,event_key,
             schema_version,occurred_at,payload_hash,requested_plan_id,persisted)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,false)
         ON CONFLICT (subject_id,domain_id,kind,source_id,event_key) DO UPDATE
            SET payload_hash=k.payload_hash
         WHERE (k.schema_version,k.occurred_at,k.payload_hash)=
               (excluded.schema_version,excluded.occurred_at,excluded.payload_hash)
           AND k.requested_plan_id IS NOT DISTINCT FROM excluded.requested_plan_id",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key,
          &event.schema_version,&event.occurred_at,&hash,&event.plan_id],
    ).await.map_err(|error| Rejection::Internal(error.into()))?;
    if reserved==0 {
        return Err(Rejection::Replay);
    }
    Ok(())
}

pub(crate) async fn receipt_matches(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
    payload_hash: &[u8],
) -> Result<Option<bool>, tokio_postgres::Error> {
    Ok(receipt_state(client,event,payload_hash).await?.map(|(same,_)| same))
}

pub(crate) async fn record_storage_failure(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
) -> anyhow::Result<()> {
    let hash = payload_hash(event)?;
    client.execute(
        "UPDATE watch_tower.ingest_event_key SET storage_failed_at=clock_timestamp()
         WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)
           AND NOT persisted AND storage_failed_at IS NULL
           AND (schema_version,occurred_at,payload_hash)=($6,$7,$8)
           AND requested_plan_id IS NOT DISTINCT FROM $9",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key,
          &event.schema_version,&event.occurred_at,&hash.as_ref(),&event.plan_id],
    ).await?;
    Ok(())
}

pub(crate) async fn confirm_storage(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
) -> Result<(), tokio_postgres::Error> {
    client.execute(
        "UPDATE watch_tower.ingest_event_key SET persisted=true,storage_failed_at=NULL
         WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key],
    ).await?;
    Ok(())
}

pub(crate) async fn purge_expired_events(
    tx: &tokio_postgres::Transaction<'_>,
) -> Result<(), tokio_postgres::Error> {
    tx.execute(
        "WITH expired AS (
           SELECT e.tableoid,e.ctid FROM watch_tower.ingest_event e
           JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
           WHERE e.occurred_at<watch_tower.retention_cutoff(t.retention)
           ORDER BY e.occurred_at LIMIT 5000 FOR UPDATE OF e SKIP LOCKED
         ), removed AS (
           DELETE FROM watch_tower.ingest_event e USING expired x
           WHERE (e.tableoid,e.ctid)=(x.tableoid,x.ctid)
           RETURNING e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key,e.occurred_at
         )
         DELETE FROM watch_tower.ingest_event_key k USING removed e
         WHERE (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key,k.occurred_at)=
               (e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key,e.occurred_at)",
        &[],
    ).await?;
    tx.execute(
        "WITH expired AS (
             SELECT k.ctid FROM watch_tower.ingest_event_key k
             JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
             WHERE NOT k.persisted AND k.occurred_at<watch_tower.retention_cutoff(t.retention)
             LIMIT 5000 FOR UPDATE OF k SKIP LOCKED
         ) DELETE FROM watch_tower.ingest_event_key k USING expired e WHERE k.ctid=e.ctid",
        &[],
    ).await?;
    Ok(())
}

pub(crate) async fn receipt_state(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
    payload_hash: &[u8],
) -> Result<Option<(bool,bool)>, tokio_postgres::Error> {
    Ok(client.query_opt(
        "SELECT schema_version=$6 AND occurred_at=$7 AND payload_hash=$8
                AND requested_plan_id IS NOT DISTINCT FROM $9,persisted
         FROM watch_tower.ingest_event_key
         WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key,
          &event.schema_version,&event.occurred_at,&payload_hash,&event.plan_id],
    ).await?.map(|row| (row.get(0),row.get(1))))
}

pub(crate) async fn validate(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
) -> Result<Option<String>, Rejection> {
    validate_contract(client, event).await?;
    if event.plan_id.is_some() {
        let hash = payload_hash(event).map_err(|error| Rejection::Internal(error.into()))?;
        match receipt_matches(client, event, hash.as_ref()).await
            .map_err(|error| Rejection::Internal(error.into()))?
        {
            Some(true) => return Ok(None),
            Some(false) => return Err(Rejection::Replay),
            None => {}
        }
    }
    validate_plan(client, event).await
}

pub(crate) async fn validate_batch(
    client: &impl tokio_postgres::GenericClient,
    batch: &[Event],
) -> Result<(), Rejection> {
    let mut seen = HashMap::<_, (&Event, digest::Digest)>::new();
    let mut new_plans = BTreeMap::new();
    for event in batch {
        let key = (&event.subject_id, &event.domain_id, &event.kind, &event.source_id, &event.event_key);
        let hash = payload_hash(event).map_err(|error| Rejection::Internal(error.into()))?;
        if let Some((first, first_hash)) = seen.get(&key) {
            if (first.schema_version, first.occurred_at, &first.plan_id, first_hash.as_ref())
                != (event.schema_version, event.occurred_at, &event.plan_id, hash.as_ref())
            {
                return Err(Rejection::Replay);
            }
            continue;
        }

        validate_contract(client, event).await?;
        match receipt_matches(client, event, hash.as_ref()).await
            .map_err(|error| Rejection::Internal(error.into()))?
        {
            Some(false) => return Err(Rejection::Replay),
            Some(true) => {}
            None => {
                if let Some(plan) = &event.plan_id {
                    if new_plans.insert((&event.subject_id, &event.domain_id, plan), event).is_some() {
                        return Err(Rejection::Plan("multiple events in the batch target the same plan".into()));
                    }
                }
            }
        }
        seen.insert(key, (event, hash));
    }

    // Plan checks lock rows. Take those locks in a stable order across batches.
    for event in new_plans.into_values() {
        validate_plan(client, event).await?;
    }
    Ok(())
}

pub(crate) async fn validate_contract(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
) -> Result<(), Rejection> {
    let profile = client
        .query_opt(
            "SELECT schema,watch_tower.ingestion_time_allows($4,$4,retention) FROM watch_tower.ingest_type
             WHERE (domain_id,kind,schema_version)=($1,$2,$3) AND enabled",
            &[&event.domain_id, &event.kind, &event.schema_version, &event.occurred_at],
        )
        .await
        .map_err(|error| Rejection::Internal(error.into()))?
        .ok_or(Rejection::UnknownType)?;
    if event.occurred_at.timestamp_subsec_nanos() % 1000 != 0 || !profile.get::<_, bool>(1) {
        return Err(Rejection::Timestamp);
    }
    let schema: Value = profile.get(0);
    let validator =
        jsonschema::validator_for(&schema).map_err(|error| Rejection::Internal(error.into()))?;
    if !validator.is_valid(&event.payload) {
        return Err(Rejection::Payload);
    }
    Ok(())
}

pub(crate) async fn validate_plan(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
) -> Result<Option<String>, Rejection> {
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
