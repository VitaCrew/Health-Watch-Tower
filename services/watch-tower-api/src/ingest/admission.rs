use std::collections::BTreeMap;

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
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::UnknownType => "event_type_unavailable",
            Self::Timestamp => "event_timestamp_outside_window",
            Self::Payload => "event_payload_invalid",
            Self::Replay => "event_replay_conflict",
            Self::Plan(_) => "event_plan_rejected",
            Self::Internal(_) => "event_admission_unavailable",
        }
    }

    pub(crate) fn into_error(self, payload_message: &str) -> anyhow::Error {
        let code = self.code();
        let message = match self {
            Self::UnknownType => "unknown or disabled event type version",
            Self::Timestamp => "event timestamp is outside the registered window",
            Self::Payload => payload_message,
            Self::Replay => "event key was replayed with different timestamp, schema, payload, or plan",
            Self::Plan(message) => return RejectedEvent { code, message }.into(),
            Self::Internal(error) => return error,
        };
        RejectedEvent { code, message: message.to_owned() }.into()
    }
}

pub(crate) struct AdmissionFailure<'a> {
    pub(crate) kind: &'a str,
    pub(crate) rejection: Rejection,
}

pub(crate) fn payload_hash(event: &Event) -> Result<digest::Digest, serde_json::Error> {
    Ok(digest::digest(&digest::SHA256, &serde_json::to_vec(&event.payload)?))
}

pub(crate) async fn reserve_receipt(
    client: &impl tokio_postgres::GenericClient,
    event: &Event,
    hash: &[u8],
) -> Result<(), Rejection> {
    reserve_with_token(client,event,hash,None).await
}

async fn reserve_with_token(
    client: &impl tokio_postgres::GenericClient, event: &Event, hash: &[u8],
    rotation_hash: Option<&[u8]>,
) -> Result<(), Rejection> {
    let reserved = client.execute(
        "INSERT INTO watch_tower.ingest_event_key AS k(subject_id,domain_id,kind,source_id,event_key,
             schema_version,occurred_at,payload_hash,requested_plan_id,persisted,rotation_token_hash)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,false,$10)
         ON CONFLICT (subject_id,domain_id,kind,source_id,event_key) DO UPDATE
            SET payload_hash=k.payload_hash
         WHERE (k.schema_version,k.occurred_at,k.payload_hash)=
               (excluded.schema_version,excluded.occurred_at,excluded.payload_hash)
           AND k.requested_plan_id IS NOT DISTINCT FROM excluded.requested_plan_id",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key,
          &event.schema_version,&event.occurred_at,&hash,&event.plan_id,&rotation_hash],
    ).await.map_err(|error| Rejection::Internal(error.into()))?;
    if reserved==0 {
        return Err(Rejection::Replay);
    }
    Ok(())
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
        "UPDATE watch_tower.ingest_event_key SET persisted=true,storage_failed_at=NULL,quality_review_expired_at=NULL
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
    tx.execute(
        "WITH expired AS (
            SELECT w.ctid FROM watch_tower.source_sync_window w
            WHERE w.window_end < coalesce((
                SELECT min(watch_tower.retention_cutoff(t.retention))
                FROM watch_tower.ingest_type t WHERE (t.domain_id,t.kind)=(w.domain_id,w.kind)
            ),now())
            ORDER BY w.window_end LIMIT 5000 FOR UPDATE OF w SKIP LOCKED
        ) DELETE FROM watch_tower.source_sync_window w USING expired e WHERE w.ctid=e.ctid",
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

pub(crate) async fn admit<'a>(
    tx: &tokio_postgres::Transaction<'_>,
    events: &'a [Event],
) -> Result<(), AdmissionFailure<'a>> {
    admit_with_token(tx,events,None).await
}

pub(crate) async fn admit_with_token<'a>(
    tx: &tokio_postgres::Transaction<'_>, events: &'a [Event], rotation_hash: Option<&[u8]>,
) -> Result<(), AdmissionFailure<'a>> {
    let mut seen = BTreeMap::<_, (&Event, digest::Digest)>::new();
    let mut new_plans = BTreeMap::new();
    for event in events {
        let key = (&event.subject_id, &event.domain_id, &event.kind, &event.source_id, &event.event_key);
        let failure = |rejection| AdmissionFailure { kind: &event.kind, rejection };
        let hash = payload_hash(event).map_err(|error| failure(Rejection::Internal(error.into())))?;
        if let Some((first, first_hash)) = seen.get(&key) {
            if (first.schema_version, first.occurred_at, &first.plan_id, first_hash.as_ref())
                != (event.schema_version, event.occurred_at, &event.plan_id, hash.as_ref())
            {
                return Err(failure(Rejection::Replay));
            }
            continue;
        }

        validate_contract(tx, event).await.map_err(failure)?;
        match receipt_state(tx, event, hash.as_ref()).await
            .map_err(|error| failure(Rejection::Internal(error.into())))?
        {
            Some((false, _)) => return Err(failure(Rejection::Replay)),
            Some((true, _)) => {}
            None => {
                if let Some(plan) = &event.plan_id {
                    if new_plans.insert((&event.subject_id, &event.domain_id, plan), event).is_some() {
                        return Err(failure(Rejection::Plan("multiple events in the batch target the same plan".into())));
                    }
                }
            }
        }
        seen.insert(key, (event, hash));
    }

    // Plan checks lock rows. Take those locks in a stable order across batches.
    for event in new_plans.into_values() {
        validate_plan(tx,event).await.map_err(|rejection| AdmissionFailure { kind:&event.kind,rejection })?;
    }
    // Reserve distinct keys in a stable order after taking the plan locks.
    for (event, hash) in seen.into_values() {
        reserve_with_token(tx,event,hash.as_ref(),rotation_hash).await.map_err(|rejection| AdmissionFailure { kind:&event.kind,rejection })?;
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
