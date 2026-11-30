use std::{env, time::Duration};

use anyhow::{Context, Result};
use async_nats::jetstream::{
    self,
    consumer::PullConsumer,
    stream::{DiscardPolicy, StorageType},
    AckKind,
};
use deadpool_postgres::Pool;
use futures_util::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ingest::admission::{self, RejectedEvent, Rejection};
use crate::storage_failure::{postgres_error, retryable};

const STREAM: &str = "WATCH_TOWER_INGEST";
const DURABLE: &str = "watch_tower_postgres_writer";
const RETRY_DELAY: Duration = Duration::from_secs(5);
static NATS: tokio::sync::OnceCell<async_nats::Client> = tokio::sync::OnceCell::const_new();

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub subject_id: String,
    pub domain_id: String,
    pub kind: String,
    pub schema_version: i32,
    pub source_id: String,
    pub event_key: String,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
    pub payload: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_id: Option<String>,
}

fn endpoint() -> Result<String> {
    env::var("WATCH_TOWER_NATS_URL").context("set WATCH_TOWER_NATS_URL")
}

async fn client() -> Result<async_nats::Client> {
    Ok(NATS
        .get_or_try_init(|| async {
            async_nats::connect(endpoint()?)
                .await
                .map_err(anyhow::Error::from)
        })
        .await?
        .clone())
}

async fn consumer() -> Result<PullConsumer> {
    let jetstream = jetstream::new(client().await?);
    let stream = jetstream
        .get_or_create_stream(jetstream::stream::Config {
            name: STREAM.to_owned(),
            subjects: vec!["watch_tower.ingest.>".into()],
            storage: StorageType::File,
            max_age: Duration::from_secs(7 * 24 * 60 * 60),
            max_bytes: 10 * 1024 * 1024 * 1024,
            discard: DiscardPolicy::New,
            ..Default::default()
        })
        .await?;
    Ok(stream
        .get_or_create_consumer::<jetstream::consumer::pull::Config>(
            DURABLE,
            jetstream::consumer::pull::Config {
                durable_name: Some(DURABLE.to_owned()),
                ack_policy: jetstream::consumer::AckPolicy::Explicit,
                ack_wait: Duration::from_secs(60),
                max_deliver: 20,
                ..Default::default()
            },
        )
        .await?)
}

pub async fn enqueue(event: &Event) -> Result<String> {
    enqueue_many(std::slice::from_ref(event)).await?;
    Ok(STREAM.to_owned())
}

pub async fn enqueue_many(events: &[Event]) -> Result<()> {
    let js = jetstream::new(client().await?);
    let payloads = events
        .iter()
        .map(serde_json::to_vec)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    futures_util::stream::iter(payloads.into_iter().map(|payload| {
        let js = js.clone();
        async move {
            js.publish("watch_tower.ingest.event", payload.into())
                .await?
                .await
                .context("JetStream did not confirm durable event admission")?;
            Ok::<(), anyhow::Error>(())
        }
    }))
    .buffer_unordered(32)
    .try_collect::<Vec<_>>()
    .await?;
    Ok(())
}

pub async fn start_writer(pool: Pool) -> Result<()> {
    let consumer = consumer()
        .await
        .context("initializing Watch Tower JetStream stream")?;
    tokio::spawn(async move {
        loop {
            let mut messages = match consumer.messages().await {
                Ok(messages) => messages,
                Err(error) => {
                    eprintln!("JetStream consumer reconnecting: {error}");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };
            while let Some(message) = messages.next().await {
                let message = match message {
                    Ok(message) => message,
                    Err(error) => {
                        eprintln!("JetStream message receive failed: {error}");
                        break;
                    }
                };
                if message.info().is_ok_and(|info| info.delivered > 1) {
                    let acknowledgement = match terminal_failure_recorded(&pool, &message).await {
                        Ok(false) => None,
                        Ok(true) => Some(AckKind::Term),
                        Err(error) => {
                            eprintln!("Watch Tower could not check terminal event failure: {error}");
                            Some(AckKind::Nak(Some(RETRY_DELAY)))
                        }
                    };
                    if let Some(acknowledgement) = acknowledgement {
                        if let Err(error) = message.ack_with(acknowledgement).await {
                            eprintln!("JetStream acknowledgement failed: {error}");
                        }
                        continue;
                    }
                }
                let event = serde_json::from_slice::<Event>(&message.payload);
                let acknowledgement = match &event {
                    Ok(event) => match persist(&pool, event).await {
                        Ok(()) => AckKind::Ack,
                        Err(error) if retryable(&error) => {
                            let sequence = message.info().ok().map(|info| info.stream_sequence);
                            let sqlstate = postgres_error(&error).and_then(|error| error.code());
                            eprintln!("Watch Tower event write will retry: stream_sequence={sequence:?} sqlstate={sqlstate:?}");
                            AckKind::Nak(Some(RETRY_DELAY))
                        }
                        Err(error) => {
                            let code = error.downcast_ref::<RejectedEvent>()
                                .map_or("event_storage_failed", |error| error.code);
                            let sqlstate = postgres_error(&error).and_then(|error| error.code());
                            terminate_delivery(&pool, &message, Some(event), code, sqlstate.map(|code| code.code())).await
                        }
                    },
                    Err(_) => terminate_delivery(&pool, &message, None, "event_message_invalid", None).await,
                };
                if let Err(error) = message.ack_with(acknowledgement).await {
                    eprintln!("JetStream acknowledgement failed: {error}");
                }
            }
        }
    });
    Ok(())
}

async fn terminate_delivery(
    pool: &Pool,
    message: &jetstream::Message,
    event: Option<&Event>,
    reason: &str,
    sqlstate: Option<&str>,
) -> AckKind {
    match record_terminal_failure(pool, message, event, reason, sqlstate).await {
        Ok(()) => AckKind::Term,
        Err(error) => {
            eprintln!("Watch Tower could not record terminal event failure: {error}");
            AckKind::Nak(Some(RETRY_DELAY))
        }
    }
}

fn delivery_identity(message: &jetstream::Message) -> Result<(i64, chrono::DateTime<chrono::Utc>, i64)> {
    let info = message.info().map_err(|error| anyhow::anyhow!("{error}"))?;
    let sequence = i64::try_from(info.stream_sequence)?;
    let published = chrono::DateTime::from_timestamp(
        info.published.unix_timestamp(), info.published.nanosecond(),
    ).context("event publication timestamp is out of range")?;
    Ok((sequence, published, info.delivered))
}

async fn terminal_failure_recorded(pool: &Pool, message: &jetstream::Message) -> Result<bool> {
    let (sequence, published, _) = delivery_identity(message)?;
    Ok(pool.get().await?.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.ingest_event_failure
            WHERE (stream_sequence,published_at)=($1,$2))",
        &[&sequence,&published],
    ).await?.get(0))
}

async fn record_terminal_failure(
    pool: &Pool,
    message: &jetstream::Message,
    event: Option<&Event>,
    reason: &str,
    sqlstate: Option<&str>,
) -> Result<()> {
    let (sequence, published, attempts) = delivery_identity(message)?;
    let (subject, domain, kind) = event.map_or((None, None, None), |event| (
        Some(event.subject_id.as_str()), Some(event.domain_id.as_str()), Some(event.kind.as_str()),
    ));
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    if let Some(subject) = subject {
        if !crate::store::lock_active_subject(&*tx, subject).await? {
            return Ok(());
        }
    }
    tx.execute(
        "INSERT INTO watch_tower.ingest_event_failure
          (stream_sequence,published_at,subject_id,domain_id,kind,reason_code,sqlstate,attempts)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
        &[&sequence,&published,&subject,&domain,&kind,&reason,&sqlstate,&attempts],
    ).await?;
    tx.commit().await?;
    eprintln!("Watch Tower event write terminated: stream_sequence={sequence} reason={reason} sqlstate={sqlstate:?}");
    Ok(())
}

pub(crate) async fn persist(pool: &Pool, event: &Event) -> Result<()> {
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    if !crate::store::lock_active_subject(&*tx, &event.subject_id).await? {
        // A queued delivery may predate subject erasure. Acknowledge it
        // without recreating the erased subject's records or derived state.
        return Ok(());
    }
    crate::timetable::goal_followups::lock_domain(&tx, &event.subject_id, &event.domain_id).await?;
    let rejection = |error: Rejection| error.into_error("event payload does not match its registered JSON Schema");
    admission::validate_contract(&*tx, event).await.map_err(rejection)?;
    let hash = admission::payload_hash(event)?;
    if let Some(same) = admission::receipt_matches(&*tx, event, hash.as_ref()).await? {
        if !same {
            return Err(rejection(Rejection::Replay));
        }
        tx.commit().await?;
        return Ok(());
    }
    let linked_record_type = admission::validate_plan(&*tx, event).await.map_err(rejection)?;
    tx.execute(
        "INSERT INTO watch_tower.ingest_event_key(subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload_hash,requested_plan_id)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key,
          &event.schema_version,&event.occurred_at,&hash.as_ref(),&event.plan_id],
    ).await?;
    let inserted=tx.execute(
        "INSERT INTO watch_tower.ingest_event(subject_id,domain_id,kind,schema_version,source_id,event_key,occurred_at,payload)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
        &[&event.subject_id, &event.domain_id, &event.kind, &event.schema_version,
          &event.source_id, &event.event_key, &event.occurred_at, &event.payload],
    ).await?;
    if inserted == 0 {
        let same: bool = tx
            .query_opt(
                "SELECT payload=$7 AND schema_version=$8 FROM watch_tower.ingest_event
             WHERE (subject_id,domain_id,kind,source_id,occurred_at,event_key)=($1,$2,$3,$4,$5,$6)",
                &[
                    &event.subject_id,
                    &event.domain_id,
                    &event.kind,
                    &event.source_id,
                    &event.occurred_at,
                    &event.event_key,
                    &event.payload,
                    &event.schema_version,
                ],
            )
            .await?
            .context("idempotency conflict was not found")?
            .get(0);
        anyhow::ensure!(
            same,
            "event key and timestamp were replayed with different payload or schema version"
        );
    }
    if let (Some(plan_id), Some(record_type)) = (event.plan_id.as_deref(), linked_record_type) {
        tx.execute(
            "INSERT INTO watch_tower.timetable_plan_event_actual
                (subject_id,domain_id,plan_id,record_type,kind,source_id,event_key,occurred_at)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8)",
            &[
                &event.subject_id,
                &event.domain_id,
                &plan_id,
                &record_type,
                &event.kind,
                &event.source_id,
                &event.event_key,
                &event.occurred_at,
            ],
        )
        .await?;
        crate::timetable::goal_followups::reconcile(
            &tx,
            &event.subject_id,
            &event.domain_id,
            crate::timetable::goal_followups::Change::Plan(&record_type),
        )
        .await?;
    }
    if inserted > 0 {
        crate::state_machine::apply_event(&tx, event).await?;
        crate::timetable::goal_followups::reconcile(
            &tx,
            &event.subject_id,
            &event.domain_id,
            crate::timetable::goal_followups::Change::Event(&event.kind, event.occurred_at),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn purge_expired(pool: &Pool) -> Result<()> {
    let client = pool.get().await?;
    client
        .execute(
            "DELETE FROM watch_tower.state_machine_transition s
          USING watch_tower.ingest_type t
          WHERE s.input_kind='event' AND t.domain_id=s.domain_id AND t.kind=s.kind AND t.schema_version=s.schema_version
            AND s.occurred_at < watch_tower.retention_cutoff(t.retention)",
            &[],
        )
        .await?;
    client.execute(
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
               (e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key,e.occurred_at)", &[],
    ).await?;
    Ok(())
}
