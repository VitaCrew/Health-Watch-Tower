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
                let acknowledgement = match serde_json::from_slice::<Event>(&message.payload) {
                    Ok(event) => match persist(&pool, &event).await {
                        Ok(()) => AckKind::Ack,
                        Err(error) => {
                            let sequence = message.info().ok().map(|info| info.stream_sequence);
                            let database_code = postgres_error(&error)
                                .and_then(|error| error.code())
                                .map(|code| code.code());
                            if retryable(&error) {
                                eprintln!("Watch Tower event write will retry: stream_sequence={sequence:?} sqlstate={database_code:?}");
                                AckKind::Nak(Some(RETRY_DELAY))
                            } else {
                                eprintln!("Watch Tower event write rejected: stream_sequence={sequence:?} sqlstate={database_code:?}");
                                AckKind::Term
                            }
                        }
                    },
                    Err(_) => {
                        let sequence = message.info().ok().map(|info| info.stream_sequence);
                        eprintln!(
                            "Watch Tower event message is invalid: stream_sequence={sequence:?}"
                        );
                        AckKind::Term
                    }
                };
                if let Err(error) = message.ack_with(acknowledgement).await {
                    eprintln!("JetStream acknowledgement failed: {error}");
                }
            }
        }
    });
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
    let linked_record_type = crate::ingest::admission::validate(&*tx, event)
        .await
        .map_err(|error| error.into_error("event payload does not match its registered JSON Schema"))?;
    let encoded_payload = serde_json::to_vec(&event.payload)?;
    let payload_hash = ring::digest::digest(&ring::digest::SHA256, &encoded_payload)
        .as_ref()
        .to_vec();
    let first_delivery = tx.execute(
        "INSERT INTO watch_tower.ingest_event_key(subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload_hash)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key,
          &event.schema_version,&event.occurred_at,&payload_hash],
    ).await? == 1;
    if !first_delivery {
        let same: bool = tx
            .query_one(
                "SELECT schema_version=$6 AND occurred_at=$7 AND payload_hash=$8
             FROM watch_tower.ingest_event_key
             WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)",
                &[
                    &event.subject_id,
                    &event.domain_id,
                    &event.kind,
                    &event.source_id,
                    &event.event_key,
                    &event.schema_version,
                    &event.occurred_at,
                    &payload_hash,
                ],
            )
            .await?
            .get(0);
        anyhow::ensure!(
            same,
            "event key was replayed with different timestamp, schema, or payload"
        );
        let linked: Option<String> = tx
            .query_opt(
                "SELECT plan_id FROM watch_tower.timetable_plan_event_actual
                 WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)",
                &[
                    &event.subject_id,
                    &event.domain_id,
                    &event.kind,
                    &event.source_id,
                    &event.event_key,
                ],
            )
            .await?
            .map(|row| row.get(0));
        anyhow::ensure!(
            linked == event.plan_id,
            "event replay changed its plan link"
        );
        tx.commit().await?;
        return Ok(());
    }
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
            AND s.occurred_at < now()-t.retention",
            &[],
        )
        .await?;
    client.execute(
        "WITH expired AS (
           SELECT e.tableoid,e.ctid FROM watch_tower.ingest_event e
           JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
           WHERE e.occurred_at<now()-t.retention ORDER BY e.occurred_at LIMIT 5000 FOR UPDATE OF e SKIP LOCKED
         ) DELETE FROM watch_tower.ingest_event e USING expired x WHERE (e.tableoid,e.ctid)=(x.tableoid,x.ctid)", &[],
    ).await?;
    client
        .execute(
            "DELETE FROM watch_tower.ingest_event_key k
         USING watch_tower.ingest_type t
         WHERE (k.domain_id,k.kind,k.schema_version)=(t.domain_id,t.kind,t.schema_version)
           AND k.occurred_at<now()-t.retention",
            &[],
        )
        .await?;
    Ok(())
}
