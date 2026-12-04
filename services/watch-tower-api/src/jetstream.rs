use std::time::Duration;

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
const ADVISORY_STREAM: &str = "WATCH_TOWER_INGEST_ADVISORIES";
const MAX_DELIVERIES_SUBJECT: &str =
    "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.WATCH_TOWER_INGEST.watch_tower_postgres_writer";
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
    crate::settings::secret("WATCH_TOWER_NATS_URL")
}

pub(crate) fn replica_count() -> Result<usize> {
    let replicas = match std::env::var("WATCH_TOWER_NATS_REPLICAS") {
        Ok(value) => value.parse().context("invalid WATCH_TOWER_NATS_REPLICAS")?,
        Err(std::env::VarError::NotPresent) => 1,
        Err(error) => return Err(error.into()),
    };
    anyhow::ensure!(matches!(replicas, 1 | 3 | 5), "JetStream requires 1, 3 or 5 replicas");
    Ok(replicas)
}

async fn client() -> Result<async_nats::Client> {
    Ok(NATS
        .get_or_try_init(|| async {
            let uri = endpoint()?;
            let endpoints: Vec<_> = uri.split(',').map(str::trim).collect();
            let mut options = async_nats::ConnectOptions::new();
            let user = crate::settings::optional_secret("WATCH_TOWER_NATS_USERNAME")?;
            let password = crate::settings::optional_secret("WATCH_TOWER_NATS_PASSWORD")?;
            match (user, password) {
                (Some(user), Some(password)) => {
                    options = options.user_and_password(user, password);
                }
                (None, None) => {}
                _ => anyhow::bail!("configure both NATS username and password"),
            }
            if let Some(ca) = std::env::var_os("WATCH_TOWER_NATS_CA_FILE") {
                options = options.require_tls(true).add_root_certificates(ca.into());
            }
            options.connect(endpoints)
                .await
                .map_err(anyhow::Error::from)
        })
        .await?
        .clone())
}

async fn consumer(max_deliver: i64) -> Result<(jetstream::stream::Stream, PullConsumer)> {
    let jetstream = jetstream::new(client().await?);
    let replicas = replica_count()?;
    let stream = jetstream
        .get_or_create_stream(jetstream::stream::Config {
            name: STREAM.to_owned(),
            subjects: vec!["watch_tower.ingest.>".into()],
            storage: StorageType::File,
            num_replicas: replicas,
            max_age: Duration::from_secs(7 * 24 * 60 * 60),
            max_bytes: 10 * 1024 * 1024 * 1024,
            discard: DiscardPolicy::New,
            ..Default::default()
        })
        .await?;
    verify_replicas(&stream, replicas)?;
    let consumer = stream
        .get_or_create_consumer::<jetstream::consumer::pull::Config>(
            DURABLE,
            jetstream::consumer::pull::Config {
                durable_name: Some(DURABLE.to_owned()),
                ack_policy: jetstream::consumer::AckPolicy::Explicit,
                ack_wait: Duration::from_secs(60),
                max_deliver,
                ..Default::default()
            },
        )
        .await?;
    Ok((stream, consumer))
}

pub async fn enqueue(pool: &Pool, event: &Event) -> Result<String> {
    enqueue_many(pool, std::slice::from_ref(event)).await?;
    Ok(STREAM.to_owned())
}

pub async fn enqueue_many(pool: &Pool, events: &[Event]) -> Result<()> {
    let js = jetstream::new(client().await.map_err(|_| BrokerUnavailable)?);
    let payloads = events
        .iter()
        .map(serde_json::to_vec)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut acknowledgements = futures_util::stream::iter(payloads.into_iter().enumerate().map(|(index, payload)| {
        let js = js.clone();
        async move {
            js.publish("watch_tower.ingest.event", payload.into())
                .await.map_err(|_| BrokerUnavailable)?
                .await.map_err(|_| BrokerUnavailable)?;
            Ok::<usize, anyhow::Error>(index)
        }
    }))
    .buffer_unordered(32);
    while let Some(index) = acknowledgements.try_next().await? {
        if let Err(error) = mark_queued(pool, &events[index]).await {
            eprintln!("could not persist an acknowledged event queue receipt: {error}");
        }
    }
    Ok(())
}

pub(crate) async fn trace_id(pool:&Pool,event:&Event)->Result<Option<String>> {
    Ok(pool.get().await?.query_opt("SELECT trace_id::text FROM watch_tower.ingest_event_key
        WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key])
        .await?.and_then(|row|row.get(0)))
}

async fn mark_queued(pool: &Pool, event: &Event) -> Result<()> {
    let db = pool.get().await?;
    let hash = crate::ingest::admission::payload_hash(event)?;
    db.execute(
        "UPDATE watch_tower.ingest_event_key SET queued_at=coalesce(queued_at,clock_timestamp())
         WHERE (subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload_hash)=($1,$2,$3,$4,$5,$6,$7,$8)
           AND requested_plan_id IS NOT DISTINCT FROM $9 AND queued_at IS NULL",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key,
          &event.schema_version,&event.occurred_at,&hash.as_ref(),&event.plan_id],
    ).await?;
    Ok(())
}

#[derive(Debug)]
pub(crate) struct BrokerUnavailable;

impl std::fmt::Display for BrokerUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Event broker could not confirm admission; retry with the same event key")
    }
}

impl std::error::Error for BrokerUnavailable {}

static WRITER_AVAILABLE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub(crate) fn supervise_writer(pool: Pool) {
    tokio::spawn(async move {
        loop {
            match start_writer_with_limits(pool.clone(), 20, RETRY_DELAY).await {
                Ok(()) => break,
                Err(error) => eprintln!("JetStream writer initialization will retry: {error:#}"),
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

pub(crate) async fn readiness(enabled: bool) -> (bool, bool) {
    if !enabled {
        return (false, false);
    }
    let broker = if let Some(client) = NATS.get() {
        tokio::time::timeout(Duration::from_millis(750), async {
            let stream = jetstream::new(client.clone()).get_stream(STREAM).await.ok()?;
            stream.get_consumer::<jetstream::consumer::pull::Config>(DURABLE).await.ok()
        }).await.is_ok_and(|result| result.is_some())
    } else {
        false
    };
    (broker, broker && WRITER_AVAILABLE.load(std::sync::atomic::Ordering::Relaxed))
}

pub(crate) async fn start_writer_with_limits(pool: Pool, max_deliver: i64, retry_delay: Duration) -> Result<()> {
    let advisory = advisory_consumer().await.context("initializing JetStream delivery advisories")?;
    let (stream, mut active_consumer) = consumer(max_deliver)
        .await
        .context("initializing Watch Tower JetStream stream")?;
    tokio::spawn(process_advisories(pool.clone(), stream, advisory));
    tokio::spawn(async move {
        loop {
            let mut messages = match active_consumer.messages().await {
                Ok(messages) => {
                    WRITER_AVAILABLE.store(true, std::sync::atomic::Ordering::Relaxed);
                    messages
                },
                Err(error) => {
                    eprintln!("JetStream consumer reconnecting: {error}");
                    WRITER_AVAILABLE.store(false, std::sync::atomic::Ordering::Relaxed);
                    if let Ok((_, refreshed)) = consumer(max_deliver).await {
                        active_consumer = refreshed;
                    }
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
                            Some(AckKind::Nak(Some(retry_delay)))
                        }
                    };
                    if let Some(acknowledgement) = acknowledgement {
                        if let Err(error) = message.ack_with(acknowledgement).await {
                            eprintln!("JetStream acknowledgement failed: {error}");
                        }
                        continue;
                    }
                }
                let backlog=message.info().is_ok_and(|info|
                    chrono::Utc::now().timestamp().saturating_sub(info.published.unix_timestamp())>=5);
                let event = serde_json::from_slice::<Event>(&message.payload);
                let acknowledgement = match &event {
                    Ok(event) => match monitored_persist(&pool,event,backlog).await {
                        Ok(()) => AckKind::Ack,
                        Err(error) if retryable(&error) => {
                            let sequence = message.info().ok().map(|info| info.stream_sequence);
                            let sqlstate = postgres_error(&error).and_then(|error| error.code());
                            eprintln!("Watch Tower event write will retry: stream_sequence={sequence:?} sqlstate={sqlstate:?}");
                            AckKind::Nak(Some(retry_delay))
                        }
                        Err(error) => {
                            let code = error.downcast_ref::<RejectedEvent>()
                                .map_or("event_storage_failed", |error| error.code);
                            let sqlstate = postgres_error(&error).and_then(|error| error.code());
                            terminate_delivery(&pool, &message, Some(event), code, sqlstate.map(|code| code.code()), retry_delay).await
                        }
                    },
                    Err(_) => terminate_delivery(&pool, &message, None, "event_message_invalid", None, retry_delay).await,
                };
                if let Err(error) = message.ack_with(acknowledgement).await {
                    eprintln!("JetStream acknowledgement failed: {error}");
                }
            }
            WRITER_AVAILABLE.store(false, std::sync::atomic::Ordering::Relaxed);
            if let Ok((_, refreshed)) = consumer(max_deliver).await {
                active_consumer = refreshed;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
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
    retry_delay: Duration,
) -> AckKind {
    let saved = match delivery_identity(message) {
        Ok(identity) => record_event_failure(pool, identity, event, reason, sqlstate, None).await,
        Err(error) => Err(error),
    };
    match saved {
        Ok(()) => AckKind::Term,
        Err(error) => {
            eprintln!("Watch Tower could not record terminal event failure: {error}");
            AckKind::Nak(Some(retry_delay))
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

#[derive(Deserialize)]
struct DeliveryExhausted {
    id: String,
    timestamp: chrono::DateTime<chrono::Utc>,
    stream_seq: u64,
    deliveries: i64,
}

async fn advisory_consumer() -> Result<PullConsumer> {
    let replicas = replica_count()?;
    let stream = jetstream::new(client().await?).get_or_create_stream(jetstream::stream::Config {
        name: ADVISORY_STREAM.to_owned(),
        subjects: vec![MAX_DELIVERIES_SUBJECT.to_owned()],
        storage: StorageType::File,
        num_replicas: replicas,
        max_age: Duration::from_secs(7 * 24 * 60 * 60),
        ..Default::default()
    }).await?;
    verify_replicas(&stream, replicas)?;
    Ok(stream.get_or_create_consumer(
        DURABLE, jetstream::consumer::pull::Config {
            durable_name: Some(DURABLE.to_owned()),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        },
    ).await?)
}

fn verify_replicas(stream: &jetstream::stream::Stream, replicas: usize) -> Result<()> {
    let config = &stream.cached_info().config;
    anyhow::ensure!(
        config.num_replicas == replicas,
        "JetStream stream {} has {} replicas; deployment requires {replicas}",
        config.name,
        config.num_replicas
    );
    Ok(())
}

async fn process_advisories(pool: Pool, stream: jetstream::stream::Stream, mut consumer: PullConsumer) {
    loop {
        match consumer.messages().await {
            Ok(mut messages) => while let Some(delivery) = messages.next().await {
                let message = match delivery {
                    Ok(message) => message,
                    Err(error) => {
                        eprintln!("JetStream advisory receive failed: {error}");
                        break;
                    }
                };
                let ack = match serde_json::from_slice::<DeliveryExhausted>(&message.payload) {
                    Ok(advisory) => match save_exhausted_delivery(&pool, &stream, advisory).await {
                        Ok(()) => AckKind::Ack,
                        Err(error) => {
                            eprintln!("Watch Tower could not record retry exhaustion: {error}");
                            AckKind::Nak(Some(RETRY_DELAY))
                        }
                    },
                    Err(error) => {
                        eprintln!("Invalid JetStream max-deliveries advisory: {error}");
                        AckKind::Term
                    }
                };
                if let Err(error) = message.ack_with(ack).await {
                    eprintln!("JetStream advisory acknowledgement failed: {error}");
                }
            },
            Err(error) => eprintln!("JetStream advisory consumer reconnecting: {error}"),
        }
        if let Ok(refreshed) = advisory_consumer().await {
            consumer = refreshed;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn save_exhausted_delivery(pool: &Pool, stream: &jetstream::stream::Stream, advisory: DeliveryExhausted) -> Result<()> {
    let (published, event) = match stream.get_raw_message(advisory.stream_seq).await {
        Ok(message) => (
            chrono::DateTime::from_timestamp(message.time.unix_timestamp(), message.time.nanosecond())
                .context("event publication timestamp is out of range")?,
            serde_json::from_slice::<Event>(&message.payload).ok(),
        ),
        Err(error) if error.kind() == jetstream::stream::RawMessageErrorKind::NoMessageFound => {
            (advisory.timestamp, None)
        }
        Err(error) => return Err(error.into()),
    };
    let identity = (i64::try_from(advisory.stream_seq)?, published, advisory.deliveries);
    record_event_failure(pool, identity, event.as_ref(), "event_retry_exhausted", None, Some(&advisory.id)).await
}

async fn record_event_failure(
    pool: &Pool,
    identity: (i64, chrono::DateTime<chrono::Utc>, i64),
    event: Option<&Event>,
    reason: &str,
    sqlstate: Option<&str>,
    advisory_id: Option<&str>,
) -> Result<()> {
    let (sequence, published, attempts) = identity;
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
    let reported = tx.execute(
        "INSERT INTO watch_tower.ingest_event_failure
          (stream_sequence,published_at,subject_id,domain_id,kind,reason_code,sqlstate,attempts,advisory_id)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING",
        &[&sequence,&published,&subject,&domain,&kind,&reason,&sqlstate,&attempts,&advisory_id],
    ).await?;
    if reported != 0 {
        if let Some(event) = event {
            admission::record_storage_failure(&*tx, event).await?;
        }
    }
    tx.commit().await?;
    eprintln!("Watch Tower event write terminated: stream_sequence={sequence} reason={reason} sqlstate={sqlstate:?}");
    Ok(())
}

async fn monitored_persist(pool:&Pool,event:&Event,backlog:bool)->Result<()> {
    let started=std::time::Instant::now();
    let result=persist(pool,event).await;
    crate::workload::observe_commit(started.elapsed(),backlog || result.as_ref().err().is_some_and(retryable));
    result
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
    match admission::receipt_state(&*tx,event,hash.as_ref()).await? {
        Some((false,_)) => return Err(rejection(Rejection::Replay)),
        Some((true,true)) => {
            tx.commit().await?;
            return Ok(());
        }
        _ => {}
    }
    if crate::data_quality::defer(&tx,event).await? {
        admission::reserve_receipt(&*tx,event,hash.as_ref()).await.map_err(rejection)?;
        tx.commit().await?;
        return Ok(());
    }
    let linked_record_type = admission::validate_plan(&*tx, event).await.map_err(rejection)?;
    admission::reserve_receipt(&*tx,event,hash.as_ref()).await.map_err(rejection)?;
    admission::confirm_storage(&*tx, event).await?;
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
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    tx.query_one("SELECT watch_tower.discard_state_inputs(NULL,NULL,NULL)", &[]).await?;
    admission::purge_expired_events(&tx).await?;
    tx.execute("DELETE FROM watch_tower.event_quality_decision WHERE ctid IN
      (SELECT ctid FROM watch_tower.event_quality_decision WHERE expires_at<=now() LIMIT 250 FOR UPDATE SKIP LOCKED)",&[]).await?;
    tx.execute("DELETE FROM watch_tower.followup_execution_grant WHERE ctid IN
      (SELECT ctid FROM watch_tower.followup_execution_grant WHERE expires_at<=now()-interval '30 days' LIMIT 250 FOR UPDATE SKIP LOCKED)",&[]).await?;
    tx.execute("WITH expired AS (SELECT subject_id,comparison_scope,day_utc
        FROM watch_tower.rule_comparison_partition WHERE expires_at<=now() ORDER BY expires_at
        LIMIT 250 FOR UPDATE SKIP LOCKED)
        DELETE FROM watch_tower.rule_comparison_partition snapshot USING expired e
        WHERE (snapshot.subject_id,snapshot.comparison_scope,snapshot.day_utc)=(e.subject_id,e.comparison_scope,e.day_utc)",&[]).await?;
    tx.execute("WITH expired AS (SELECT subject_id,domain_id,source_id,run_id FROM watch_tower.source_sync_run
        WHERE expires_at<=now() ORDER BY expires_at LIMIT 250 FOR UPDATE SKIP LOCKED)
        DELETE FROM watch_tower.source_sync_run run USING expired e
        WHERE (run.subject_id,run.domain_id,run.source_id,run.run_id)=(e.subject_id,e.domain_id,e.source_id,e.run_id)",&[]).await?;
    tx.commit().await?;
    Ok(())
}
