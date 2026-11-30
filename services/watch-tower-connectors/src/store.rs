use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use tokio_postgres::NoTls;

#[cfg(any(test, feature = "test-fixtures"))]
pub const SUBJECT: &str = "synthetic-mvp";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CloudSyncReceipt {
    pub id: i64,
    pub subject_id: String,
    pub provider: String,
    pub request_sha256: String,
    pub run_id: Option<String>,
    pub observed_at_unix: i64,
}

pub async fn connect(url: &str) -> Result<Pool> {
    let config: tokio_postgres::Config =
        url.parse().context("invalid connector database configuration")?;
    let manager = Manager::from_config(
        config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Verified,
        },
    );
    let pool = Pool::builder(manager).max_size(8).build()?;
    let mut client = pool.get().await.context("connecting to connector PostgreSQL")?;
    watch_tower_core::database::initialize_database(&mut client).await?;
    Ok(pool)
}

#[cfg(any(test, feature = "test-fixtures"))]
pub async fn connect_fixture(url: &str) -> Result<Pool> {
    let pool = connect(url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    tx.query_one("SELECT pg_advisory_xact_lock(17842, 1)", &[]).await?;
    let absent: bool = tx
        .query_one("SELECT to_regnamespace('watch_tower_connectors') IS NULL", &[])
        .await?
        .get(0);
    if absent {
        tx.batch_execute(include_str!("../tests/fixtures/retired-adapters.sql"))
            .await.context("installing test-only adapter tables")?;
        tx.batch_execute("SET LOCAL search_path = public").await?;
    }
    tx.batch_execute(include_str!("../tests/fixtures/synthetic.sql"))
        .await.context("loading synthetic test fixtures")?;
    tx.commit().await?;
    Ok(pool)
}

/// Claim payload-free cloud snapshot receipts for the Watch Tower common
/// validation ledger. The outbox remains connector-owned and is read through this
/// owner API rather than by querying watch_tower_connectors from Watch Tower SQL.
pub async fn claim_cloud_sync_receipts(
    pool: &Pool,
    worker_id: &str,
    limit: i64,
) -> Result<Vec<CloudSyncReceipt>> {
    anyhow::ensure!(
        (1..=120).contains(&worker_id.len())
            && worker_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte)),
        "invalid cloud receipt worker ID"
    );
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let rows = tx
        .query(
            "WITH picked AS (
                 SELECT id FROM watch_tower_connectors.watch_tower_record_outbox
                 WHERE delivered_at IS NULL AND (lease_until IS NULL OR lease_until < now())
                 ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED
             )
             UPDATE watch_tower_connectors.watch_tower_record_outbox AS outbox
             SET lease_owner=$2, lease_until=now()+interval '2 minutes', attempts=outbox.attempts+1
             FROM picked WHERE outbox.id=picked.id
             RETURNING outbox.id,outbox.subject_id,outbox.provider,outbox.request_sha256,outbox.run_id::text,
                       EXTRACT(EPOCH FROM outbox.observed_at)::bigint",
            &[&limit.clamp(1, 100), &worker_id],
        )
        .await?;
    let receipts = rows
        .into_iter()
        .map(|row| CloudSyncReceipt {
            id: row.get(0),
            subject_id: row.get(1),
            provider: row.get(2),
            request_sha256: row.get(3),
            run_id: row.get(4),
            observed_at_unix: row.get(5),
        })
        .collect();
    tx.commit().await?;
    Ok(receipts)
}

pub async fn mark_cloud_sync_receipt_delivered(
    pool: &Pool,
    receipt_id: i64,
    worker_id: &str,
) -> Result<bool> {
    let client = pool.get().await?;
    let changed = client
        .execute(
            "UPDATE watch_tower_connectors.watch_tower_record_outbox
             SET delivered_at=COALESCE(delivered_at,now()),lease_owner=NULL,lease_until=NULL
             WHERE id=$1 AND lease_owner=$2 AND delivered_at IS NULL",
            &[&receipt_id, &worker_id],
        )
        .await?;
    Ok(changed == 1)
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod health_status_tests;
