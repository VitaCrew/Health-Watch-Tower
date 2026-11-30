use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio_postgres::Transaction;

pub(crate) struct Change<'a> {
    pub subject: &'a str,
    pub domain: &'a str,
    pub record_id: &'a str,
    pub record_type: &'a str,
    pub revision: i64,
    pub occurred_at: DateTime<Utc>,
    pub payload: Value,
}

pub(super) async fn publish_confirmation(
    tx: &Transaction<'_>,
    change: Change<'_>,
    source_adapter: Option<&str>,
) -> Result<()> {
    let consumers = tx
        .query(
            "WITH consumers AS (
                SELECT consumer FROM watch_tower.record_journal_subscription
                WHERE (domain_id,record_type,operation)=($1,$2,'confirmed')
                UNION SELECT consumer FROM watch_tower.plan_response_journal_subscription
                WHERE source_adapter=$3
             )
             SELECT c.consumer,r.actor_id FROM consumers c
             JOIN watch_tower.record_lifecycle_consumer handler ON handler.id=c.consumer
             LEFT JOIN watch_tower.record_revision r
               ON (r.subject_id,r.domain_id,r.record_id,r.revision)=($4,$1,$5,$6)
             WHERE handler.journal_handler IS NOT NULL
             ORDER BY c.consumer",
            &[
                &change.domain,
                &change.record_type,
                &source_adapter,
                &change.subject,
                &change.record_id,
                &change.revision,
            ],
        )
        .await?;
    for consumer in consumers {
        let actor: Option<&str> = consumer.get(1);
        crate::record_journal_consumers::project(
            tx,
            consumer.get(0),
            &change,
            actor.context("missing journal revision")?,
        )
        .await?;
    }
    Ok(())
}
