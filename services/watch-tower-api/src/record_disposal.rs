use anyhow::{Context, Result};
use serde_json::Value;
use std::collections::BTreeSet;
use tokio_postgres::Transaction;

#[derive(Clone, Copy)]
pub(crate) struct Scope<'a> {
    pub subject: &'a str,
    pub domain: &'a str,
    pub record: &'a str,
}

pub(crate) enum Phase {
    Capture,
    Redact(Value),
}

/// Shared finalization runs only after workflow cancellation is durable.
/// A projection is cleaned in the same transaction as the canonical record.
pub async fn finish(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    record: &str,
) -> Result<Option<BTreeSet<String>>> {
    let scope = Scope {
        subject,
        domain,
        record,
    };
    let Some(row) = tx
        .query_opt(
            "SELECT record_type FROM watch_tower.record
         WHERE (subject_id,domain_id,id)=($1,$2,$3) FOR UPDATE",
            &[&subject, &domain, &record],
        )
        .await?
    else {
        return Ok(None);
    };
    let record_type: &str = row.get(0);
    let subscriptions = tx
        .query(
            "SELECT DISTINCT consumer FROM watch_tower.record_disposal_subscription
         WHERE domain_filter IN ('',$1) AND record_type_filter IN ('',$2)
         ORDER BY consumer",
            &[&domain, &record_type],
        )
        .await?;
    let mut captures = Vec::with_capacity(subscriptions.len());
    for subscription in subscriptions {
        let consumer: String = subscription.get(0);
        let captured = crate::record_journal_consumers::dispose(tx,&consumer,scope,Phase::Capture).await?;
        captures.push((consumer, captured));
    }
    let deleted: bool = tx
        .query_one(
            "SELECT watch_tower.dispose_record($1,$2,$3)",
            &[&subject, &domain, &record],
        )
        .await?
        .get(0);
    if !deleted {
        return Ok(None);
    }
    let mut updated = BTreeSet::new();
    for (consumer, captured) in captures {
        let changed = crate::record_journal_consumers::dispose(tx,&consumer,scope,Phase::Redact(captured))
            .await?
            .as_bool()
            .context("record projection did not return a deletion status")?;
        if changed {
            updated.insert(consumer);
        }
    }
    Ok(Some(updated))
}
