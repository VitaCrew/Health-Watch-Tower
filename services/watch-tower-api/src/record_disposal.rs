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
    let captures = capture(tx, scope, record_type).await?;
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
    Ok(Some(redact(tx, scope, captures).await?))
}

type Captures = Vec<(String, Value)>;

/// Collect references while the original record and its revisions still exist.
async fn capture(tx: &Transaction<'_>, scope: Scope<'_>, record_type: &str) -> Result<Captures> {
    let subscriptions = tx
        .query(
            "SELECT DISTINCT consumer FROM watch_tower.record_disposal_subscription
         WHERE domain_filter IN ('',$1) AND record_type_filter IN ('',$2)
         ORDER BY consumer",
            &[&scope.domain, &record_type],
        )
        .await?;
    let mut captures = Vec::with_capacity(subscriptions.len());
    for subscription in subscriptions {
        let consumer: String = subscription.get(0);
        let captured =
            crate::record_journal_consumers::dispose(tx, &consumer, scope, Phase::Capture).await?;
        captures.push((consumer, captured));
    }
    Ok(captures)
}

async fn redact(
    tx: &Transaction<'_>,
    scope: Scope<'_>,
    captures: Captures,
) -> Result<BTreeSet<String>> {
    let mut updated = BTreeSet::new();
    for (consumer, captured) in captures {
        let changed =
            crate::record_journal_consumers::dispose(tx, &consumer, scope, Phase::Redact(captured))
                .await?
                .as_bool()
                .context("record projection did not return a deletion status")?;
        if changed {
            updated.insert(consumer);
        }
    }
    Ok(updated)
}

pub(crate) struct SubjectRecordCleanup {
    domain: String,
    record: String,
    captures: Captures,
}

/// The subject-erasure transaction holds the record table lock while it
/// gathers references and removes the original records.
pub(crate) async fn capture_subject(
    tx: &Transaction<'_>,
    subject: &str,
) -> Result<Vec<SubjectRecordCleanup>> {
    let rows = tx
        .query(
            "SELECT r.domain_id,r.id,r.record_type FROM watch_tower.record r
         WHERE r.subject_id=$1 AND EXISTS (
             SELECT FROM watch_tower.record_disposal_subscription s
              WHERE s.domain_filter IN ('',r.domain_id)
                AND s.record_type_filter IN ('',r.record_type))
         ORDER BY r.domain_id,r.id",
            &[&subject],
        )
        .await?;
    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        let domain: String = row.get(0);
        let record: String = row.get(1);
        let captures = capture(
            tx,
            Scope {
                subject,
                domain: &domain,
                record: &record,
            },
            row.get(2),
        )
        .await?;
        records.push(SubjectRecordCleanup {
            domain,
            record,
            captures,
        });
    }
    Ok(records)
}

pub(crate) async fn redact_subject(
    tx: &Transaction<'_>,
    subject: &str,
    records: Vec<SubjectRecordCleanup>,
) -> Result<()> {
    for entry in records {
        redact(
            tx,
            Scope {
                subject,
                domain: &entry.domain,
                record: &entry.record,
            },
            entry.captures,
        )
        .await?;
    }
    Ok(())
}
