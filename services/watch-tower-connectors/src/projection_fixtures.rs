//! Test fixtures for source projection writes and permission-filtered replay.

use crate::observation_journal;
use anyhow::Result;
use deadpool_postgres::Pool;
use serde_json::{json, Value};
use tokio_postgres::Transaction;
pub use crate::source_projection::record_reference;
use watch_tower_core::state_journal::StateEvent;
const RECORD_REVISION_APPLIED: &str = "record_revision_applied";

/// Journal event IDs and causation IDs use the same scoped record reference.
#[cfg(any(test, feature = "test-fixtures"))]
fn record_event_id(domain: &str, record_id: &str, revision: i64) -> String {
    format!("{}:{revision}", record_reference(domain, record_id))
}

#[cfg(any(test, feature = "test-fixtures"))]
pub async fn append_record_change(
    tx: &Transaction<'_>,
    subject_id: &str,
    domain: &str,
    record_id: &str,
    record_type: &str,
    revision: i64,
    deleted: bool,
    fact: Value,
    occurred_at: chrono::DateTime<chrono::Utc>,
    actor_id: &str,
) -> Result<i64> {
    let reference = record_reference(domain, record_id);
    observation_journal(subject_id)
        .append(
            tx,
            &StateEvent {
                event_id: record_event_id(domain, record_id, revision),
                event_type: RECORD_REVISION_APPLIED.into(),
                event_version: 1,
                actor_id: actor_id.to_owned(),
                occurred_at,
                source_ref: Some(reference.clone()),
                correlation_id: Some(record_id.to_owned()),
                causation_id: (revision > 1)
                    .then(|| record_event_id(domain, record_id, revision - 1)),
                consent_version: None,
                rule_version: None,
                payload: json!({
                    "record_type":record_type,
                    "revision":revision,
                    "supersedes_revision":(revision > 1).then_some(revision - 1),
                    "deleted":deleted,
                    "fact":if deleted { Value::Null } else { fact }
                }),
            },
            None,
        )
        .await
}

/// Inspect filtered state for the requested visibility scope.
#[cfg(any(test, feature = "test-fixtures"))]
pub async fn current_state(
    pool: &Pool,
    subject_id: &str,
    domain: &str,
) -> Result<Option<(i64, Value)>> {
    let db = pool.get().await?;
    let row = db
        .query_opt(
            "SELECT revision,watch_tower_connectors.visible_connector_state(subject_id,$2,state)
             FROM watch_tower.state_machine_current WHERE subject_id=$1 AND (domain_id,machine_id)=('health','connector-observations')",
            &[&subject_id,&domain],
        )
        .await?;
    Ok(row.map(|row| (row.get(0), row.get(1))))
}

/// Replay the shared journal and apply the connector visibility policy.
#[cfg(any(test, feature = "test-fixtures"))]
pub async fn replay_state(pool: &Pool, subject_id: &str, domain: &str) -> Result<(i64, Value)> {
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let (sequence, state) = observation_journal(subject_id).replay(&tx).await?;
    let visible: Value = tx
        .query_one(
            "SELECT watch_tower_connectors.visible_connector_state($1,$2,$3)",
            &[&subject_id, &domain, &state],
        )
        .await?
        .get(0);
    tx.commit().await?;
    Ok((sequence, visible))
}

pub async fn replay(tx: &Transaction<'_>, subject: &str) -> Result<(i64, Value)> {
    observation_journal(subject).replay(tx).await
}
