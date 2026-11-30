use crate::record_disposal::{Phase, Scope};
use crate::timetable::journal::Change;
use anyhow::{Context, Result};
use serde_json::{json, Value};
use tokio_postgres::Transaction;

struct Consumer {
    capture: Option<u32>,
    redact: Option<u32>,
}

async fn registered_consumer(tx: &Transaction<'_>, id: &str) -> Result<Consumer> {
    let row = tx
        .query_opt(
            "SELECT capture_handler::oid,redact_handler::oid
         FROM watch_tower.record_lifecycle_consumer WHERE id=$1 FOR SHARE",
            &[&id],
        )
        .await?
        .with_context(|| format!("unknown record lifecycle consumer {id}"))?;
    Ok(Consumer {
        capture: row.get(0),
        redact: row.get(1),
    })
}

async fn invoke_handler(
    tx: &Transaction<'_>,
    handler: u32,
    input: &Value,
    read_only: bool,
) -> Result<Value> {
    Ok(tx
        .query_one(
            "SELECT watch_tower.invoke_record_lifecycle_consumer($1::oid::regprocedure,$2,$3)",
            &[&handler, &input, &read_only],
        )
        .await?
        .try_get(0)?)
}

pub(crate) async fn project(
    tx: &Transaction<'_>,
    consumer: &str,
    change: &Change<'_>,
    actor: &str,
) -> Result<()> {
    tx.query_one(
        "SELECT watch_tower.deliver_record_journal($1,$2)",
        &[
            &consumer,
            &json!({
                "subject_id":change.subject,"domain_id":change.domain,"record_id":change.record_id,
                "record_type":change.record_type,"revision":change.revision,"operation":"confirmed",
                "occurred_at":change.occurred_at,"actor_id":actor,"payload":change.payload
            }),
        ],
    )
    .await?;
    Ok(())
}

pub(crate) async fn dispose(
    tx: &Transaction<'_>,
    consumer: &str,
    scope: Scope<'_>,
    phase: Phase,
) -> Result<Value> {
    let registered = registered_consumer(tx, consumer).await?;
    let mut input = json!({
        "subject_id":scope.subject,"domain_id":scope.domain,"record_id":scope.record
    });
    match phase {
        Phase::Capture => {
            let handler = registered
                .capture
                .context("missing record capture handler")?;
            invoke_handler(tx, handler, &input, true).await
        }
        Phase::Redact(captured) => {
            let handler = registered
                .redact
                .context("missing record redaction handler")?;
            input["captured"] = captured;
            invoke_handler(tx, handler, &input, false).await
        }
    }
}
