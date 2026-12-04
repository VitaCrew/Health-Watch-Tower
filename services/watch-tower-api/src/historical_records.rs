use crate::store::AccountBindings;
use anyhow::{ensure, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    domain_id: String,
    record_type: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    known_at: DateTime<Utc>,
    sum_field: Option<String>,
}

pub(crate) async fn read(
    pool: &Pool,
    subject: &str,
    bindings: &AccountBindings,
    args: &Value,
) -> Result<Value> {
    crate::workload::bounded_query(|_| read_history(pool, subject, bindings, args)).await
}

async fn read_history(
    pool: &Pool,
    subject: &str,
    bindings: &AccountBindings,
    args: &Value,
) -> Result<Value> {
    let query: Query = serde_json::from_value(args.clone())?;
    ensure!(
        query.start < query.end && query.end - query.start <= chrono::Duration::days(31),
        "invalid historical time bounds"
    );
    let mut db = pool.get().await?;
    let tx = db.build_transaction().read_only(true).start().await?;
    tx.batch_execute(crate::workload::QUERY_STATEMENT_TIMEOUT).await?;
    let cutoff_valid: bool = tx
        .query_one(
            "SELECT $1::timestamptz<=statement_timestamp()",
            &[&query.known_at],
        )
        .await?
        .get(0);
    ensure!(
        cutoff_valid,
        "known_at cannot be in the future of the database journal"
    );
    let rows=tx.query(
        "SELECT r.id,h.revision,v.changed_at,occurred.at,v.snapshot->'payload'
        FROM watch_tower.retained_record r
        CROSS JOIN LATERAL (
            SELECT history.revision
            FROM watch_tower.record_revision history
            WHERE (history.subject_id,history.domain_id,history.record_id)=(r.subject_id,r.domain_id,r.id)
              AND history.changed_at<=$6
            ORDER BY history.revision DESC LIMIT 1
        ) h
        CROSS JOIN LATERAL watch_tower.visible_record_revision(r.subject_id,r.domain_id,r.id,h.revision,$7) v
        CROSS JOIN LATERAL (SELECT (v.snapshot->>'occurred_at')::timestamptz AS at) occurred
        WHERE (r.subject_id,r.domain_id,r.record_type)=($1,$2,$3) AND occurred.at >= $4 AND occurred.at < $5
        ORDER BY occurred.at,r.id LIMIT 501",
        &[&subject,&query.domain_id,&query.record_type,&query.start,&query.end,&query.known_at,&json!(bindings)],
    ).await?;
    tx.commit().await?;
    ensure!(
        rows.len() <= 500,
        "historical query exceeds 500 rows; shorten the occurrence period"
    );
    let mut total = 0.0;
    let mut values = 0;
    let records=rows.iter().map(|row|{
        let payload:Value=row.get(4);
        if let Some(value)=query.sum_field.as_ref().and_then(|field|payload.get(field)).and_then(Value::as_f64) {
            total+=value;values+=1;
        }
        json!({"id":row.get::<_,&str>(0),"revision":row.get::<_,i64>(1),
            "revision_recorded_at":row.get::<_,DateTime<Utc>>(2),"occurred_at":row.get::<_,DateTime<Utc>>(3),"payload":payload})
    }).collect::<Vec<_>>();
    ensure!(total.is_finite(), "historical sum exceeds numeric range");
    Ok(
        json!({"known_at":query.known_at,"axis":"record_revision.changed_at","records":records,"count":records.len(),
        "sum":(values>0).then_some(total),"values":values}),
    )
}
