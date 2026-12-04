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
    let query: Query = serde_json::from_value(args.clone())?;
    ensure!(
        query.start < query.end && query.end - query.start <= chrono::Duration::days(31),
        "invalid historical time bounds"
    );
    let db = pool.get().await?;
    let cutoff_valid: bool = db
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
    let rows=db.query(
        "SELECT r.id,v.revision,h.changed_at,occurred.at,v.snapshot->'payload'
        FROM watch_tower.retained_record r
        JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
        JOIN LATERAL (
            SELECT history.revision,history.changed_at,history.operation
            FROM watch_tower.record_revision history
            WHERE (history.subject_id,history.domain_id,history.record_id)=(r.subject_id,r.domain_id,r.id)
              AND history.changed_at<=$6
            ORDER BY history.revision DESC LIMIT 1
        ) h ON h.operation<>'deleted'
        JOIN watch_tower.retained_record_revision v ON (v.subject_id,v.domain_id,v.record_id,v.revision)
            =(r.subject_id,r.domain_id,r.id,h.revision)
        CROSS JOIN LATERAL (SELECT (v.snapshot->>'occurred_at')::timestamptz AS at) occurred
        WHERE (r.subject_id,r.domain_id,r.record_type)=($1,$2,$3) AND occurred.at >= $4 AND occurred.at < $5
          AND watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,v.snapshot->'payload')
          AND (t.record_change_policy->>'owner_field' IS NULL OR
              (coalesce(r.payload->>(t.record_change_policy->>'owner_field'),r.subject_id)
                =coalesce($7::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id)
               AND coalesce((v.snapshot->'payload')->>(t.record_change_policy->>'owner_field'),r.subject_id)
                =coalesce($7::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id)))
        ORDER BY occurred.at,r.id LIMIT 501",
        &[&subject,&query.domain_id,&query.record_type,&query.start,&query.end,&query.known_at,&json!(bindings)],
    ).await?;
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
