use anyhow::{ensure, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use serde::Deserialize;
use serde_json::{json, Value};

pub(super) fn tool() -> Value {
    json!({"name":"get_runtime_reconciliation","description":"Inspect one subject and domain for ingestion receipt discrepancies and stale rule work. Returns identifiers and status without payloads.",
        "inputSchema":{"type":"object","properties":{"subject_id":{"type":"string"},"domain_id":{"type":"string"},
            "start":{"type":"string","format":"date-time"},"end":{"type":"string","format":"date-time"},
            "limit":{"type":"integer","minimum":1,"maximum":200}},
            "required":["subject_id","domain_id","start","end"],"additionalProperties":false},
        "annotations":{"readOnlyHint":true}})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    subject_id: String,
    domain_id: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    limit: Option<i64>,
}

pub(super) async fn inspect(pool: &Pool, args: &Value) -> Result<Value> {
    let request: Request = serde_json::from_value(args.clone())?;
    let limit = request.limit.unwrap_or(100);
    ensure!(
        (1..=200).contains(&limit),
        "limit must be between 1 and 200"
    );
    ensure!(
        !request.subject_id.is_empty()
            && !request.domain_id.is_empty()
            && request.subject_id.len() <= 160
            && request.domain_id.len() <= 160,
        "invalid reconciliation scope"
    );
    ensure!(
        request.start < request.end && request.end - request.start <= chrono::Duration::days(7),
        "select a reconciliation range of at most seven days"
    );
    let mut client = pool.get().await?;
    let tx = client.build_transaction().read_only(true).start().await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    let rows = tx.query(
        "WITH receipt_issues AS (
            SELECT k.occurred_at AS at, k.event_key AS key, 'event_receipt'::text AS stage,
                   k.kind,k.source_id,
                   CASE WHEN q.state IN ('held','rejected') AND q.expires_at>now() THEN 'quality_'||q.state
                        WHEN k.storage_failed_at IS NOT NULL THEN 'storage_failed'
                        WHEN k.persisted THEN 'confirmed_row_missing'
                        WHEN e.event_key IS NOT NULL THEN 'durable_row_unconfirmed'
                        WHEN k.queued_at IS NOT NULL THEN 'awaiting_storage'
                        ELSE 'publication_unconfirmed' END AS state
            FROM watch_tower.ingest_event_key k
            JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
            LEFT JOIN watch_tower.ingest_event e
              ON (e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key,e.occurred_at,e.schema_version)=
                 (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key,k.occurred_at,k.schema_version)
            LEFT JOIN watch_tower.event_quality_decision q
              ON (q.subject_id,q.domain_id,q.kind,q.source_id,q.event_key)=
                 (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key)
            WHERE (k.subject_id,k.domain_id)=($1,$2) AND k.occurred_at >= $3 AND k.occurred_at < $4
              AND k.occurred_at>=watch_tower.retention_cutoff(t.retention)
              AND ((k.persisted AND e.event_key IS NULL)
                OR (NOT k.persisted AND (q.state IN ('held','rejected') OR k.storage_failed_at IS NOT NULL
                   OR e.event_key IS NOT NULL OR coalesce(k.queued_at,k.reserved_at)<now()-interval '5 minutes')))
        ), orphan_rows AS (
            SELECT e.occurred_at,e.event_key,'event_receipt',e.kind,e.source_id,'durable_row_without_receipt'
            FROM watch_tower.retained_ingest_event e
            WHERE (e.subject_id,e.domain_id)=($1,$2) AND e.occurred_at >= $3 AND e.occurred_at < $4
              AND NOT EXISTS(SELECT FROM watch_tower.ingest_event_key k
                  WHERE (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key,k.occurred_at,k.schema_version)=
                        (e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key,e.occurred_at,e.schema_version))
        ), stale_rules AS (
            SELECT created_at,id::text,'rule_evaluation',NULL::text,NULL::text,
                   CASE status WHEN 'claimed' THEN 'lease_expired' ELSE 'pending_overdue' END
            FROM watch_tower.rule_evaluation_queue
            WHERE (subject_id,domain_id)=($1,$2) AND created_at >= $3 AND created_at < $4
              AND ((status='claimed' AND lease_until<=now())
                 OR (status='pending' AND created_at<now()-interval '5 minutes'))
            UNION ALL
            SELECT enqueued_at,jsonb_build_array(record_id,revision)::text,'state_application',
                   NULL,NULL,'pending_overdue'
            FROM watch_tower.record_rule_queue
            WHERE (subject_id,domain_id)=($1,$2) AND enqueued_at >= $3 AND enqueued_at < $4
              AND enqueued_at<now()-interval '5 minutes' AND next_attempt_at<=now()
            UNION ALL
            SELECT d.evaluated_at,jsonb_build_array(d.decision_id,w.consumer_id)::text,
                   'result_delivery',d.rule_id,NULL,'pending_overdue'
            FROM watch_tower.rule_decision_result d JOIN watch_tower.rule_result_delivery w USING(decision_id)
            WHERE (d.subject_id,d.domain_id)=($1,$2) AND d.evaluated_at >= $3 AND d.evaluated_at < $4
              AND d.evaluated_at<now()-interval '5 minutes' AND w.available_at<=now()
              AND w.status IN ('waiting','retry')
        )
        SELECT * FROM (SELECT * FROM receipt_issues UNION ALL SELECT * FROM orphan_rows
                   UNION ALL SELECT * FROM stale_rules) issues
        ORDER BY at,stage,kind,source_id,key LIMIT $5",
        &[&request.subject_id,&request.domain_id,&request.start,&request.end,&(limit+1)],
    ).await?;
    let items: Vec<_> = rows.iter().take(limit as usize).map(|row| json!({
        "at":row.get::<_,DateTime<Utc>>(0),"key":row.get::<_,String>(1),"stage":row.get::<_,String>(2),
        "kind":row.get::<_,Option<String>>(3),"source_id":row.get::<_,Option<String>>(4),
        "status":row.get::<_,String>(5)
    })).collect();
    Ok(
        json!({"subject_id":request.subject_id,"domain_id":request.domain_id,
        "items":items,"truncated":rows.len()>limit as usize}),
    )
}
