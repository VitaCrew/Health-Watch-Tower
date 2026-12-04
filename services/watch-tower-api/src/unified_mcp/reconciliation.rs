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
    crate::workload::bounded_query(|_| inspect_with_budget(pool, args)).await
}

async fn inspect_with_budget(pool: &Pool, args: &Value) -> Result<Value> {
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
    tx.batch_execute(crate::workload::QUERY_STATEMENT_TIMEOUT).await?;
    let rows = tx.query(
        "WITH receipt_issues AS (
            SELECT k.occurred_at AS at, k.event_key AS key, 'event_receipt'::text AS stage,
                   k.kind,k.source_id,k.status
            FROM watch_tower.retained_event_receipt_status k
            WHERE (k.subject_id,k.domain_id)=($1,$2) AND k.occurred_at >= $3 AND k.occurred_at < $4
              AND (k.status IN ('quality_held','quality_rejected','quality_expired','storage_failed',
                                'confirmed_row_missing','durable_row_unconfirmed')
                   OR (k.contract_enabled AND k.overdue
                       AND k.status IN ('awaiting_storage','publication_unconfirmed')))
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
    tx.commit().await?;
    Ok(
        json!({"subject_id":request.subject_id,"domain_id":request.domain_id,
        "items":items,"truncated":rows.len()>limit as usize}),
    )
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn traces_and_reconciliation_agree_on_event_receipt_states() -> Result<()> {
    use std::collections::BTreeMap;

    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    db.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES('receipt-subject','UTC');
         INSERT INTO watch_tower.ingest_type(domain_id,kind,schema_version,schema,unit,retention)
           VALUES('receipt-domain','reading',1,'{}','count','1 day');
         INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds)
           VALUES(decode('01','hex'),'receipt-subject','receipt-domain','collector',ARRAY['reading']);
         INSERT INTO watch_tower.ingest_event_key(subject_id,domain_id,kind,source_id,
           event_key,schema_version,occurred_at,payload_hash,persisted,reserved_at,queued_at,storage_failed_at)
         SELECT 'receipt-subject','receipt-domain','reading','collector',key,1,
           now()-CASE WHEN key='expired' THEN interval '2 days' ELSE interval '10 minutes' END,
           decode('00','hex'),false,now()-interval '10 minutes',
           CASE WHEN key<>'publication' THEN now()-interval '9 minutes' END,
           CASE WHEN key='failed' THEN now()-interval '8 minutes' END
         FROM unnest(ARRAY['held','pending','publication','failed','expired','durable']) AS keys(key);
         INSERT INTO watch_tower.event_quality_decision(subject_id,domain_id,kind,source_id,event_key,
           policy_version,state,occurred_at,expires_at)
           SELECT subject_id,domain_id,kind,source_id,event_key,'fixture','held',occurred_at,now()+interval '1 hour'
           FROM watch_tower.ingest_event_key WHERE event_key='held';
         INSERT INTO watch_tower.ingest_event(subject_id,domain_id,kind,source_id,
           event_key,schema_version,occurred_at,payload)
           SELECT subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,'{}'
           FROM watch_tower.ingest_event_key WHERE event_key='durable';",
    ).await?;
    let trace_ids: BTreeMap<String, String> = db.query(
        "SELECT event_key,trace_id::text FROM watch_tower.ingest_event_key",
        &[],
    ).await?.iter().map(|row| (row.get(0),row.get(1))).collect();
    let pending_count: i64 = db.query_one(
        "SELECT count(*) FROM watch_tower.pending_ingest_event_storage", &[],
    ).await?.get(0);
    assert_eq!(pending_count, 1);

    let trace = |filter: Value| {
        let mut args = filter;
        args["domain_id"] = json!("receipt-domain");
        args["subject_id"] = json!("receipt-subject");
        let pool = &pool;
        async move {
            crate::data_flow::execute(pool, "", "operator", "operator", &Default::default(),
                "get_processing_trace", &args)
                .await?
                .ok_or_else(|| anyhow::anyhow!("processing trace module unavailable"))
        }
    };
    let slow = trace(json!({"state":"slow"})).await?;
    let mut ids: Vec<_> = slow["items"].as_array().unwrap().iter()
        .map(|item| item["trace_id"].as_str().unwrap()).collect();
    ids.sort_unstable();
    let mut expected = [trace_ids["pending"].as_str(),trace_ids["publication"].as_str()];
    expected.sort_unstable();
    assert_eq!(ids, expected);
    let errors = trace(json!({"state":"error"})).await?;
    assert_eq!(errors["items"].as_array().unwrap().len(), 1);
    assert_eq!(errors["items"][0]["trace_id"], trace_ids["failed"]);
    assert_eq!(trace(json!({"trace_id":trace_ids["held"]})).await?["quality_state"], "held");
    assert!(trace(json!({"trace_id":trace_ids["expired"]})).await.is_err());

    let now = Utc::now();
    let scan = inspect(&pool, &json!({"subject_id":"receipt-subject","domain_id":"receipt-domain",
        "start":now-chrono::Duration::days(3),"end":now})).await?;
    let statuses: BTreeMap<_, _> = scan["items"].as_array().unwrap().iter().map(|item| {
        (item["key"].as_str().unwrap(),item["status"].as_str().unwrap())
    }).collect();
    assert_eq!(statuses, BTreeMap::from([
        ("durable", "durable_row_unconfirmed"),
        ("failed", "storage_failed"),
        ("held", "quality_held"),
        ("pending", "awaiting_storage"),
        ("publication", "publication_unconfirmed"),
    ]));

    let overview_args = json!({"domain_id":"receipt-domain"});
    let overview = || super::data_management::source_overview(&pool, "receipt-subject", &overview_args);
    let before = overview().await?;
    let source = &before["items"][0]["types"][0];
    assert_eq!(source["awaiting_event_storage"], true);
    assert_eq!(source["event_quality_held_count"], 1);
    assert!(source["last_event_storage_failure_at"].is_string());
    db.execute("UPDATE watch_tower.ingest_type SET retention=interval '5 minutes'
                WHERE domain_id='receipt-domain'", &[]).await?;
    let after = overview().await?;
    let source = &after["items"][0]["types"][0];
    assert_eq!(source["awaiting_event_storage"], false);
    assert_eq!(source["event_quality_held_count"], 0);
    assert!(source["last_event_storage_failure_at"].is_null());
    Ok(())
}
