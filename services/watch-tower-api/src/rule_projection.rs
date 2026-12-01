use anyhow::Result;
use deadpool_postgres::Pool;
use serde_json::Value;
use tokio_postgres::Transaction;

use crate::storage_failure::{postgres_error, retryable, rule_failure_reason};

/// Deliver committed decisions after their registered consumer becomes ready.
pub async fn project_pending(pool: &Pool) -> Result<()> {
    let mut visited = Vec::<String>::new();
    for _ in 0..32 {
        let mut db = pool.get().await?;
        let mut tx = db.transaction().await?;
        if !tx
            .query_one("SELECT pg_try_advisory_xact_lock(17842,7)", &[])
            .await?
            .get::<_, bool>(0)
        {
            return Ok(());
        }
        let Some(candidate) = tx.query_opt(
            "SELECT d.decision_id,d.subject_id,d.domain_id,d.record_id,c.id,coalesce(work.attempts,0)
             FROM watch_tower.rule_decision_result d
             JOIN watch_tower.rule_release r ON (r.domain_id,r.rule_id,r.version)=
                    (d.domain_id,d.rule_id,d.rule_version)
             JOIN watch_tower.record input ON (input.subject_id,input.domain_id,input.id)=
                    (d.subject_id,d.domain_id,d.record_id)
             JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(input.domain_id,input.record_type)
             JOIN watch_tower.rule_result_consumer c ON c.id=r.result_consumer
             JOIN watch_tower.subject subject ON subject.id=d.subject_id AND subject.lifecycle_state='active'
             LEFT JOIN watch_tower.rule_result_delivery work
               ON (work.decision_id,work.consumer_id)=(d.decision_id,c.id)
             WHERE d.status<>'redacted' AND input.deleted_at IS NULL AND input.erasure_requested_at IS NULL
               AND watch_tower.retention_allows(input.occurred_at,t.retention)
               AND NOT (d.decision_id=ANY($1))
               AND (work.decision_id IS NULL OR work.status='waiting'
                    OR (work.status='retry' AND work.available_at<=now()))
             ORDER BY coalesce(work.available_at,d.evaluated_at),d.decision_id LIMIT 1",
            &[&visited],
        ).await? else { return Ok(()) };
        let id: &str = candidate.get(0);
        let consumer: &str = candidate.get(4);
        visited.push(id.to_owned());

        // The readiness check and handler may throw. Roll back only this
        // delivery, leaving the outer transaction able to record its outcome.
        let savepoint = tx.transaction().await?;
        match deliver(
            &savepoint,
            id,
            consumer,
            candidate.get(1),
            candidate.get(2),
            candidate.get(3),
        )
        .await
        {
            Ok(Some(reference)) => {
                savepoint.commit().await?;
                tx.execute(
                    "INSERT INTO watch_tower.rule_result_delivery AS work
                       (decision_id,consumer_id,consumer_reference)
                     VALUES ($1,$2,$3) ON CONFLICT(decision_id,consumer_id) DO UPDATE
                       SET status='delivered',consumer_reference=excluded.consumer_reference,
                           attempts=work.attempts+1,last_error_code=NULL,failure_reason=NULL,failed_at=NULL",
                    &[&id, &consumer, &reference],
                )
                .await?;
            }
            Ok(None) => {
                savepoint.commit().await?;
                tx.execute(
                    "INSERT INTO watch_tower.rule_result_delivery AS work
                       (decision_id,consumer_id,status,attempts)
                     SELECT decision_id,$2,'waiting',0 FROM watch_tower.rule_decision_result
                     WHERE decision_id=$1 AND status<>'redacted'
                     ON CONFLICT(decision_id,consumer_id) DO UPDATE SET
                       status='waiting',available_at=now(),last_error_code=NULL,failure_reason=NULL,failed_at=NULL",
                    &[&id, &consumer],
                )
                .await?;
            }
            Err(error) => {
                savepoint.rollback().await?;
                let retry = retryable(&error);
                let attempts = candidate.get::<_, i32>(5) + 1;
                let reason = rule_failure_reason(attempts, retry, "delivery_failed");
                let code = postgres_error(&error)
                    .and_then(|error| error.code())
                    .map(|state| state.code())
                    .unwrap_or(if retry {
                        "storage_unavailable"
                    } else {
                        "delivery_failed"
                    });
                tx.execute(
                    "INSERT INTO watch_tower.rule_result_delivery AS work
                       (decision_id,consumer_id,status,attempts,available_at,last_error_code,failure_reason,failed_at)
                     SELECT decision_id,$2,CASE WHEN $4::text IS NULL THEN 'retry' ELSE 'failed' END,
                       $5,now()+interval '2 seconds'*power(2,$5::integer),$3,$4,
                       CASE WHEN $4 IS NOT NULL THEN clock_timestamp() END FROM watch_tower.rule_decision_result
                     WHERE decision_id=$1 AND status<>'redacted'
                     ON CONFLICT(decision_id,consumer_id) DO UPDATE SET
                       status=excluded.status,attempts=excluded.attempts,available_at=excluded.available_at,
                       last_error_code=excluded.last_error_code,failure_reason=excluded.failure_reason,
                       failed_at=excluded.failed_at",
                    &[&id, &consumer, &code, &reason, &attempts],
                )
                .await?;
            }
        }
        tx.commit().await?;
    }
    Ok(())
}

async fn deliver(
    tx: &Transaction<'_>,
    id: &str,
    consumer: &str,
    subject: &str,
    domain: &str,
    record: &str,
) -> Result<Option<i64>> {
    if !crate::store::lock_active_subject(tx, subject).await?
        || !crate::store::lock_record_source_access(tx, subject, domain, record).await?
    {
        return Ok(None);
    }
    if tx
        .query_opt(
            "SELECT 1 FROM watch_tower.record locked
             WHERE (subject_id,domain_id,id)=($1,$2,$3)
               AND EXISTS (SELECT FROM watch_tower.retained_record eligible
                   WHERE (eligible.subject_id,eligible.domain_id,eligible.id)=
                       (locked.subject_id,locked.domain_id,locked.id))
             FOR SHARE OF locked",
            &[&subject, &domain, &record],
        )
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let Some(decision) = tx.query_opt(
        "SELECT to_jsonb(d),c.handler::oid,d.record_revision FROM watch_tower.rule_decision_result d
         JOIN watch_tower.rule_result_consumer c ON c.id=$2
         WHERE d.decision_id=$1 AND d.status<>'redacted'
         FOR UPDATE OF d",
        &[&id,&consumer],
    ).await? else { return Ok(None) };
    let payload: Value = decision.get(0);
    if !tx
        .query_one(
            "SELECT watch_tower.rule_result_ready(ready_check,$2,$3,$4,$5)
           FROM watch_tower.rule_result_consumer WHERE id=$1 FOR SHARE",
            &[
                &consumer,
                &subject,
                &domain,
                &record,
                &decision.get::<_, i64>(2),
            ],
        )
        .await?
        .get::<_, bool>(0)
    {
        return Ok(None);
    }
    let handler: u32 = decision.get(1);
    let reference = tx
        .query_one(
            "SELECT watch_tower.invoke_rule_result_consumer($1::oid::regprocedure,$2)",
            &[&handler, &payload],
        )
        .await?
        .try_get(0)?;
    Ok(Some(reference))
}
