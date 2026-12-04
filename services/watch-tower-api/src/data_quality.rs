use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::Transaction;
use watch_tower_core::state_machine::{expression_context, CelValue, Expression};

use crate::jetstream::Event;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    domain_id: String,
    kind: String,
    schema_version: i32,
    version: String,
    expression: String,
    severity: String,
}

pub(crate) async fn register(database: &str, input: &[u8]) -> Result<Value> {
    let p: Policy = serde_json::from_slice(input)?;
    Expression::compile(&p.expression)?;
    ensure!(
        matches!(p.severity.as_str(), "warning" | "hold")
            && !p.version.is_empty()
            && p.version.len() <= 128,
        "invalid quality policy"
    );
    let pool = crate::store::connect(database).await?;
    let db = pool.get().await?;
    let row=db.query_opt("INSERT INTO watch_tower.event_quality_policy AS existing
        (domain_id,kind,schema_version,version,expression,severity) VALUES($1,$2,$3,$4,$5,$6)
        ON CONFLICT(domain_id,kind,schema_version) DO UPDATE SET version=excluded.version
        WHERE (existing.version,existing.expression,existing.severity)=(excluded.version,excluded.expression,excluded.severity)
        RETURNING version",&[&p.domain_id,&p.kind,&p.schema_version,&p.version,&p.expression,&p.severity]).await?;
    ensure!(row.is_some(),"quality policy already registered with a different definition; use a new event schema version");
    Ok(json!({"version":p.version,"status":"active"}))
}

/// Returns true when canonical storage must be deferred. Queue ACK is safe
/// after this separate review state commits, while the event receipt stays pending.
pub(crate) async fn defer(tx: &Transaction<'_>, event: &Event) -> Result<bool> {
    let key: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[
        &event.subject_id,
        &event.domain_id,
        &event.kind,
        &event.source_id,
        &event.event_key,
    ];
    if let Some(row) = tx
        .query_opt(
            "SELECT state,expires_at>now() FROM watch_tower.event_quality_decision
        WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5) FOR UPDATE",
            key,
        )
        .await?
    {
        let state: &str = row.get(0);
        let active: bool = row.get(1);
        if state == "approved" {
            let unavailable:bool=tx.query_one("SELECT EXISTS(SELECT FROM watch_tower.ingest_event_key k
                WHERE (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key)=($1,$2,$3,$4,$5) AND k.authenticated_source)
                AND NOT EXISTS(SELECT FROM watch_tower.ingest_source s
                CROSS JOIN LATERAL watch_tower.lock_ingest_source(s.token_hash) active
                WHERE (s.subject_id,s.domain_id,s.source_id)=($1,$2,$4)
                  AND (active.subject_id,active.domain_id,active.source_id)=($1,$2,$4)
                  AND $3=ANY(active.allowed_kinds))",key).await?.get(0);
            ensure!(!unavailable, "approved event source is unavailable");
        }
        if active {
            return Ok(matches!(state, "held" | "rejected"));
        }
        // A new delivery can evaluate its input again after an earlier review expires.
        tx.execute(
            "DELETE FROM watch_tower.event_quality_decision
             WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)",
            key,
        ).await?;
    }
    let Some(rule)=tx.query_opt("SELECT p.version,p.expression,p.severity,least(clock_timestamp(),$4::timestamptz)+t.retention AS expires_at
        FROM watch_tower.event_quality_policy p JOIN watch_tower.ingest_type t USING(domain_id,kind,schema_version)
        WHERE (p.domain_id,p.kind,p.schema_version)=($1,$2,$3)",&[&event.domain_id,&event.kind,&event.schema_version,&event.occurred_at]).await? else {return Ok(false)};
    let input =
        json!({"occurred_at":event.occurred_at,"source_id":event.source_id,"kind":event.kind});
    let context = expression_context(&event.payload, &Value::Null, &input)
        .context("quality input exceeds CEL limits")?;
    let pass = matches!(
        Expression::compile(rule.get(1))?.evaluate(&context),
        Ok(Some(CelValue::Bool(true)))
    );
    if pass {
        return Ok(false);
    }
    let hold = rule.get::<_, &str>(2) == "hold";
    let state = if hold { "held" } else { "warning" };
    let body = hold.then(|| serde_json::to_value(event)).transpose()?;
    tx.execute("INSERT INTO watch_tower.event_quality_decision(subject_id,domain_id,kind,source_id,event_key,
        policy_version,state,event,occurred_at,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        &[&event.subject_id,&event.domain_id,&event.kind,&event.source_id,&event.event_key,&rule.get::<_,&str>(0),
          &state,&body,&event.occurred_at,&rule.get::<_,chrono::DateTime<chrono::Utc>>(3)]).await?;
    Ok(hold)
}

pub(crate) async fn expire(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "WITH expired AS MATERIALIZED (
            SELECT q.ctid,q.subject_id,q.domain_id,q.kind,q.source_id,q.event_key,q.state,q.expires_at
            FROM watch_tower.event_quality_decision q
            WHERE q.expires_at<=now() ORDER BY q.expires_at
            LIMIT 250 FOR UPDATE SKIP LOCKED
         ), marked AS (
            UPDATE watch_tower.ingest_event_key k SET quality_review_expired_at=q.expires_at
            FROM expired q
            WHERE (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key)=
                  (q.subject_id,q.domain_id,q.kind,q.source_id,q.event_key)
              AND NOT k.persisted AND q.state IN ('held','rejected','approved')
         )
         DELETE FROM watch_tower.event_quality_decision q USING expired
         WHERE q.ctid=expired.ctid",
        &[],
    ).await?;
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Review {
    subject_id: String,
    domain_id: String,
    kind: String,
    source_id: String,
    event_key: String,
    decision: String,
    actor: String,
}

pub(crate) async fn review(database: &str, input: &[u8]) -> Result<Value> {
    let r: Review = serde_json::from_slice(input)?;
    ensure!(
        matches!(r.decision.as_str(), "allow" | "reject" | "status")
            && !r.actor.is_empty()
            && r.actor.len() <= 160,
        "invalid quality review"
    );
    let pool = crate::store::connect(database).await?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(crate::jetstream::lock_event_scope(&tx, &r.subject_id, &r.domain_id).await?,
        "quality decision is unavailable");
    let key: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[
        &r.subject_id,
        &r.domain_id,
        &r.kind,
        &r.source_id,
        &r.event_key,
    ];
    let row=tx.query_opt("SELECT state,event,policy_version FROM watch_tower.event_quality_decision
        WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5) AND expires_at>now() FOR UPDATE",key)
        .await?.context("quality decision is unavailable")?;
    let previous: &str = row.get(0);
    let policy: &str = row.get(2);
    if r.decision == "status" {
        return Ok(json!({"state":previous,"policy_version":policy}));
    }
    let next = if r.decision == "allow" {
        "approved"
    } else {
        "rejected"
    };
    ensure!(
        previous == "held" || previous == next,
        "quality review decision already finalized"
    );
    let event: Option<Value> = row.get(1);
    if previous == "held" {
        tx.execute("UPDATE watch_tower.event_quality_decision SET state=$6,reviewed_by=$7,reviewed_at=clock_timestamp(),
            event=CASE WHEN $6='rejected' THEN NULL ELSE event END
            WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)",
            &[&r.subject_id,&r.domain_id,&r.kind,&r.source_id,&r.event_key,&next,&r.actor]).await?;
    }
    if next == "approved" {
        if let Some(event) = event {
            crate::jetstream::persist_in(&tx, &serde_json::from_value(event)?).await?;
            tx.execute(
                    "UPDATE watch_tower.event_quality_decision SET event=NULL
                WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5) AND state='approved'",
                    key,
                )
                .await?;
        }
    }
    tx.commit().await?;
    Ok(json!({"state":next,"policy_version":policy}))
}
