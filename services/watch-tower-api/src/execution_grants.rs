use crate::auth::Principal;
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use deadpool_postgres::Pool;
use ring::{
    digest,
    rand::{SecureRandom, SystemRandom},
};
use serde_json::{json, Value};

fn field<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args[name]
        .as_str()
        .filter(|v| !v.is_empty() && v.len() <= 512 && !v.chars().any(char::is_control))
        .with_context(|| format!("invalid {name}"))
}

pub(crate) async fn issue(
    pool: &Pool,
    subject: &str,
    principal: &Principal,
    write_grant: &str,
    args: &Value,
) -> Result<Value> {
    let domain = field(args, "domain_id")?;
    let key = field(args, "idempotency_key")?;
    let worker = field(args, "worker_id")?;
    let actor = field(args, "executor_actor")?;
    let client = field(args, "executor_client")?;
    let seconds = args["ttl_seconds"].as_i64().unwrap_or(120);
    ensure!(
        (15..=300).contains(&seconds) && actor.starts_with("oidc:"),
        "invalid executor or delegation TTL"
    );
    let mut buffer = [0; 32];
    SystemRandom::new()
        .fill(&mut buffer)
        .map_err(|_| anyhow::anyhow!("delegation token generation failed"))?;
    let token = URL_SAFE_NO_PAD.encode(buffer);
    let hash = digest::digest(&digest::SHA256, token.as_bytes());
    let db = pool.get().await?;
    let expires= db.query_opt("INSERT INTO watch_tower.followup_execution_grant(token_hash,subject_id,domain_id,request_key,worker_id,
        executor_actor,executor_client,action,requested_by,requested_client,write_grant,expires_at)
        SELECT $1,$2,$3,$4,$5,$6,$7,'execute_followup',$8,$9,$10,least(f.lease_until,now()+$11::bigint*interval '1 second')
        FROM watch_tower.followup_request f
        WHERE (f.subject_id,f.domain_id,f.idempotency_key,f.lease_owner)=($2,$3,$4,$5)
          AND f.dispatch_state='dispatching' AND f.lease_until>now() AND watch_tower.followup_invalid_reason($4) IS NULL
        RETURNING expires_at",
        &[&hash.as_ref(),&subject,&domain,&key,&worker,&actor,&client,&principal.actor_id,&principal.client_id,&write_grant,&seconds])
        .await?.context("active follow-up lease is unavailable")?.get::<_,chrono::DateTime<chrono::Utc>>(0);
    Ok(
        json!({"token":token,"expires_at":expires,"action":"execute_followup","idempotency_key":key}),
    )
}

pub(crate) async fn verify(pool: &Pool, principal: &Principal, args: &Value) -> Result<Value> {
    let token = field(args, "token")?;
    let key = field(args, "idempotency_key")?;
    let domain = field(args, "domain_id")?;
    ensure!(
        token.len() == 43 && args["action"] == "execute_followup",
        "invalid delegation scope"
    );
    let hash = digest::digest(&digest::SHA256, token.as_bytes());
    let db = pool.get().await?;
    let row=db.query_opt("UPDATE watch_tower.followup_execution_grant g SET last_checked_at=clock_timestamp()
        FROM watch_tower.followup_request f
        WHERE f.idempotency_key=g.request_key
          AND (g.token_hash,g.request_key,g.domain_id,g.executor_actor,g.executor_client)=($1,$2,$3,$4,$5)
          AND g.expires_at>now() AND g.worker_id=f.lease_owner AND f.subject_id=g.subject_id AND f.domain_id=g.domain_id
          AND (f.dispatch_state='dispatched' OR (f.dispatch_state='dispatching' AND f.lease_until>now()))
          AND f.cancellation_requested_at IS NULL AND f.workflow_finished_at IS NULL
          AND watch_tower.followup_invalid_reason($2) IS NULL
          AND EXISTS(SELECT FROM watch_tower.domain_grant(g.subject_id,g.requested_client,g.domain_id,'records.write') d
            WHERE d.active AND d.grant_id=g.write_grant)
          AND EXISTS(SELECT FROM watch_tower.domain_grant(g.subject_id,g.requested_client,g.domain_id,'records.read') d WHERE d.active)
        RETURNING g.requested_by,g.executor_actor,g.expires_at",
        &[&hash.as_ref(),&key,&domain,&principal.actor_id,&principal.client_id]).await?
        .context("delegation is unavailable")?;
    Ok(
        json!({"authorized":true,"idempotency_key":key,"domain_id":domain,"action":"execute_followup",
        "requested_by":row.get::<_,&str>(0),"executor":row.get::<_,&str>(1),"expires_at":row.get::<_,chrono::DateTime<chrono::Utc>>(2)}),
    )
}
