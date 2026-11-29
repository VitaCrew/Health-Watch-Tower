use std::{sync::Arc, time::Duration};

use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use ring::digest::{digest, SHA256};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::Transaction;
use zen_engine::{model::DecisionContent, Decision, DecisionEngine};

const MAX_RULE_MODEL_BYTES: usize = 1024 * 1024;
const MAX_RULE_RESULT_BYTES: usize = 64 * 1024;
const ENGINE_VERSION: &str = "zen-engine-2.1.8";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishRequest {
    rule_id: String,
    version: String,
    record_types: Vec<String>,
    decision_model: Value,
    actor: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuleRef {
    rule_id: String,
    version: String,
    input: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayRequest {
    subject_id: String,
    record_id: String,
    revision: i64,
    rule_id: String,
    version: String,
}

struct Work {
    id: i64,
    subject_id: String,
    record_id: String,
    revision: i64,
    rule_id: String,
    version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuleFollowup {
    reason_code: String,
    role: String,
    urgency: String,
}

fn hash(bytes: &[u8]) -> String {
    digest(&SHA256, bytes)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn decision_id(
    subject_id: &str,
    record_id: &str,
    revision: i64,
    rule_id: &str,
    version: &str,
) -> String {
    hash(format!("{subject_id}\0{record_id}\0{revision}\0{rule_id}\0{version}").as_bytes())
}

fn compile(model: Value) -> Result<Decision> {
    let content: DecisionContent = serde_json::from_value(model)?;
    let decision = DecisionEngine::default().create_decision(Arc::new(content))?;
    decision.validate().context("invalid ZEN decision model")?;
    Ok(decision)
}

async fn evaluate(model: Value, input: Value) -> Result<Value> {
    tokio::task::spawn_blocking(move || {
        let decision = compile(model)?;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async move {
                let result = decision
                    .evaluate(input.into())
                    .await
                    .map_err(|_| anyhow::anyhow!("rule evaluation failed"))?;
                let value =
                    serde_json::to_value(result.result).context("serializing rule result")?;
                ensure!(
                    serde_json::to_vec(&value)?.len() <= MAX_RULE_RESULT_BYTES,
                    "rule result exceeds the 64 KiB limit"
                );
                Ok(value)
            })
    })
    .await?
}

pub async fn publish(database_url: &str, input: &[u8]) -> Result<Value> {
    ensure!(
        input.len() <= MAX_RULE_MODEL_BYTES,
        "rule publication input exceeds the 1 MiB limit"
    );
    let request: PublishRequest =
        serde_json::from_slice(input).context("rule publication input must be one JSON object")?;
    ensure!(
        valid_key(&request.rule_id) && valid_key(&request.version),
        "invalid rule ID or version"
    );
    ensure!(valid_key(&request.actor), "invalid rule publisher identity");
    ensure!(
        !request.record_types.is_empty() && request.record_types.len() <= 32,
        "rule must name 1 to 32 record types"
    );
    ensure!(
        request.record_types.iter().all(|kind| matches!(
            kind.as_str(),
            "exercise" | "meal" | "medication" | "sleep" | "water" | "strength"
        )),
        "unsupported health record type"
    );
    compile(request.decision_model.clone())?;
    let _hsm = avatar_hsm::store::connect(database_url).await?;
    let pool = crate::store::connect(database_url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let model_hash = hash(&serde_json::to_vec(&request.decision_model)?);
    let existing = tx.query_opt(
        "SELECT decision_model,record_types,status,model_sha256 FROM watch_tower.rule_release WHERE rule_id=$1 AND version=$2 FOR UPDATE",
        &[&request.rule_id,&request.version],
    ).await?;
    if let Some(row) = existing {
        ensure!(
            row.get::<_, Value>(0) == request.decision_model
                && row.get::<_, Vec<String>>(1) == request.record_types,
            "published rule versions are immutable"
        );
        ensure!(
            row.get::<_, String>(3) == model_hash,
            "stored model hash does not match rule content"
        );
        match row.get::<_, String>(2).as_str() {
            "active" => {
                tx.commit().await?;
                return Ok(
                    json!({"rule_id":request.rule_id,"version":request.version,"status":"active","model_sha256":model_hash,"replayed":true}),
                );
            }
            "draft" => {}
            _ => anyhow::bail!("retired rule versions are immutable; publish a new version"),
        }
    }
    tx.execute(
        "UPDATE watch_tower.rule_release SET status='retired' WHERE rule_id=$1 AND status='active'",
        &[&request.rule_id],
    )
    .await?;
    tx.execute(
        "UPDATE watch_tower.rule_evaluation_queue SET status='superseded',lease_until=NULL,completed_at=now() WHERE rule_id=$1 AND status IN ('pending','claimed') AND rule_version<>$2",
        &[&request.rule_id,&request.version],
    ).await?;
    tx.execute(
        "INSERT INTO watch_tower.rule_release(rule_id,version,record_types,decision_model,model_sha256,status,created_by,activated_at) VALUES($1,$2,$3,$4,$5,'active',$6,now()) ON CONFLICT(rule_id,version) DO UPDATE SET status='active',activated_at=now() WHERE watch_tower.rule_release.status='draft'",
        &[&request.rule_id,&request.version,&request.record_types,&request.decision_model,&model_hash,&request.actor],
    ).await?;
    tx.execute(
        "INSERT INTO watch_tower.rule_release_audit(rule_id,version,action,actor,model_sha256) VALUES($1,$2,'activated',$3,$4)",
        &[&request.rule_id,&request.version,&request.actor,&model_hash],
    ).await?;
    // Enqueue the latest immutable record revision for this newly active release.
    tx.execute(
        "INSERT INTO watch_tower.rule_evaluation_queue(subject_id,record_id,record_revision,rule_id,rule_version)
         SELECT DISTINCT ON(r.subject_id,r.record_id) r.subject_id,r.record_id,r.revision,$1,$2
           FROM watch_tower.personal_health_record_revision r
           JOIN watch_tower.personal_health_record p ON p.subject_id=r.subject_id AND p.id=r.record_id
          WHERE p.record_type=ANY($3) AND p.deleted_at IS NULL AND p.erasure_requested_at IS NULL
          ORDER BY r.subject_id,r.record_id,r.revision DESC
         ON CONFLICT(subject_id,record_id,record_revision,rule_id,rule_version) DO NOTHING",
        &[&request.rule_id,&request.version,&request.record_types],
    ).await?;
    tx.commit().await?;
    Ok(
        json!({"rule_id":request.rule_id,"version":request.version,"status":"active","model_sha256":model_hash,"replayed":false}),
    )
}

pub async fn stage(database_url: &str, input: &[u8]) -> Result<Value> {
    ensure!(
        input.len() <= MAX_RULE_MODEL_BYTES,
        "rule staging input exceeds the 1 MiB limit"
    );
    let request: PublishRequest =
        serde_json::from_slice(input).context("rule staging input must be one JSON object")?;
    ensure!(
        valid_key(&request.rule_id) && valid_key(&request.version) && valid_key(&request.actor),
        "invalid rule ID, version, or publisher"
    );
    ensure!(
        !request.record_types.is_empty() && request.record_types.len() <= 32,
        "rule must name 1 to 32 record types"
    );
    ensure!(
        request.record_types.iter().all(|kind| matches!(
            kind.as_str(),
            "exercise" | "meal" | "medication" | "sleep" | "water" | "strength"
        )),
        "unsupported health record type"
    );
    compile(request.decision_model.clone())?;
    let _hsm = avatar_hsm::store::connect(database_url).await?;
    let pool = crate::store::connect(database_url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let model_sha256 = hash(&serde_json::to_vec(&request.decision_model)?);
    let row=tx.query_opt("INSERT INTO watch_tower.rule_release(rule_id,version,record_types,decision_model,model_sha256,status,created_by) VALUES($1,$2,$3,$4,$5,'draft',$6) ON CONFLICT(rule_id,version) DO UPDATE SET rule_id=EXCLUDED.rule_id WHERE watch_tower.rule_release.decision_model=EXCLUDED.decision_model AND watch_tower.rule_release.record_types=EXCLUDED.record_types AND watch_tower.rule_release.model_sha256=EXCLUDED.model_sha256 AND watch_tower.rule_release.status='draft' RETURNING status",&[&request.rule_id,&request.version,&request.record_types,&request.decision_model,&model_sha256,&request.actor]).await?;
    ensure!(
        row.is_some(),
        "rule version already exists with different content or has been published"
    );
    tx.execute("INSERT INTO watch_tower.rule_release_audit(rule_id,version,action,actor,model_sha256) VALUES($1,$2,'staged',$3,$4)",&[&request.rule_id,&request.version,&request.actor,&model_sha256]).await?;
    tx.commit().await?;
    Ok(
        json!({"rule_id":request.rule_id,"version":request.version,"status":"draft","model_sha256":model_sha256,"side_effects":false}),
    )
}

fn valid_key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

async fn load_rule(pool: &Pool, rule_id: &str, version: &str) -> Result<(Value, String)> {
    let row = pool
        .get()
        .await?
        .query_opt(
            "SELECT decision_model,model_sha256 FROM watch_tower.rule_release WHERE rule_id=$1 AND version=$2",
            &[&rule_id, &version],
        )
        .await?
        .context("rule release does not exist")?;
    Ok((row.get(0), row.get(1)))
}

pub async fn simulate(database_url: &str, input: &[u8]) -> Result<Value> {
    let request: RuleRef =
        serde_json::from_slice(input).context("simulation input must be one JSON object")?;
    ensure!(
        valid_key(&request.rule_id) && valid_key(&request.version),
        "invalid rule ID or version"
    );
    let pool = crate::store::connect(database_url).await?;
    let (model, model_sha256) = load_rule(&pool, &request.rule_id, &request.version).await?;
    let result = evaluate(model.clone(), request.input.clone()).await?;
    Ok(
        json!({"rule_id":request.rule_id,"version":request.version,"model_sha256":model_sha256,"engine_version":ENGINE_VERSION,"input_sha256":hash(&serde_json::to_vec(&request.input)?),"result":result,"side_effects":false}),
    )
}

pub async fn replay(database_url: &str, input: &[u8]) -> Result<Value> {
    let request: ReplayRequest =
        serde_json::from_slice(input).context("rule replay input must be one JSON object")?;
    ensure!(
        request.revision > 0
            && !request.subject_id.trim().is_empty()
            && !request.record_id.trim().is_empty(),
        "invalid record replay reference"
    );
    let _hsm = avatar_hsm::store::connect(database_url).await?;
    let pool = crate::store::connect(database_url).await?;
    let (model, model_sha256) = load_rule(&pool, &request.rule_id, &request.version).await?;
    let client = pool.get().await?;
    let row=client.query_opt("SELECT snapshot FROM watch_tower.personal_health_record_revision WHERE subject_id=$1 AND record_id=$2 AND revision=$3",&[&request.subject_id,&request.record_id,&request.revision]).await?.context("requested immutable record revision does not exist")?;
    let snapshot: Value = row.get(0);
    let input_sha256 = hash(&serde_json::to_vec(&snapshot)?);
    let result = evaluate(model, snapshot).await?;
    let decision_id = decision_id(
        &request.subject_id,
        &request.record_id,
        request.revision,
        &request.rule_id,
        &request.version,
    );
    let recorded=client.query_opt("SELECT model_sha256,engine_version,input_sha256,result,status FROM watch_tower.rule_decision_result WHERE decision_id=$1",&[&decision_id]).await?;
    let reproduction_match = recorded.as_ref().is_some_and(|row| {
        row.get::<_, String>(0) == model_sha256
            && row.get::<_, String>(1) == ENGINE_VERSION
            && row.get::<_, String>(2) == input_sha256
            && row.get::<_, Value>(3) == result
    });
    let recorded_result = recorded.as_ref().map(|row| row.get::<_, Value>(3));
    let recorded_status = recorded.as_ref().map(|row| row.get::<_, String>(4));
    Ok(
        json!({"decision_id":decision_id,"rule_id":request.rule_id,"version":request.version,"model_sha256":model_sha256,"engine_version":ENGINE_VERSION,"subject_id":request.subject_id,"record_id":request.record_id,"revision":request.revision,"input_sha256":input_sha256,"recorded_decision_found":recorded_result.is_some(),"recorded_status":recorded_status,"recorded_result":recorded_result,"replayed_result":result,"reproduction_match":reproduction_match,"side_effects":false,"replay_only":true}),
    )
}

pub fn start_worker(hsm_pool: Pool, policy_pool: Pool) {
    for _ in 0..4 {
        let hsm_pool = hsm_pool.clone();
        let policy_pool = policy_pool.clone();
        tokio::spawn(async move {
            loop {
                match claim(&policy_pool).await {
                    Ok(Some(work)) => {
                        if let Err(error) = process(&hsm_pool, &policy_pool, work).await {
                            eprintln!("rule evaluation worker item failed: {error:#}");
                        }
                    }
                    Ok(None) => tokio::time::sleep(Duration::from_secs(2)).await,
                    Err(error) => {
                        eprintln!("rule evaluation queue unavailable: {error:#}");
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                }
            }
        });
    }
}

async fn claim(pool: &Pool) -> Result<Option<Work>> {
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let row=tx.query_opt(
        "WITH candidate AS (SELECT id FROM watch_tower.rule_evaluation_queue WHERE (status='pending' AND available_at<=now()) OR (status='claimed' AND lease_until<now()) ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1)
         UPDATE watch_tower.rule_evaluation_queue q SET status='claimed',lease_until=now()+interval '1 minute',attempts=attempts+1 FROM candidate c WHERE q.id=c.id RETURNING q.id,q.subject_id,q.record_id,q.record_revision,q.rule_id,q.rule_version",
        &[],
    ).await?;
    tx.commit().await?;
    Ok(row.map(|r| Work {
        id: r.get(0),
        subject_id: r.get(1),
        record_id: r.get(2),
        revision: r.get(3),
        rule_id: r.get(4),
        version: r.get(5),
    }))
}

async fn process(hsm_pool: &Pool, policy_pool: &Pool, work: Work) -> Result<()> {
    let client = policy_pool.get().await?;
    let row=client.query_opt("SELECT q.status,r.decision_model,v.snapshot,r.model_sha256 FROM watch_tower.rule_evaluation_queue q JOIN watch_tower.rule_release r ON r.rule_id=q.rule_id AND r.version=q.rule_version JOIN watch_tower.personal_health_record_revision v ON v.subject_id=q.subject_id AND v.record_id=q.record_id AND v.revision=q.record_revision WHERE q.id=$1",&[&work.id]).await?.context("claimed rule input disappeared")?;
    if row.get::<_, String>(0) != "claimed" {
        return Ok(());
    }
    let model: Value = row.get(1);
    let snapshot: Value = row.get(2);
    let model_sha256: String = row.get(3);
    let input_bytes = serde_json::to_vec(&snapshot)?;
    let input_sha256 = hash(&input_bytes);
    let outcome = evaluate(model, snapshot).await;
    let result = match outcome {
        Ok(value) => value,
        Err(error) => {
            fail_attempt(policy_pool, work.id, &error.to_string()).await?;
            return Ok(());
        }
    };
    let decision_id = decision_id(
        &work.subject_id,
        &work.record_id,
        work.revision,
        &work.rule_id,
        &work.version,
    );
    let followup = match result.get("follow_up") {
        None => None,
        Some(value) => {
            let parsed = serde_json::from_value::<RuleFollowup>(value.clone());
            match parsed {
                Ok(followup) => {
                    let request = watch_tower_core::followups::FollowupRequest {
                        idempotency_key: format!("rule-review:{decision_id}"),
                        subject_id: work.subject_id.clone(),
                        adapter_id: "hsm".into(),
                        record_id: work.record_id.clone(),
                        record_revision: work.revision,
                        reason_code: followup.reason_code,
                        role: followup.role,
                        urgency: followup.urgency,
                    };
                    if request.is_valid() {
                        Some(request)
                    } else {
                        fail_attempt(
                            policy_pool,
                            work.id,
                            "rule emitted an unsupported review request",
                        )
                        .await?;
                        return Ok(());
                    }
                }
                Err(_) => {
                    fail_attempt(
                        policy_pool,
                        work.id,
                        "rule emitted an invalid review request",
                    )
                    .await?;
                    return Ok(());
                }
            }
        }
    };
    let mut db = hsm_pool.get().await?;
    let tx = db.transaction().await?;
    let current = tx.query_opt(
        "SELECT r.status,p.revision,p.deleted_at IS NOT NULL,p.erasure_requested_at IS NOT NULL FROM watch_tower.rule_evaluation_queue q JOIN watch_tower.rule_release r ON r.rule_id=q.rule_id AND r.version=q.rule_version JOIN watch_tower.personal_health_record p ON p.subject_id=q.subject_id AND p.id=q.record_id WHERE q.id=$1 FOR SHARE OF r,p",
        &[&work.id],
    ).await?;
    let queue_status = tx
        .query_opt(
            "SELECT status FROM watch_tower.rule_evaluation_queue WHERE id=$1 FOR UPDATE",
            &[&work.id],
        )
        .await?;
    let Some(queue_status) = queue_status else {
        tx.rollback().await?;
        return Ok(());
    };
    if queue_status.get::<_, String>(0) != "claimed" {
        tx.rollback().await?;
        return Ok(());
    }
    let Some(current) = current else {
        tx.execute("UPDATE watch_tower.rule_evaluation_queue SET status='superseded',lease_until=NULL,completed_at=now() WHERE id=$1",&[&work.id]).await?;
        tx.commit().await?;
        return Ok(());
    };
    if current.get::<_, String>(0) != "active"
        || current.get::<_, i64>(1) != work.revision
        || current.get::<_, bool>(2)
        || current.get::<_, bool>(3)
    {
        tx.execute("UPDATE watch_tower.rule_evaluation_queue SET status='superseded',lease_until=NULL,completed_at=now() WHERE id=$1",&[&work.id]).await?;
        tx.commit().await?;
        return Ok(());
    }
    let hsm_state = tx
        .query_opt(
            "SELECT state FROM avatar_hsm.state_current WHERE subject_id=$1",
            &[&work.subject_id],
        )
        .await?;
    let projected_revision = hsm_state
        .as_ref()
        .and_then(|row| {
            row.get::<_, Value>(0)["personal_health_records"][&work.record_id]["revision"].as_i64()
        })
        .unwrap_or_default();
    if projected_revision < work.revision {
        tx.execute("UPDATE watch_tower.rule_evaluation_queue SET status='pending',lease_until=NULL,available_at=now()+interval '2 seconds' WHERE id=$1",&[&work.id]).await?;
        tx.commit().await?;
        return Ok(());
    }
    if projected_revision > work.revision {
        tx.execute("UPDATE watch_tower.rule_evaluation_queue SET status='superseded',lease_until=NULL,completed_at=now() WHERE id=$1",&[&work.id]).await?;
        tx.commit().await?;
        return Ok(());
    }
    let occurred = chrono::Utc::now();
    let sequence = avatar_hsm::state_machine::append_rule_decision(
        &tx,
        &work.subject_id,
        &decision_id,
        &work.rule_id,
        &work.version,
        &model_sha256,
        ENGINE_VERSION,
        &work.record_id,
        work.revision,
        &input_sha256,
        result.clone(),
        occurred,
    )
    .await?;
    let state: Value = tx
        .query_one(
            "SELECT state FROM avatar_hsm.state_current WHERE subject_id=$1",
            &[&work.subject_id],
        )
        .await?
        .get(0);
    let decision_status = state["rule_decisions"][&decision_id]["status"]
        .as_str()
        .unwrap_or("superseded");
    if decision_status == "active" {
        tx.execute(
            "UPDATE watch_tower.rule_decision_result SET status='superseded' WHERE subject_id=$1 AND record_id=$2 AND rule_id=$3 AND decision_id<>$4 AND status='active'",
            &[&work.subject_id,&work.record_id,&work.rule_id,&decision_id],
        ).await?;
        if let Some(request) = followup {
            let preserved = tx.query_opt(
                "UPDATE watch_tower.followup_request SET rule_decision_id=$1,rule_id=$2,rule_version=$3 WHERE subject_id=$4 AND adapter_id=$5 AND record_id=$6 AND record_revision=$7 AND reason_code=$8 AND role=$9 AND urgency=$10 AND rule_id=$2 AND rule_decision_id IS NOT NULL RETURNING id",
                &[&decision_id,&work.rule_id,&work.version,&request.subject_id,&request.adapter_id,&request.record_id,&request.record_revision,&request.reason_code,&request.role,&request.urgency],
            ).await?;
            supersede_rule_followups(&tx, &work, &decision_id, Some(&request)).await?;
            if preserved.is_none() {
                tx.execute(
                    "INSERT INTO watch_tower.followup_request(idempotency_key,subject_id,adapter_id,record_id,record_revision,reason_code,role,urgency,assignees,rule_decision_id,rule_id,rule_version) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'[]'::jsonb,$9,$10,$11) ON CONFLICT DO NOTHING",
                    &[&request.idempotency_key,&request.subject_id,&request.adapter_id,&request.record_id,&request.record_revision,&request.reason_code,&request.role,&request.urgency,&decision_id,&work.rule_id,&work.version],
                ).await?;
                let routed = tx.query_opt(
                    "SELECT subject_id,adapter_id,record_id,record_revision,reason_code,role,urgency FROM watch_tower.followup_request WHERE idempotency_key=$1 OR (subject_id=$2 AND adapter_id=$3 AND record_id=$4 AND record_revision=$5 AND reason_code=$6 AND role=$7 AND urgency=$8) LIMIT 1",
                    &[&request.idempotency_key,&request.subject_id,&request.adapter_id,&request.record_id,&request.record_revision,&request.reason_code,&request.role,&request.urgency],
                ).await?.context("rule review outbox insert was not durable")?;
                ensure!(
                    routed.get::<_, String>(0) == request.subject_id
                        && routed.get::<_, String>(1) == request.adapter_id
                        && routed.get::<_, String>(2) == request.record_id
                        && routed.get::<_, i64>(3) == request.record_revision
                        && routed.get::<_, String>(4) == request.reason_code
                        && routed.get::<_, String>(5) == request.role
                        && routed.get::<_, String>(6) == request.urgency,
                    "rule review idempotency key conflicts with another request"
                );
                tx.execute("UPDATE watch_tower.followup_request SET rule_decision_id=$1,rule_id=$2,rule_version=$3 WHERE idempotency_key=$4 OR (subject_id=$5 AND adapter_id=$6 AND record_id=$7 AND record_revision=$8 AND reason_code=$9 AND role=$10 AND urgency=$11)",&[&decision_id,&work.rule_id,&work.version,&request.idempotency_key,&request.subject_id,&request.adapter_id,&request.record_id,&request.record_revision,&request.reason_code,&request.role,&request.urgency]).await?;
            }
        } else {
            supersede_rule_followups(&tx, &work, &decision_id, None).await?;
        }
    }
    tx.execute("INSERT INTO watch_tower.rule_decision_result(decision_id,subject_id,record_id,record_revision,rule_id,rule_version,model_sha256,engine_version,input_sha256,result,hsm_sequence,status) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT(decision_id) DO UPDATE SET status=EXCLUDED.status WHERE watch_tower.rule_decision_result.model_sha256=EXCLUDED.model_sha256 AND watch_tower.rule_decision_result.engine_version=EXCLUDED.engine_version AND watch_tower.rule_decision_result.input_sha256=EXCLUDED.input_sha256 AND watch_tower.rule_decision_result.result=EXCLUDED.result",&[&decision_id,&work.subject_id,&work.record_id,&work.revision,&work.rule_id,&work.version,&model_sha256,&ENGINE_VERSION,&input_sha256,&result,&sequence,&decision_status]).await?;
    tx.execute("UPDATE watch_tower.rule_evaluation_queue SET status='completed',lease_until=NULL,completed_at=now(),last_error_code=NULL WHERE id=$1",&[&work.id]).await?;
    tx.commit().await?;
    Ok(())
}

async fn supersede_rule_followups(
    tx: &Transaction<'_>,
    work: &Work,
    decision_id: &str,
    preserve: Option<&watch_tower_core::followups::FollowupRequest>,
) -> Result<()> {
    let (sql, params): (&str, Vec<&(dyn tokio_postgres::types::ToSql + Sync)>) = if let Some(
        request,
    ) = preserve
    {
        (
            "UPDATE watch_tower.followup_request SET superseded_by_revision=NULL,cancellation_reason='rule_version_superseded',cancellation_requested_at=COALESCE(cancellation_requested_at,now()),cancellation_acknowledged_at=CASE WHEN dispatch_state='pending' THEN COALESCE(cancellation_acknowledged_at,now()) ELSE cancellation_acknowledged_at END,cancellation_outcome=CASE WHEN dispatch_state='pending' THEN COALESCE(cancellation_outcome,'cancelled') ELSE cancellation_outcome END,dispatch_state='cancelled',lease_owner=NULL,lease_until=NULL WHERE subject_id=$1 AND record_id=$2 AND record_revision=$3 AND rule_id=$4 AND rule_decision_id IS NOT NULL AND rule_decision_id<>$5 AND dispatch_state IN ('pending','dispatching','dispatched') AND NOT (reason_code=$6 AND role=$7 AND urgency=$8)",
            vec![&work.subject_id,&work.record_id,&work.revision,&work.rule_id,&decision_id,&request.reason_code,&request.role,&request.urgency],
        )
    } else {
        (
            "UPDATE watch_tower.followup_request SET cancellation_reason='rule_version_superseded',cancellation_requested_at=COALESCE(cancellation_requested_at,now()),cancellation_acknowledged_at=CASE WHEN dispatch_state='pending' THEN COALESCE(cancellation_acknowledged_at,now()) ELSE cancellation_acknowledged_at END,cancellation_outcome=CASE WHEN dispatch_state='pending' THEN COALESCE(cancellation_outcome,'cancelled') ELSE cancellation_outcome END,dispatch_state='cancelled',lease_owner=NULL,lease_until=NULL WHERE subject_id=$1 AND record_id=$2 AND record_revision=$3 AND rule_id=$4 AND rule_decision_id IS NOT NULL AND rule_decision_id<>$5 AND dispatch_state IN ('pending','dispatching','dispatched')",
            vec![&work.subject_id,&work.record_id,&work.revision,&work.rule_id,&decision_id],
        )
    };
    tx.execute(sql, &params).await?;
    Ok(())
}

async fn fail_attempt(pool: &Pool, id: i64, error: &str) -> Result<()> {
    let code = if error.contains("ZEN") || error.contains("rule") {
        "evaluation_failed"
    } else {
        "worker_failed"
    };
    let changed=pool.get().await?.execute("UPDATE watch_tower.rule_evaluation_queue SET status=CASE WHEN attempts>=8 THEN 'failed' ELSE 'pending' END,lease_until=NULL,available_at=now()+LEAST(interval '15 minutes',interval '2 seconds'*power(2,LEAST(attempts,9))),last_error_code=$2 WHERE id=$1 AND status='claimed'",&[&id,&code]).await?;
    ensure!(changed == 1, "rule retry lease was lost");
    Ok(())
}
