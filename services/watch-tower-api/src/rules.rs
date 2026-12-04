use std::time::Duration;

use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use ring::digest::{digest, SHA256};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::Transaction;
use watch_tower_core::state_machine::{expression_context, state_json, Expression};

use crate::storage_failure::{rule_failure_reason, MAX_RULE_ATTEMPTS, RULE_RETRY_EXHAUSTED};

const MAX_RULE_REQUEST_BYTES: usize = 1024 * 1024;
const MAX_RULE_RESULT_BYTES: usize = 64 * 1024;
const ENGINE_VERSION: &str = "cel-0.16.1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PublishRequest {
    domain_id: String,
    result_consumer: Option<String>,
    rule_id: String,
    version: String,
    record_types: Vec<String>,
    result_cel: String,
    actor: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuleRef {
    domain_id: String,
    rule_id: String,
    version: String,
    input: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayRequest {
    domain_id: String,
    subject_id: String,
    record_id: String,
    revision: i64,
    rule_id: String,
    version: String,
}

struct Work {
    id: i64,
    attempt: i32,
    subject_id: String,
    domain_id: String,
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
    domain_id: &str,
    subject_id: &str,
    record_id: &str,
    revision: i64,
    rule_id: &str,
    version: &str,
) -> String {
    hash(format!("watch-tower-rule\0{domain_id}\0{subject_id}\0{record_id}\0{revision}\0{rule_id}\0{version}").as_bytes())
}

async fn evaluate(expression: String, input: Value) -> Result<Value> {
    tokio::task::spawn_blocking(move || {
        let expression = Expression::compile(&expression)?;
        let context = expression_context(&input["payload"], &Value::Null, &input)
            .context("rule input cannot be converted to CEL")?;
        let value = expression.evaluate(&context)?.context("rule CEL evaluation failed")?;
        let mut result_budget = MAX_RULE_RESULT_BYTES;
        let result = state_json(&value, 0, &mut result_budget)
            .context("rule CEL result exceeds its limits or is not JSON")?;
        ensure!(result.is_object(), "rule CEL expression must return a JSON object");
        ensure!(
            serde_json::to_vec(&result)?.len() <= MAX_RULE_RESULT_BYTES,
            "rule result exceeds the 64 KiB limit"
        );
        Ok(result)
    })
    .await?
}

impl PublishRequest {
    fn validate_scope(&self) -> Result<()> {
        ensure!(valid_domain(&self.domain_id), "invalid rule domain");
        if let Some(consumer) = self.result_consumer.as_deref() {
            ensure!(valid_key(consumer), "invalid rule result consumer");
        }
        Ok(())
    }

    async fn lock_and_validate(&self, tx: &Transaction<'_>, domain: &str) -> Result<()> {
        // Serialize concurrent stage/publish for one scoped rule, including its first version.
        tx.query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended(
                jsonb_build_array('rule-release',$1::text,$2::text)::text,0))",
            &[&domain,&self.rule_id],
        ).await?;
        let supported: bool = tx.query_one(
            "SELECT NOT EXISTS (
                SELECT FROM unnest($1::text[]) AS requested(kind)
                WHERE NOT EXISTS (
                    SELECT FROM watch_tower.timetable_record_type registered
                    WHERE (registered.domain_id,registered.id)=($2,requested.kind)
                )
            )",
            &[&self.record_types, &domain],
        ).await?.get(0);
        ensure!(supported, "unsupported record type for this rule release");
        Ok(())
    }
}

pub async fn publish(database_url: &str, input: &[u8]) -> Result<Value> {
    ensure!(
        input.len() <= MAX_RULE_REQUEST_BYTES,
        "rule publication input exceeds the 1 MiB limit"
    );
    let request: PublishRequest =
        serde_json::from_slice(input).context("rule publication input must be one JSON object")?;
    let pool = crate::store::connect(database_url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let output = publish_in(&tx, request).await?;
    tx.commit().await?;
    Ok(output)
}

pub(crate) async fn publish_in(tx: &Transaction<'_>, request: PublishRequest) -> Result<Value> {
    ensure!(
        valid_key(&request.rule_id) && valid_key(&request.version),
        "invalid rule ID or version"
    );
    ensure!(valid_key(&request.actor), "invalid rule publisher identity");
    ensure!(
        !request.record_types.is_empty() && request.record_types.len() <= 32,
        "rule must name 1 to 32 record types"
    );
    request.validate_scope()?;
    let domain = request.domain_id.as_str();
    let result_consumer = request.result_consumer.as_deref();
    Expression::compile(&request.result_cel)?;
    request.lock_and_validate(tx, domain).await?;
    // A revision either reaches the old release before backfill, or the new
    // release through its insert trigger. Neither side can miss the other.
    tx.query_one(
        "SELECT pg_advisory_xact_lock(watch_tower.rule_publication_lock($1))",
        &[&domain],
    ).await?;
    let model_hash = hash(request.result_cel.as_bytes());
    let existing = tx.query_opt(
        "SELECT result_cel,record_types,status,model_sha256,result_consumer FROM watch_tower.rule_release WHERE (rule_id,version,domain_id)=($1,$2,$3) FOR UPDATE",
        &[&request.rule_id,&request.version,&domain],
    ).await?;
    if let Some(row) = existing {
        ensure!(
            row.get::<_, &str>(0) == request.result_cel
                && row.get::<_, Vec<String>>(1) == request.record_types,
            "published rule versions are immutable"
        );
        ensure!(
            row.get::<_, String>(3) == model_hash,
            "stored model hash does not match rule content"
        );
        ensure!(
            row.get::<_, Option<&str>>(4) == result_consumer,
            "rule result consumer is immutable"
        );
        match row.get::<_, String>(2).as_str() {
            "active" => {

                return Ok(
                    json!({"domain_id":request.domain_id,"rule_id":request.rule_id,"version":request.version,"status":"active","model_sha256":model_hash,"replayed":true}),
                );
            }
            "draft" => {}
            _ => anyhow::bail!("retired rule versions are immutable; publish a new version"),
        }
    }
    tx.execute(
        "UPDATE watch_tower.rule_release SET status='retired' WHERE rule_id=$1 AND status='active' AND domain_id=$2",
        &[&request.rule_id,&domain],
    )
    .await?;
    tx.execute(
        "UPDATE watch_tower.rule_evaluation_queue SET status='superseded',lease_until=NULL,completed_at=now() WHERE rule_id=$1 AND status IN ('pending','claimed') AND rule_version<>$2 AND domain_id=$3",
        &[&request.rule_id,&request.version,&domain],
    ).await?;
    tx.execute(
        "INSERT INTO watch_tower.rule_release(rule_id,version,record_types,result_cel,model_sha256,status,created_by,activated_at,domain_id,result_consumer) VALUES($1,$2,$3,$4,$5,'active',$6,now(),$7,$8) ON CONFLICT(domain_id,rule_id,version) DO UPDATE SET status='active',activated_at=now() WHERE watch_tower.rule_release.status='draft'",
        &[&request.rule_id,&request.version,&request.record_types,&request.result_cel,&model_hash,&request.actor,&domain,&result_consumer],
    ).await?;
    tx.execute(
        "INSERT INTO watch_tower.rule_release_audit(rule_id,version,action,actor,model_sha256,domain_id) VALUES($1,$2,'activated',$3,$4,$5)",
        &[&request.rule_id,&request.version,&request.actor,&model_hash,&domain],
    ).await?;
    // Enqueue the latest immutable record revision for this newly active release.
    tx.execute(
        "INSERT INTO watch_tower.rule_evaluation_queue(subject_id,domain_id,record_id,record_revision,rule_id,rule_version)
         SELECT DISTINCT ON(r.subject_id,r.record_id) r.subject_id,r.domain_id,r.record_id,r.revision,$1,$2
           FROM watch_tower.record_revision r
           JOIN watch_tower.retained_record p ON (p.subject_id,p.domain_id,p.id)=(r.subject_id,r.domain_id,r.record_id)
          WHERE r.domain_id=$4 AND p.record_type=ANY($3)
            AND p.deleted_at IS NULL AND p.erasure_requested_at IS NULL
          ORDER BY r.subject_id,r.record_id,r.revision DESC
         ON CONFLICT ON CONSTRAINT rule_evaluation_input_key DO NOTHING",
        &[&request.rule_id,&request.version,&request.record_types,&domain],
    ).await?;

    Ok(
        json!({"domain_id":request.domain_id,"rule_id":request.rule_id,"version":request.version,"status":"active","model_sha256":model_hash,"replayed":false}),
    )
}

pub async fn stage(database_url: &str, input: &[u8]) -> Result<Value> {
    ensure!(
        input.len() <= MAX_RULE_REQUEST_BYTES,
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
    request.validate_scope()?;
    let domain = request.domain_id.as_str();
    let result_consumer = request.result_consumer.as_deref();
    Expression::compile(&request.result_cel)?;
    let pool = crate::store::connect(database_url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    request.lock_and_validate(&tx, domain).await?;
    let model_sha256 = hash(request.result_cel.as_bytes());
    let row=tx.query_opt(
        "INSERT INTO watch_tower.rule_release AS r
            (rule_id,version,record_types,result_cel,model_sha256,status,created_by,domain_id,result_consumer)
         VALUES($1,$2,$3,$4,$5,'draft',$6,$7,$8)
         ON CONFLICT(domain_id,rule_id,version) DO UPDATE SET rule_id=EXCLUDED.rule_id
         WHERE r.result_cel=EXCLUDED.result_cel AND r.record_types=EXCLUDED.record_types
           AND r.model_sha256=EXCLUDED.model_sha256 AND r.status='draft'
           AND r.result_consumer IS NOT DISTINCT FROM EXCLUDED.result_consumer
         RETURNING status",
        &[&request.rule_id,&request.version,&request.record_types,&request.result_cel,&model_sha256,
          &request.actor,&domain,&result_consumer],
    ).await?;
    ensure!(
        row.is_some(),
        "rule version already exists with different content or has been published"
    );
    tx.execute("INSERT INTO watch_tower.rule_release_audit(rule_id,version,action,actor,model_sha256,domain_id) VALUES($1,$2,'staged',$3,$4,$5)",&[&request.rule_id,&request.version,&request.actor,&model_sha256,&domain]).await?;
    tx.commit().await?;
    Ok(
        json!({"domain_id":request.domain_id,"rule_id":request.rule_id,"version":request.version,"status":"draft","model_sha256":model_sha256,"side_effects":false}),
    )
}

fn valid_key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

fn valid_domain(domain: &str) -> bool {
    crate::ingest::ensure_identifier(domain,"domain_id").is_ok()
}

async fn load_rule(
    pool: &Pool,
    domain: &str,
    rule_id: &str,
    version: &str,
) -> Result<(String, String, Vec<String>)> {
    let row = pool.get().await?.query_opt(
        "SELECT result_cel,model_sha256,record_types FROM watch_tower.rule_release
         WHERE (domain_id,rule_id,version)=($1,$2,$3)",
        &[&domain,&rule_id,&version],
    ).await?.context("rule release does not exist in this domain")?;
    Ok((row.get(0),row.get(1),row.get(2)))
}

pub(crate) async fn from_registered(tx:&Transaction<'_>,domain:&str,rule:&str,version:&str,actor:&str)->Result<PublishRequest> {
    tx.query_one("SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array('rule-release',$1::text,$2::text)::text,0))",&[&domain,&rule]).await?;
    let row=tx.query_opt("SELECT record_types,result_cel,result_consumer FROM watch_tower.rule_release
                         WHERE (domain_id,rule_id,version)=($1,$2,$3) AND status IN ('active','draft') FOR SHARE",
        &[&domain,&rule,&version]).await?.context("rule release dependency is unavailable")?;
    Ok(PublishRequest{domain_id:domain.into(),rule_id:rule.into(),version:version.into(),
        record_types:row.get(0),result_cel:row.get(1),result_consumer:row.get(2),actor:actor.into()})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompareRelease {
    domain_id:String,
    subject_id:String,
    rule_id:String,
    version:String,
    start:chrono::DateTime<chrono::Utc>,
    end:chrono::DateTime<chrono::Utc>,
}

pub(crate) async fn compare_release(database_url:&str,input:&[u8])->Result<Value> {
    let request:CompareRelease=serde_json::from_slice(input)?;
    ensure!(request.start<request.end && request.end-request.start<=chrono::Duration::days(31),"invalid comparison interval");
    let pool=crate::store::connect(database_url).await?;
    let mut db=pool.get().await?;
    let tx=db.build_transaction().isolation_level(tokio_postgres::IsolationLevel::RepeatableRead).start().await?;
    let row=tx.query_opt(
        "SELECT c.result_cel,c.record_types,a.result_cel,a.record_types,a.version,c.model_sha256
         FROM watch_tower.rule_release c LEFT JOIN watch_tower.rule_release a
           ON (a.domain_id,a.rule_id)=(c.domain_id,c.rule_id) AND a.status='active'
         WHERE (c.domain_id,c.rule_id,c.version)=($1,$2,$3) AND c.status IN ('active','draft')",
        &[&request.domain_id,&request.rule_id,&request.version],
    ).await?.context("candidate rule release is unavailable")?;
    let candidate:String=row.get(0);
    let candidate_kinds:Vec<String>=row.get(1);
    let active:Option<String>=row.get(2);
    let active_kinds:Vec<String>=row.get::<_,Option<Vec<String>>>(3).unwrap_or_default();
    let kinds:Vec<_>=candidate_kinds.iter().chain(&active_kinds).collect();
    let rows=tx.query(
        "SELECT r.record_type,r.occurred_at,v.snapshot,r.id,r.revision
           FROM watch_tower.retained_record r JOIN watch_tower.retained_record_revision v
             ON (v.subject_id,v.domain_id,v.record_id,v.revision)=(r.subject_id,r.domain_id,r.id,r.revision)
          WHERE (r.subject_id,r.domain_id)=($1,$2) AND r.record_type=ANY($3)
            AND r.occurred_at >= $4 AND r.occurred_at < $5 ORDER BY r.occurred_at,r.id LIMIT 501",
        &[&request.subject_id,&request.domain_id,&kinds,&request.start,&request.end],
    ).await?;
    ensure!(rows.len()<=500,"too many inputs; shorten the comparison interval");
    let active_version:Option<String>=row.get(4);
    let model_sha256:String=row.get(5);
    let scope=hash(&serde_json::to_vec(&(&request.domain_id,&request.rule_id,&request.version,&active_version,
        &model_sha256,&active,&active_kinds,&candidate_kinds,request.start,request.end))?);
    let mut by_day=std::collections::BTreeMap::new();
    for input in rows {
        let occurred:chrono::DateTime<chrono::Utc>=input.get(1);
        by_day.entry(occurred.date_naive()).or_insert_with(Vec::new).push(input);
    }
    let mut partitions=Vec::with_capacity(by_day.len());
    let mut evaluated=0;
    for (day,inputs) in by_day {
        let revisions=inputs.iter().map(|i|(i.get::<_,&str>(3),i.get::<_,i64>(4))).collect::<Vec<_>>();
        let digest=hash(&serde_json::to_vec(&revisions)?);
        if let Some(saved)=tx.query_opt("SELECT result FROM watch_tower.rule_comparison_partition
            WHERE (subject_id,comparison_scope,day_utc,input_digest)=($1,$2,$3,$4) AND expires_at>now()",
            &[&request.subject_id,&scope,&day,&digest]).await? {
            partitions.push(saved.get::<_,Value>(0));
            continue;
        }
        let mut changed=0;
        let mut active_followups=0;
        let mut candidate_followups=0;
        for input in &inputs {
            let kind:String=input.get(0);
            let snapshot:Value=input.get(2);
            let before=match &active {
                Some(model) if active_kinds.contains(&kind) => Some(evaluate(model.clone(),snapshot.clone()).await?),
                _ => None,
            };
            let after=if candidate_kinds.contains(&kind) {Some(evaluate(candidate.clone(),snapshot).await?)} else {None};
            changed+=usize::from(before!=after);
            active_followups+=usize::from(before.as_ref().is_some_and(|d| d["follow_up"].is_object()));
            candidate_followups+=usize::from(after.as_ref().is_some_and(|d| d["follow_up"].is_object()));
        }
        let result=json!({"day_utc":day,"inputs":inputs.len(),"changed":changed,"active_followups":active_followups,
            "candidate_followups":candidate_followups,"input_revision_digest":digest});
        tx.execute("INSERT INTO watch_tower.rule_comparison_partition(subject_id,comparison_scope,day_utc,input_digest,result,expires_at)
            VALUES($1,$2,$3,$4,$5,now()+interval '1 hour')
            ON CONFLICT(subject_id,comparison_scope,day_utc) DO UPDATE SET input_digest=excluded.input_digest,
                result=excluded.result,expires_at=excluded.expires_at",&[&request.subject_id,&scope,&day,&digest,&result]).await?;
        partitions.push(result);
        evaluated+=1;
    }
    tx.commit().await?;
    Ok(json!({"candidate_version":request.version,"active_version":active_version,"model_sha256":model_sha256,
        "side_effects":false,"evaluated_partitions":evaluated,"reused_partitions":partitions.len()-evaluated,"partitions":partitions}))
}

pub async fn simulate(database_url: &str, input: &[u8]) -> Result<Value> {
    let request: RuleRef =
        serde_json::from_slice(input).context("simulation input must be one JSON object")?;
    ensure!(
        valid_domain(&request.domain_id) && valid_key(&request.rule_id) && valid_key(&request.version),
        "invalid rule domain, ID, or version"
    );
    let pool = crate::store::connect(database_url).await?;
    let (model, model_sha256, _) = load_rule(&pool, &request.domain_id, &request.rule_id, &request.version).await?;
    let result = evaluate(model, request.input.clone()).await?;
    Ok(
        json!({"domain_id":request.domain_id,"rule_id":request.rule_id,"version":request.version,"model_sha256":model_sha256,"engine_version":ENGINE_VERSION,"input_sha256":hash(&serde_json::to_vec(&request.input)?),"result":result,"side_effects":false}),
    )
}

pub async fn replay(database_url: &str, input: &[u8]) -> Result<Value> {
    let request: ReplayRequest =
        serde_json::from_slice(input).context("rule replay input must be one JSON object")?;
    ensure!(
        valid_domain(&request.domain_id) && valid_key(&request.rule_id) && valid_key(&request.version)
            && request.revision > 0
            && !request.subject_id.trim().is_empty()
            && !request.record_id.trim().is_empty(),
        "invalid record replay reference"
    );
    let pool = crate::store::connect(database_url).await?;
    let domain = request.domain_id.as_str();
    let (model, model_sha256, record_types) = load_rule(&pool, &request.domain_id, &request.rule_id, &request.version).await?;
    let client = pool.get().await?;
    let row=client.query_opt(
        "SELECT h.snapshot FROM watch_tower.retained_record_revision h
         WHERE (h.subject_id,h.domain_id,h.record_id,h.revision)=($1,$2,$3,$4)
           AND h.record_type=ANY($5)",
        &[&request.subject_id,&domain,&request.record_id,&request.revision,&record_types],
    ).await?.context("requested immutable record revision is unavailable")?;
    let snapshot: Value = row.get(0);
    let input_sha256 = hash(&serde_json::to_vec(&snapshot)?);
    let result = evaluate(model, snapshot).await?;
    let recorded = client.query_opt(
        "SELECT model_sha256,engine_version,input_sha256,result,status,decision_id
         FROM watch_tower.rule_decision_result
         WHERE (domain_id,subject_id,record_id,record_revision,rule_id,rule_version)=($1,$2,$3,$4,$5,$6)",
        &[&domain,&request.subject_id,&request.record_id,&request.revision,&request.rule_id,&request.version],
    ).await?;
    let decision_id = decision_id(domain, &request.subject_id, &request.record_id, request.revision,
                                  &request.rule_id, &request.version);
    let reproduction_match = recorded.as_ref().is_some_and(|row| {
        row.get::<_, String>(0) == model_sha256
            && row.get::<_, String>(1) == ENGINE_VERSION
            && row.get::<_, String>(2) == input_sha256
            && row.get::<_, Value>(3) == result
            && row.get::<_, &str>(5) == decision_id
    });
    let recorded_result = recorded.as_ref().map(|row| row.get::<_, Value>(3));
    let recorded_status = recorded.as_ref().map(|row| row.get::<_, String>(4));
    Ok(
        json!({"decision_id":decision_id,"domain_id":request.domain_id,"rule_id":request.rule_id,"version":request.version,"model_sha256":model_sha256,"engine_version":ENGINE_VERSION,"subject_id":request.subject_id,"record_id":request.record_id,"revision":request.revision,"input_sha256":input_sha256,"recorded_decision_found":recorded_result.is_some(),"recorded_status":recorded_status,"recorded_result":recorded_result,"replayed_result":result,"reproduction_match":reproduction_match,"side_effects":false,"replay_only":true}),
    )
}

pub fn start_worker(policy_pool: Pool) {
    for worker in 0..crate::runtime::EVALUATION_WORKERS {
        let policy_pool = policy_pool.clone();
        tokio::spawn(async move {
            loop {
                match claim(&policy_pool).await {
                    Ok(Some(work)) => {
                        let result = process(&policy_pool, work).await;
                        crate::runtime::record_rule_probe(
                            crate::runtime::RuleStage::EvaluationWorker(worker),result.is_ok(),
                        );
                        if let Err(error) = result {
                            eprintln!("rule evaluation worker item failed: {error:#}");
                        }
                    }
                    Ok(None) => {
                        crate::runtime::record_rule_probe(crate::runtime::RuleStage::EvaluationWorker(worker),true);
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                    Err(error) => {
                        crate::runtime::record_rule_probe(crate::runtime::RuleStage::EvaluationWorker(worker),false);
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
    tx.execute(
        "WITH exhausted AS (
            SELECT id FROM watch_tower.rule_evaluation_queue
            WHERE status='claimed' AND lease_until<now() AND attempts >= $1
            ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED
         )
         UPDATE watch_tower.rule_evaluation_queue q
         SET status='failed',lease_until=NULL,completed_at=clock_timestamp(),failure_reason=$2,
             last_error_code=coalesce(q.last_error_code,'lease_expired')
         FROM exhausted e WHERE q.id=e.id",
        &[&MAX_RULE_ATTEMPTS,&RULE_RETRY_EXHAUSTED],
    ).await?;
    let row=tx.query_opt(
        "WITH candidate AS (
            SELECT id FROM watch_tower.rule_evaluation_queue
            WHERE attempts < $1 AND ((status='pending' AND available_at<=now())
                OR (status='claimed' AND lease_until<now()))
            ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
         )
         UPDATE watch_tower.rule_evaluation_queue q SET status='claimed',lease_until=now()+interval '1 minute',
            attempts=attempts+1 FROM candidate c WHERE q.id=c.id
         RETURNING q.id,q.subject_id,q.record_id,q.record_revision,q.rule_id,q.rule_version,q.domain_id,q.attempts",
        &[&MAX_RULE_ATTEMPTS],
    ).await?;
    tx.commit().await?;
    Ok(row.map(|r| Work {
        id: r.get(0),
        subject_id: r.get(1),
        record_id: r.get(2),
        revision: r.get(3),
        rule_id: r.get(4),
        version: r.get(5),
        domain_id: r.get(6),
        attempt: r.get(7),
    }))
}

async fn process(policy_pool: &Pool, work: Work) -> Result<()> {
    if let Err(error) = evaluate_work(policy_pool, &work).await {
        let retry = crate::storage_failure::retryable(&error);
        let code = if crate::storage_failure::postgres_error(&error).is_some() || retry {
            "storage_failed"
        } else {
            "worker_failed"
        };
        let last_error = crate::storage_failure::postgres_error(&error)
            .and_then(tokio_postgres::Error::code).map_or(code, |state| state.code());
        finish_failed_attempt(policy_pool, &work, last_error, rule_failure_reason(work.attempt,retry,code)).await?;
    }
    Ok(())
}

async fn evaluate_work(policy_pool: &Pool, work: &Work) -> Result<()> {
    let client = policy_pool.get().await?;
    let row=client.query_opt(
        "SELECT q.status,r.result_cel,v.snapshot,r.model_sha256
         FROM watch_tower.rule_evaluation_queue q
         JOIN watch_tower.rule_release r ON (r.domain_id,r.rule_id,r.version)=(q.domain_id,q.rule_id,q.rule_version)
         LEFT JOIN watch_tower.retained_record_revision v ON (v.subject_id,v.domain_id,v.record_id,v.revision)=
             (q.subject_id,q.domain_id,q.record_id,q.record_revision) AND v.revision=v.current_revision
         WHERE q.id=$1 AND q.attempts=$2",
        &[&work.id,&work.attempt],
    ).await?;
    let Some(row) = row else { return Ok(()) };
    if row.get::<_, String>(0) != "claimed" {
        return Ok(());
    }
    let model: String = row.get(1);
    let Some(snapshot) = row.get::<_, Option<Value>>(2) else {
        client.execute(
            "UPDATE watch_tower.rule_evaluation_queue SET status='superseded',lease_until=NULL,completed_at=now()
             WHERE id=$1 AND status='claimed' AND attempts=$2",
            &[&work.id,&work.attempt],
        ).await?;
        return Ok(());
    };
    let model_sha256: String = row.get(3);
    drop(client);
    let input_bytes = serde_json::to_vec(&snapshot)?;
    let input_sha256 = hash(&input_bytes);
    let outcome = evaluate(model, snapshot).await;
    let result = match outcome {
        Ok(value) => value,
        Err(error) => {
            if error.downcast_ref::<tokio::task::JoinError>().is_some() {
                return Err(error);
            }
            return fail_attempt(policy_pool, work, "evaluation_failed", false).await;
        }
    };
    let decision_id = decision_id(&work.domain_id, &work.subject_id, &work.record_id, work.revision,
                                  &work.rule_id, &work.version);
    let followup = match result.get("follow_up").filter(|value| !value.is_null()) {
        None => None,
        Some(value) => {
            let parsed = serde_json::from_value::<RuleFollowup>(value.clone());
            match parsed {
                Ok(followup) => {
                    let request = watch_tower_core::followups::FollowupRequest {
                        idempotency_key: format!("rule-review:{decision_id}"),
                        subject_id: work.subject_id.clone(),
                        adapter_id: work.domain_id.clone(),
                        record_id: work.record_id.clone(),
                        record_revision: work.revision,
                        reason_code: followup.reason_code,
                        role: followup.role,
                        urgency: followup.urgency,
                    };
                    if request.is_valid() && crate::store::followup_role_registered(
                        &**policy_pool.get().await?,&work.domain_id,&request.role,
                    ).await? {
                        Some(request)
                    } else {
                        return fail_attempt(policy_pool, work, "unsupported_followup", false).await;
                    }
                }
                Err(_) => {
                    return fail_attempt(policy_pool, work, "invalid_followup", false).await;
                }
            }
        }
    };
    let mut db = policy_pool.get().await?;
    let tx = db.transaction().await?;
    let subject_active = crate::store::lock_active_subject(&*tx,&work.subject_id).await?;
    let source_allowed = subject_active && crate::store::lock_record_source_access(
        &tx,&work.subject_id,&work.domain_id,&work.record_id,
    ).await?;
    // Lock the record before the release, matching the record trigger and
    // avoiding a cycle with a publication waiting on the same release.
    tx.query_opt(
        "SELECT 1 FROM watch_tower.record WHERE (subject_id,domain_id,id)=($1,$2,$3) FOR SHARE",
        &[&work.subject_id,&work.domain_id,&work.record_id],
    ).await?;
    let current = tx.query_opt(
        "SELECT r.status,p.current_revision
         FROM watch_tower.rule_evaluation_queue q
         JOIN watch_tower.rule_release r ON (r.domain_id,r.rule_id,r.version)=(q.domain_id,q.rule_id,q.rule_version)
         JOIN watch_tower.retained_record_revision p ON (p.subject_id,p.domain_id,p.record_id,p.revision)=
             (q.subject_id,q.domain_id,q.record_id,q.record_revision)
         WHERE q.id=$1 FOR SHARE OF r",
        &[&work.id],
    ).await?;
    let queue_status = tx
        .query_opt(
            "SELECT status FROM watch_tower.rule_evaluation_queue WHERE id=$1 AND attempts=$2 FOR UPDATE",
            &[&work.id,&work.attempt],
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
    if !source_allowed || current.get::<_, String>(0) != "active"
        || current.get::<_, i64>(1) != work.revision
    {
        tx.execute("UPDATE watch_tower.rule_evaluation_queue SET status='superseded',lease_until=NULL,completed_at=now() WHERE id=$1",&[&work.id]).await?;
        tx.commit().await?;
        return Ok(());
    }
    tx.execute(
        "UPDATE watch_tower.rule_decision_result SET status='superseded' WHERE (subject_id,record_id,rule_id,domain_id)=($1,$2,$3,$5) AND decision_id<>$4 AND status='active'",
        &[&work.subject_id,&work.record_id,&work.rule_id,&decision_id,&work.domain_id],
    ).await?;
    if let Some(request) = followup {
        let preserved = tx.query_opt(
            "UPDATE watch_tower.followup_request SET rule_decision_id=$1,rule_id=$2,rule_version=$3 WHERE subject_id=$4 AND adapter_id=$5 AND record_id=$6 AND record_revision=$7 AND reason_code=$8 AND role=$9 AND urgency=$10 AND rule_id=$2 AND rule_decision_id IS NOT NULL AND domain_id=$11 RETURNING id",
            &[&decision_id,&work.rule_id,&work.version,&request.subject_id,&request.adapter_id,&request.record_id,&request.record_revision,&request.reason_code,&request.role,&request.urgency,&work.domain_id],
        ).await?;
        supersede_rule_followups(&tx, work, &decision_id, Some(&request)).await?;
        if preserved.is_none() {
            let routed = crate::store::create_followup_in(&tx, &request, &work.domain_id, None).await?;
            let id = routed["id"].as_i64().context("follow-up result is missing its ID")?;
            tx.execute(
                "UPDATE watch_tower.followup_request SET rule_decision_id=$1,rule_id=$2,rule_version=$3
                  WHERE id=$4",
                &[&decision_id,&work.rule_id,&work.version,&id],
            ).await?;
        }
    } else {
        supersede_rule_followups(&tx, work, &decision_id, None).await?;
    }
    let recorded = tx.execute(
        "INSERT INTO watch_tower.rule_decision_result
            (decision_id,subject_id,record_id,record_revision,rule_id,rule_version,model_sha256,engine_version,input_sha256,result,status,domain_id)
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'active',$11)
         ON CONFLICT(decision_id) DO UPDATE SET status=EXCLUDED.status
         WHERE (watch_tower.rule_decision_result.domain_id,watch_tower.rule_decision_result.subject_id,
                watch_tower.rule_decision_result.record_id,watch_tower.rule_decision_result.record_revision,
                watch_tower.rule_decision_result.rule_id,watch_tower.rule_decision_result.rule_version)
             = (EXCLUDED.domain_id,EXCLUDED.subject_id,EXCLUDED.record_id,EXCLUDED.record_revision,
                EXCLUDED.rule_id,EXCLUDED.rule_version)
           AND watch_tower.rule_decision_result.model_sha256=EXCLUDED.model_sha256
           AND watch_tower.rule_decision_result.engine_version=EXCLUDED.engine_version
           AND watch_tower.rule_decision_result.input_sha256=EXCLUDED.input_sha256
           AND watch_tower.rule_decision_result.result=EXCLUDED.result",
        &[&decision_id,&work.subject_id,&work.record_id,&work.revision,&work.rule_id,&work.version,
          &model_sha256,&ENGINE_VERSION,&input_sha256,&result,&work.domain_id],
    ).await?;
    ensure!(recorded==1,"decision identity conflicts with its stored result");
    tx.execute("UPDATE watch_tower.rule_evaluation_queue SET status='completed',lease_until=NULL,completed_at=now(),last_error_code=NULL,failure_reason=NULL WHERE id=$1",&[&work.id]).await?;
    tx.commit().await?;
    Ok(())
}

async fn supersede_rule_followups(
    tx: &Transaction<'_>,
    work: &Work,
    decision_id: &str,
    preserve: Option<&watch_tower_core::followups::FollowupRequest>,
) -> Result<()> {
    let (reason, role, urgency) = match preserve {
        Some(request) => (Some(request.reason_code.as_str()), Some(request.role.as_str()), Some(request.urgency.as_str())),
        None => (None, None, None),
    };
    tx.execute(
        "SELECT watch_tower.cancel_followup(
            id,'rule_version_superseded',
            CASE WHEN $7::text IS NULL THEN superseded_by_revision END,false)
           FROM watch_tower.followup_request
          WHERE (subject_id,domain_id,record_id,record_revision,rule_id)=($1,$2,$3,$4,$5)
            AND rule_decision_id<>$6
            AND ($7::text IS NULL OR NOT (reason_code=$7 AND role=$8 AND urgency=$9))",
        &[&work.subject_id,&work.domain_id,&work.record_id,&work.revision,
          &work.rule_id,&decision_id,&reason,&role,&urgency],
    ).await?;
    Ok(())
}

async fn fail_attempt(pool: &Pool, work: &Work, code: &'static str, retry: bool) -> Result<()> {
    finish_failed_attempt(pool,work,code,rule_failure_reason(work.attempt,retry,code)).await
}

async fn finish_failed_attempt(pool: &Pool, work: &Work, code: &str, reason: Option<&str>) -> Result<()> {
    pool.get()
        .await?
        .execute(
            "UPDATE watch_tower.rule_evaluation_queue
                SET status=CASE WHEN $4::text IS NULL THEN 'pending' ELSE 'failed' END,
                    lease_until=NULL,
                    available_at=CASE WHEN $4 IS NULL
                      THEN now()+interval '2 seconds'*power(2,attempts) ELSE available_at END,
                    completed_at=CASE WHEN $4 IS NULL THEN NULL ELSE clock_timestamp() END,
                    last_error_code=$3,failure_reason=$4
              WHERE id=$1 AND attempts=$2 AND status='claimed'",
            &[&work.id, &work.attempt, &code, &reason],
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cel_rules_use_the_payload_and_require_a_bounded_json_object() -> Result<()> {
        let result = evaluate(
            "{'count': data.count, 'id': input.id, 'follow_up': null}".into(),
            json!({"id":"fixture","payload":{"count":8}}),
        ).await?;
        assert_eq!(result, json!({"id":"fixture","count":8,"follow_up":null}));
        assert!(evaluate("data.count".into(), json!({"payload":{"count":8}})).await.is_err());
        assert!(evaluate("{'large': data.large}".into(),
            json!({"payload":{"large":"x".repeat(MAX_RULE_RESULT_BYTES)}})).await.is_err());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
    async fn published_rules_retry_only_transient_failures_and_fence_expired_claims() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let db = pool.get().await?;
        db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ('rule-retry','UTC')", &[]).await?;
        crate::ingest::register_record_type(&pool, &json!({
            "domain_id":"retry","kind":"reading","unit":"page","retention_seconds":86400,
            "schema":{"type":"object"}
        })).await?;
        for (rule_id, expression) in [
            ("bad-result", "data.pages"),
            ("bad-followup", "{'follow_up': 'invalid'}"),
            ("good-result", "{'pages': data.pages}"),
        ] {
            let release = serde_json::to_vec(&json!({
                "domain_id":"retry","rule_id":rule_id,"version":"1","record_types":["reading"],
                "actor":"fixture","result_cel":expression
            }))?;
            stage(&url, &release).await?;
            publish(&url, &release).await?;
        }
        crate::ingest::write_record(&pool, "rule-retry", "fixture", &json!({
            "domain_id":"retry","record_type":"reading","operation":"create_record",
            "request_key":"record","occurred_at":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros,true),
            "payload":{"pages":15}
        })).await?;
        db.batch_execute(
            "CREATE SEQUENCE public.decision_write_attempts;
             CREATE FUNCTION public.fail_first_decision() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF nextval('public.decision_write_attempts')=1 THEN RAISE serialization_failure; END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER fail_first_decision BEFORE INSERT ON watch_tower.rule_decision_result
                 FOR EACH ROW EXECUTE FUNCTION public.fail_first_decision();",
        ).await?;

        for _ in 0..3 {
            let work = claim(&pool).await?.context("initial rule input")?;
            process(&pool, work).await?;
        }
        let rows = db.query(
            "SELECT rule_id,status,attempts,last_error_code,completed_at IS NOT NULL
               FROM watch_tower.rule_evaluation_queue ORDER BY rule_id", &[],
        ).await?;
        let states: Vec<(String, String, i32, String, bool)> = rows.iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4))).collect();
        assert_eq!(states, vec![
            ("bad-followup".into(),"failed".into(),1,"invalid_followup".into(),true),
            ("bad-result".into(),"failed".into(),1,"evaluation_failed".into(),true),
            ("good-result".into(),"pending".into(),1,"40001".into(),false),
        ]);
        assert!(claim(&pool).await?.is_none());

        db.execute("UPDATE watch_tower.rule_evaluation_queue SET available_at=now() WHERE status='pending'", &[]).await?;
        let stale = claim(&pool).await?.context("first retry")?;
        db.execute("UPDATE watch_tower.rule_evaluation_queue SET lease_until=now()-interval '1 second' WHERE id=$1", &[&stale.id]).await?;
        let current = claim(&pool).await?.context("reclaimed retry")?;
        assert_eq!(current.id, stale.id);
        assert_eq!(current.attempt, stale.attempt + 1);
        fail_attempt(&pool, &stale, "worker_failed", false).await?;
        process(&pool, stale).await?;
        assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.rule_decision_result", &[]).await?.get::<_,i64>(0),0);
        process(&pool, current).await?;
        assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.rule_decision_result", &[]).await?.get::<_,i64>(0),1);
        assert!(claim(&pool).await?.is_none());
        db.execute("UPDATE watch_tower.rule_evaluation_queue SET status='claimed',
            attempts=$1,lease_until=now()-interval '1 second',completed_at=NULL
            WHERE rule_id='good-result'", &[&MAX_RULE_ATTEMPTS]).await?;
        assert!(claim(&pool).await?.is_none());
        let terminal = db.query_one("SELECT status,attempts,last_error_code,completed_at IS NOT NULL,failure_reason
            FROM watch_tower.rule_evaluation_queue WHERE rule_id='good-result'", &[]).await?;
        assert_eq!(terminal.get::<_,&str>(0),"failed");
        assert_eq!(terminal.get::<_,i32>(1),MAX_RULE_ATTEMPTS);
        assert_eq!(terminal.get::<_,&str>(2),"lease_expired");
        assert!(terminal.get::<_,bool>(3));
        assert_eq!(terminal.get::<_,&str>(4),"rule_retry_exhausted");

        db.batch_execute("CREATE OR REPLACE FUNCTION public.fail_first_decision() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN RAISE serialization_failure; END $$;
            UPDATE watch_tower.rule_evaluation_queue SET status='pending',attempts=0,
                completed_at=NULL,last_error_code=NULL,failure_reason=NULL WHERE rule_id='good-result';").await?;
        for attempt in 1..=MAX_RULE_ATTEMPTS {
            db.execute("UPDATE watch_tower.rule_evaluation_queue SET available_at=now() WHERE status='pending'", &[]).await?;
            let work = claim(&pool).await?.context("retryable evaluation")?;
            assert_eq!(work.attempt,attempt);
            process(&pool,work).await?;
        }
        assert!(claim(&pool).await?.is_none());
        let alerts=crate::store::list_followup_delivery_alerts(&pool,&json!({})).await?;
        assert!(alerts["processing_alerts"].as_array().context("processing alerts")?.iter().any(|row|
            row["rule_id"]=="good-result" && row["attempts"]==MAX_RULE_ATTEMPTS
                && row["failure_reason"]=="rule_retry_exhausted" && row["last_error_code"]=="40001"));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
    async fn rule_commands_and_replay_are_scoped_to_the_explicit_domain() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let subject = "rule-owner";
        let db = pool.get().await?;
        db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject]).await?;
        db.batch_execute("INSERT INTO watch_tower.followup_role(domain_id,role)
                         VALUES ('health','clinician'),('health','writer');").await?;
        crate::ingest::register_record_type(&pool,&json!({
            "domain_id":"health","kind":"water","unit":"ml","retention_seconds":86400,
            "schema":{"type":"object"}
        })).await?;
        let release = json!({
            "domain_id":"health",
            "rule_id":"water-check","version":"1","record_types":["water"],"actor":"test",
            "result_cel":"{'payload': data, 'follow_up': {'reason_code': 'check_record', 'role': 'clinician', 'urgency': 'routine'}}"
        });
        let mut missing_release_scope = release.clone();
        missing_release_scope.as_object_mut().unwrap().remove("domain_id");
        assert!(stage(&url,&serde_json::to_vec(&missing_release_scope)?).await.is_err());
        assert!(publish(&url,&serde_json::to_vec(&missing_release_scope)?).await.is_err());
        let mut retired_consumer = release.clone();
        retired_consumer["result_consumer"] = json!("connector");
        assert!(stage(&url,&serde_json::to_vec(&retired_consumer)?).await.is_err());
        let input = serde_json::to_vec(&release)?;
        assert_eq!(stage(&url, &input).await?["status"], "draft");
        assert_eq!(publish(&url, &input).await?["status"], "active");
        let created = crate::ingest::write_record(&pool, subject, "fixture", &json!({
            "domain_id":"health","record_type":"water","operation":"create_record",
            "request_key":"rule-scope-record","occurred_at":chrono::Utc::now(),
            "payload":{"kind":"water","ml":250}
        })).await?;
        let record = created["id"].as_str().context("missing health record ID")?;
        let reference = json!({
            "domain_id":"health","subject_id":subject,"record_id":record,"revision":1,
            "rule_id":"water-check","version":"1",
        });
        let library_type = crate::ingest::register_record_type(&pool, &json!({
            "domain_id":"library","kind":"pages","unit":"page","retention_seconds":86400,
            "schema":{"type":"object"}
        })).await?["record_type"].as_str().context("missing record type")?.to_owned();
        db.execute(
            "INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at,payload)
             VALUES ($1,'library',$2,$3,now(),'{\"count\":8}')",
            &[&subject,&record,&library_type],
        ).await?;
        db.execute(
            "INSERT INTO watch_tower.record_revision(subject_id,domain_id,record_id,revision,actor_id,operation,snapshot)
             SELECT subject_id,domain_id,id,1,'test','created',to_jsonb(r)
             FROM watch_tower.record r WHERE (subject_id,domain_id,id)=($1,'library',$2)",
            &[&subject,&record],
        ).await?;
        let work = claim(&pool).await?.context("missing rule input")?;
        assert_eq!(work.domain_id, "health");
        assert_eq!(work.record_id, record);
        process(&pool, work).await?;
        let output = replay(&url, &serde_json::to_vec(&reference)?).await?;
        assert_eq!(output["recorded_status"], "active");
        assert_eq!(output["reproduction_match"], true);
        assert_eq!(output["recorded_result"]["payload"]["ml"], 250);
        assert!(claim(&pool).await?.is_none());
        let followup_id: i64 = db.query_one(
            "UPDATE watch_tower.followup_request SET assignees='[\"existing-reviewer\"]'
             WHERE (subject_id,record_id,rule_decision_id)=($1,$2,$3)
               AND domain_id='health' AND adapter_id='health' RETURNING id",
            &[&subject,&record,&output["decision_id"].as_str().unwrap()],
        ).await?.get(0);
        let mut library_release = release.clone();
        library_release["domain_id"] = json!("library");
        library_release["record_types"] = json!([library_type]);
        library_release["result_consumer"] = json!("library-projection");
        db.batch_execute(r#"
            CREATE TABLE public.library_rule_output (
                id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                decision_id text NOT NULL UNIQUE REFERENCES watch_tower.rule_decision_result ON DELETE CASCADE,
                domain_id text NOT NULL
            );
            CREATE TABLE public.library_rule_ready (record_revision bigint);
            CREATE FUNCTION public.library_rule_ready(text,text,text,jsonb)
            RETURNS boolean LANGUAGE sql STABLE AS $$
                SELECT $2='library' AND EXISTS (
                    SELECT FROM public.library_rule_ready
                    WHERE record_revision>=($4->>'record_revision')::bigint
                );
            $$;
            CREATE FUNCTION public.library_rule_output(jsonb) RETURNS bigint LANGUAGE sql AS $$
                INSERT INTO public.library_rule_output(decision_id,domain_id)
                VALUES ($1->>'decision_id',$1->>'domain_id') RETURNING id;
            $$;
            INSERT INTO watch_tower.rule_result_consumer(id,ready_check,handler)
            VALUES ('library-projection','public.library_rule_ready(text,text,text,jsonb)',
                    'public.library_rule_output(jsonb)');
            INSERT INTO watch_tower.followup_role(domain_id,role)
            VALUES ('library','catalog_reviewer');
        "#).await?;
        library_release["result_cel"] =
            json!("{'payload': data, 'follow_up': {'reason_code': 'check_record', 'role': 'catalog_reviewer', 'urgency': 'routine'}}");
        let library_input = serde_json::to_vec(&library_release)?;
        assert_eq!(stage(&url, &library_input).await?["status"], "draft");
        let mut missing_consumer = library_release.clone();
        missing_consumer.as_object_mut().unwrap().remove("result_consumer");
        assert!(publish(&url,&serde_json::to_vec(&missing_consumer)?).await.is_err());
        assert_eq!(publish(&url, &library_input).await?["status"], "active");
        assert_eq!(publish(&url, &library_input).await?["replayed"], true);
        let library_work = claim(&pool).await?.context("missing library backfill")?;
        assert_eq!(library_work.domain_id, "library");
        assert_eq!(library_work.revision, 1);
        process(&pool, library_work).await?;
        let mut library_reference = reference.clone();
        library_reference["domain_id"] = json!("library");
        let library_output = replay(&url, &serde_json::to_vec(&library_reference)?).await?;
        assert_eq!(library_output["recorded_result"]["payload"]["count"], 8);
        assert_eq!(library_output["reproduction_match"], true);
        assert_ne!(library_output["decision_id"], output["decision_id"]);
        for (scope, role) in [("health","clinician"),("library","catalog_reviewer")] {
            let simulated = simulate(&url,&serde_json::to_vec(&json!({
                "domain_id":scope,"rule_id":"water-check","version":"1","input":{"payload":{}}
            }))?).await?;
            assert_eq!(simulated["domain_id"],scope);
            assert_eq!(simulated["result"]["follow_up"]["role"],role);
            assert_eq!(simulated["side_effects"],false);
        }
        let unscoped_simulation = json!({"rule_id":"water-check","version":"1","input":{"payload":{}}});
        assert!(simulate(&url,&serde_json::to_vec(&unscoped_simulation)?).await.is_err());
        let mut unscoped_replay = reference.clone();
        unscoped_replay.as_object_mut().unwrap().remove("domain_id");
        assert!(replay(&url,&serde_json::to_vec(&unscoped_replay)?).await.is_err());
        let mut wrong_domain = library_reference.clone();
        wrong_domain["domain_id"] = json!("study");
        assert!(replay(&url,&serde_json::to_vec(&wrong_domain)?).await.is_err());
        crate::rule_projection::project_pending(&pool).await?;
        assert_eq!(db.query_one("SELECT count(*) FROM public.library_rule_output",&[]).await?.get::<_,i64>(0),0);
        db.execute("INSERT INTO public.library_rule_ready VALUES (2)",&[]).await?;
        assert_eq!(
            replay(&url, &serde_json::to_vec(&reference)?).await?["decision_id"],
            output["decision_id"]
        );
        let mut next_release = release;
        next_release["version"] = json!("2");
        publish(&url, &serde_json::to_vec(&next_release)?).await?;
        let work = claim(&pool).await?.context("missing replacement rule input")?;
        process(&pool, work).await?;
        let followup = db.query_one(
            "SELECT id,rule_version,assignees FROM watch_tower.followup_request
             WHERE (subject_id,domain_id,record_id)=($1,'health',$2)",
            &[&subject,&record],
        ).await?;
        assert_eq!(followup.get::<_, i64>(0), followup_id);
        assert_eq!(followup.get::<_, &str>(1), "2");
        assert_eq!(followup.get::<_, Value>(2), json!(["existing-reviewer"]));
        let correction = "SELECT revision FROM watch_tower.apply_record_change(
            $1,$2,$3,1,NULL,NULL,NULL,$4,false,'test')";
        db.query_one(correction, &[&subject,&"library",&record,&json!({"count":9})]).await?;
        let library_work = claim(&pool).await?.context("missing new domain rule input")?;
        assert_eq!(library_work.domain_id,"library");
        process(&pool,library_work).await?;
        crate::rule_projection::project_pending(&pool).await?;
        let library_result = db.query_one(
            "SELECT delivery.consumer_reference,d.status,d.result,f.adapter_id,f.role
             FROM watch_tower.rule_decision_result d
             JOIN watch_tower.rule_result_delivery delivery
               ON (delivery.decision_id,delivery.consumer_id)=(d.decision_id,'library-projection')
             JOIN public.library_rule_output output
               ON (output.decision_id,output.id,output.domain_id)=(d.decision_id,delivery.consumer_reference,d.domain_id)
             JOIN watch_tower.followup_request f ON f.rule_decision_id=d.decision_id
             WHERE (d.subject_id,d.domain_id,d.record_id)=($1,'library',$2) AND d.status='active'",
            &[&subject,&record],
        ).await?;
        assert!(library_result.get::<_, i64>(0)>0);
        crate::rule_projection::project_pending(&pool).await?;
        assert_eq!(db.query_one(
            "SELECT count(*) FROM public.library_rule_output WHERE domain_id='library'",&[],
        ).await?.get::<_,i64>(0),2);
        assert_eq!(library_result.get::<_, &str>(1),"active");
        assert_eq!(library_result.get::<_, Value>(2)["payload"]["count"],9);
        assert_eq!(library_result.get::<_, &str>(3),"library");
        assert_eq!(library_result.get::<_, &str>(4),"catalog_reviewer");
        assert_eq!(db.query_one(
            "SELECT watch_tower.cancel_invalid_state_followups()", &[],
        ).await?.get::<_, i64>(0), 1);
        assert_eq!(db.query_one(
            "SELECT cancellation_reason FROM watch_tower.followup_request WHERE rule_decision_id=$1",
            &[&library_output["decision_id"].as_str().unwrap()],
        ).await?.get::<_, &str>(0), "record_corrected");
        db.query_one(correction, &[&subject,&"health",&record,&json!({"kind":"water","ml":300})]).await?;
        assert_eq!(db.query_one(
            "SELECT watch_tower.cancel_invalid_state_followups()", &[],
        ).await?.get::<_, i64>(0), 1);
        assert_eq!(db.query_one(
            "SELECT cancellation_reason FROM watch_tower.followup_request WHERE id=$1",
            &[&followup_id],
        ).await?.get::<_, &str>(0), "record_corrected");
        while let Some(work) = claim(&pool).await? {
            process(&pool,work).await?;
        }

        crate::ingest::register_record_type(&pool,&json!({
            "domain_id":"health","kind":"source-note","unit":"count","retention_seconds":86400,
            "schema":{"type":"object"}
        })).await?;
        let mut source_rule = next_release;
        source_rule["rule_id"] = json!("source-check");
        source_rule["version"] = json!("1");
        source_rule["record_types"] = json!(["source-note"]);
        publish(&url,&serde_json::to_vec(&source_rule)?).await?;
        db.batch_execute(r#"
            CREATE TABLE public.rule_source_grant (
                subject_id text, source_id text, allowed boolean,
                PRIMARY KEY(subject_id,source_id)
            );
            CREATE FUNCTION public.rule_source_access(text,text,text,jsonb)
            RETURNS boolean LANGUAGE sql STABLE AS $$
                SELECT allowed FROM public.rule_source_grant WHERE (subject_id,source_id)=($1,$4->>'source')
            $$;
            CREATE FUNCTION public.rule_source_lock(text,text,text,jsonb)
            RETURNS boolean LANGUAGE sql VOLATILE AS $$
                SELECT allowed FROM public.rule_source_grant WHERE (subject_id,source_id)=($1,$4->>'source') FOR SHARE
            $$;
            INSERT INTO watch_tower.record_source_access_policy
                (domain_filter,record_id_prefix,read_check,lock_check,lock_group_field)
            VALUES ('health','feed:','public.rule_source_access(text,text,text,jsonb)',
                    'public.rule_source_lock(text,text,text,jsonb)','source');
            INSERT INTO public.rule_source_grant VALUES ('rule-owner','feed-a',true),('rule-owner','feed-b',true);
        "#).await?;
        db.execute(
            "INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
             VALUES ('source-rule-read',$1,'source-client','health.read',1,'fixture'),
                    ('source-rule-write',$1,'source-client','health.write',1,'fixture')",
            &[&subject],
        ).await?;
        let principal = crate::auth::Principal {
            actor_id:"fixture".into(),client_id:"source-client".into(),can_write:true,
            identity:None,scopes:vec![],enforce_oauth_scopes:false,
        };
        for (machine, when) in [("source-consent","true"),("source-independent","data.source == 'feed-a'")] {
            let mut transition = json!({"kind":"source-note","input_kind":"record","when_cel":when,
                "to_state_cel":"{'seen': state.seen + [data.id]}"});
            if machine == "source-consent" {
                transition["follow_up"] = json!({"reason_code":"cel_check","role":"writer","urgency":"routine"});
            }
            crate::state_machine::register(&pool,&principal,subject,None,&json!({
                "domain_id":"health","machine_id":machine,"initial_state":{"seen":[]},"transitions":[transition]
            })).await?;
        }
        let insert_note = |source: &'static str, id: &'static str| {
            let db = &db;
            async move {
                let record_id = format!("feed:{id}");
                let record_type = if id == "reset" { "source-reset-note" } else { "source-note" };
                db.query_one(
                    "SELECT id FROM watch_tower.create_record($1,'health',$4,$2,$2,now(),
                        $3,NULL,NULL,'manual','fixture')",
                    &[&subject,&record_id,&json!({"source":source,"id":id}),&record_type],
                ).await?;
                Ok::<_, anyhow::Error>(())
            }
        };
        crate::ingest::register_record_type(&pool,&json!({
            "domain_id":"health","kind":"source-reset-note","unit":"entry","retention_seconds":86400,
            "schema":{"type":"object"}
        })).await?;
        crate::state_machine::register(&pool,&principal,subject,None,&json!({
            "domain_id":"health","machine_id":"source-reset","initial_state":{"seen":[]},"transitions":[
                {"kind":"source-reset-note","input_kind":"record","when_cel":"true",
                 "to_state":{"seen":["reset"]}},
                {"kind":"source-note","input_kind":"record","when_cel":"true",
                 "to_state_cel":"{'seen': state.seen + [data.id]}"}
            ]
        })).await?;
        for (source,id) in [("feed-a","prefix"),("feed-b","existing"),("feed-a","derived"),
                            ("feed-a","reset"),("feed-a","after-reset")] {
            insert_note(source,id).await?;
            if id != "reset" {
                let eligible = claim(&pool).await?.context("missing permitted source evaluation")?;
                process(&pool,eligible).await?;
            }
            crate::state_machine::process_record_queue(&pool).await?;
        }
        let machine_state = |machine: &'static str| {
            let pool = &pool;
            async move {
                Ok::<_, anyhow::Error>(crate::state_machine::get_state(
                    pool,subject,&json!({"domain_id":"health","machine_id":machine}),
                ).await?["state"]["seen"].clone())
            }
        };
        assert_eq!(machine_state("source-consent").await?,json!(["prefix","existing","derived","after-reset"]));
        assert_eq!(machine_state("source-reset").await?,json!(["reset","after-reset"]));
        let (existing,pending,permitted) = ("feed:existing","feed:pending","feed:permitted");
        let direct_followup = |record_id| json!({
            "domain_id":"health","idempotency_key":"source-direct","record_id":record_id,
            "record_revision":1,"reason_code":"manual_check","role":"writer","urgency":"routine"
        });
        crate::store::submit_record_followup(&pool,subject,"source-client","source-rule-write",&direct_followup(existing)).await?;
        let marked = db.execute(
            "UPDATE watch_tower.followup_request SET dispatch_state='dispatched',workflow_run_id='fixture-run'
             WHERE subject_id=$1 AND record_id=$2 AND rule_decision_id IS NOT NULL",
            &[&subject,&existing],
        ).await?;
        assert_eq!(marked,1);
        let running_key: String = db.query_one(
            "SELECT idempotency_key FROM watch_tower.followup_request
             WHERE subject_id=$1 AND record_id=$2 AND workflow_run_id='fixture-run'",
            &[&subject,&existing],
        ).await?.get(0);
        assert!(crate::store::heartbeat_followup_workflow(&pool,&running_key,"fixture-run").await?);
        insert_note("feed-b","pending").await?;
        insert_note("feed-a","permitted").await?;
        db.execute(
            "UPDATE public.rule_source_grant SET allowed=false WHERE (subject_id,source_id)=($1,'feed-b')",
            &[&subject],
        ).await?;
        assert!(!crate::store::heartbeat_followup_workflow(&pool,&running_key,"fixture-run").await?);
        assert_eq!(machine_state("source-consent").await?,json!(["prefix"]));
        assert_eq!(machine_state("source-independent").await?,json!(["prefix","derived","after-reset"]));
        assert_eq!(machine_state("source-reset").await?,json!(["reset","after-reset"]));
        assert!(crate::store::submit_record_followup(
            &pool,subject,"source-client","source-rule-write",&direct_followup(pending),
        ).await.is_err());
        while let Some(work) = claim(&pool).await? {
            process(&pool,work).await?;
        }
        crate::state_machine::process_record_queue(&pool).await?;
        assert_eq!(machine_state("source-consent").await?,json!(["prefix","permitted"]));
        assert_eq!(machine_state("source-independent").await?,json!(["prefix","derived","after-reset","permitted"]));
        assert_eq!(machine_state("source-reset").await?,json!(["reset","after-reset","permitted"]));
        let state = db.query_one(
            "SELECT
                (SELECT status FROM watch_tower.rule_evaluation_queue WHERE record_id=$1),
                EXISTS(SELECT FROM watch_tower.rule_decision_result WHERE record_id=$1),
                EXISTS(SELECT FROM watch_tower.state_machine_transition WHERE event_key=$1||':1'),
                EXISTS(SELECT FROM watch_tower.rule_decision_result WHERE record_id=$2),
                EXISTS(SELECT FROM watch_tower.state_machine_transition WHERE event_key=$2||':1')",
            &[&pending,&permitted],
        ).await?;
        assert_eq!(state.get::<_, &str>(0),"superseded");
        assert!(!state.get::<_, bool>(1) && !state.get::<_, bool>(2));
        assert!(state.get::<_, bool>(3) && state.get::<_, bool>(4));
        let claimed = crate::store::claim_followups(&pool,"fixture-worker",100).await?;
        assert!(claimed.iter().all(|request| request["record_id"]!=existing));
        assert!(claimed.iter().all(|request| request["record_id"]!="feed:derived" || request["reason_code"]!="cel_check"));
        crate::store::monitor_followup_deadlines(&pool).await?;
        let cancelled = db.query_one(
            "SELECT count(*) FILTER (WHERE cancellation_reason='consent_revoked' AND dispatch_state='cancelled'),
                    count(*) FILTER (WHERE cancellation_acknowledged_at IS NULL AND workflow_run_id='fixture-run')
             FROM watch_tower.followup_request WHERE subject_id=$1 AND record_id=$2",
            &[&subject,&existing],
        ).await?;
        assert_eq!(cancelled.get::<_, i64>(0),3);
        assert_eq!(cancelled.get::<_, i64>(1),1);
        assert_eq!(db.query_one(
            "SELECT cancellation_reason FROM watch_tower.followup_request
             WHERE (subject_id,domain_id,record_id,reason_code)=($1,'health','feed:derived','cel_check')",
            &[&subject],
        ).await?.get::<_, &str>(0),"consent_revoked");
        assert_eq!(db.query_one(
            "SELECT count(*) FROM watch_tower.state_machine_transition
             WHERE (subject_id,domain_id,machine_id)=($1,'health','source-consent')
               AND source_invalidated_at IS NOT NULL",
            &[&subject],
        ).await?.get::<_, i64>(0),3);
        assert!(replay(&url,&serde_json::to_vec(&json!({
            "domain_id":"health","subject_id":subject,"rule_id":"source-check",
            "record_id":existing,"revision":1,"version":"1"
        }))?).await.is_err());
        crate::ingest::register_record_type(&pool,&json!({
            "domain_id":"study","kind":"study.focus_session","unit":"seconds","retention_seconds":86400,
            "schema":{"type":"object"}
        })).await?;
        let study = json!({
            "domain_id":"study","rule_id":"water-check","version":"1",
            "record_types":["study.focus_session"],"actor":"fixture",
            "result_cel":"{'duration': data.seconds, 'scope': input.domain_id, 'follow_up': null}"
        });
        let study_input = serde_json::to_vec(&study)?;
        stage(&url,&study_input).await?;
        publish(&url,&study_input).await?;
        let study_record = crate::ingest::write_record(&pool,subject,"fixture",&json!({
            "domain_id":"study","record_type":"study.focus_session","operation":"create_record",
            "request_key":"study-cel-rule","occurred_at":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros,true),
            "payload":{"seconds":120}
        })).await?;
        let study_record = study_record["id"].as_str().context("missing study record ID")?;
        let work = claim(&pool).await?.context("missing study rule input")?;
        assert_eq!(work.domain_id,"study");
        process(&pool,work).await?;
        let study_decision = replay(&url,&serde_json::to_vec(&json!({
            "domain_id":"study","subject_id":subject,"record_id":study_record,"revision":1,
            "rule_id":"water-check","version":"1"
        }))?).await?;
        assert_eq!(study_decision["recorded_result"],json!({"duration":120,"scope":"study","follow_up":null}));
        assert_eq!(study_decision["engine_version"],ENGINE_VERSION);
        assert_eq!(study_decision["reproduction_match"],true);
        assert!(!db.query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.followup_request WHERE domain_id='study' AND record_id=$1)",
            &[&study_record],
        ).await?.get::<_,bool>(0));
        Ok(())
    }
}

#[cfg(test)]
mod result_delivery_tests;
