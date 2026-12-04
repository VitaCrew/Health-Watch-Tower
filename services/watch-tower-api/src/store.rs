use anyhow::{Context, Result};
use base64::Engine;
use chrono::{DateTime, Utc};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use serde_json::{json, Value};
use std::future::Future;
use rustls::pki_types::{pem::PemObject, CertificateDer};
use tokio_postgres::{config::SslMode, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;
use watch_tower_core::policy::{AuditEvent, ConsentGrant, ExternalIdentity};

pub(crate) fn database_pool(url: &str) -> Result<Pool> {
    let mut config: tokio_postgres::Config = url.parse().context("invalid Super Planet database URL")?;
    let manager_config = ManagerConfig {
        recycling_method: RecyclingMethod::Verified,
    };
    let manager = if let Some(path) = std::env::var_os("WATCH_TOWER_DATABASE_CA_FILE") {
        anyhow::ensure!(
            config.get_ssl_mode() != SslMode::Disable,
            "WATCH_TOWER_DATABASE_CA_FILE requires a TLS-enabled database URL"
        );
        let mut roots = rustls::RootCertStore::empty();
        for certificate in CertificateDer::pem_file_iter(path).context("reading database CA file")? {
            roots.add(certificate.context("reading database CA certificate")?)?;
        }
        anyhow::ensure!(!roots.is_empty(), "database CA file contains no certificates");
        let tls = rustls::ClientConfig::builder_with_provider(
            rustls::crypto::ring::default_provider().into(),
        )
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
        config.ssl_mode(SslMode::Require);
        Manager::from_config(config, MakeRustlsConnect::new(tls), manager_config)
    } else {
        Manager::from_config(config, NoTls, manager_config)
    };
    Ok(Pool::builder(manager).max_size(8).build()?)
}

pub async fn connect(url: &str) -> Result<Pool> {
    let external_migrations = match std::env::var("WATCH_TOWER_DATABASE_MIGRATIONS").as_deref() {
        Ok("external") => true,
        Err(std::env::VarError::NotPresent) | Ok("startup") => false,
        _ => anyhow::bail!("WATCH_TOWER_DATABASE_MIGRATIONS must be startup or external"),
    };
    let pool = database_pool(url)?;
    let mut client = pool
        .get()
        .await
        .context("connecting Super Planet policy store")?;
    if external_migrations {
        watch_tower_core::database::verify_database(&mut client).await?;
    } else {
        watch_tower_core::database::initialize_database(&mut client).await?;
    }
    Ok(pool)
}

pub async fn has_pending_record_erasure(pool: &Pool, subject_id: &str, domain: &str) -> Result<bool> {
    let row = pool
        .get()
        .await?
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM watch_tower.record
              WHERE (subject_id,domain_id)=($1,$2) AND erasure_requested_at IS NOT NULL AND deleted_at IS NULL)",
            &[&subject_id,&domain],
        )
        .await?;
    Ok(row.get(0))
}

pub async fn lock_active_subject(
    db: &impl tokio_postgres::GenericClient,
    subject: &str,
) -> Result<bool> {
    let row = db.query_opt(
        "SELECT lifecycle_state='active' FROM watch_tower.subject WHERE id=$1 FOR SHARE",
        &[&subject],
    ).await?;
    Ok(row.is_some_and(|row| row.get(0)))
}

/// Persist a human adjudication only while both overlap candidates still have
/// the revisions that were reviewed. A correction naturally invalidates the
/// decision because timeline reads match both stored revisions.
pub async fn review_record_overlap(
    pool: &Pool,
    subject_id: &str,
    domain: &str,
    idempotency_key: &str,
    canonical_id: &str,
    canonical_revision: i64,
    candidate_id: &str,
    candidate_revision: i64,
    decision: &str,
    actor_identity: &str,
) -> Result<Value> {
    anyhow::ensure!(
        !subject_id.trim().is_empty()
            && !idempotency_key.trim().is_empty()
            && idempotency_key.len() <= 160
            && !canonical_id.trim().is_empty()
            && !candidate_id.trim().is_empty()
            && canonical_id != candidate_id
            && canonical_revision > 0
            && candidate_revision > 0
            && matches!(decision, "duplicate" | "distinct")
            && !actor_identity.trim().is_empty()
            && actor_identity.len() <= 255,
        "invalid overlap review"
    );
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    anyhow::ensure!(lock_active_subject(&*tx, subject_id).await?, "subject is unavailable");
    crate::timetable::goal_followups::lock_domain(&tx, subject_id, domain).await?;
    let source_allowed: bool = tx.query_one(
        "SELECT watch_tower.lock_record_source_inputs($1,$2,ARRAY[$3::text,$4::text])",
        &[&subject_id,&domain,&canonical_id,&candidate_id],
    ).await?.get(0);
    anyhow::ensure!(source_allowed, "overlap review is stale or the records are unavailable");
    let pair = tx
        .query_opt(
            "SELECT a.record_type
               FROM watch_tower.record a
               JOIN watch_tower.record b ON (b.subject_id,b.domain_id)=(a.subject_id,a.domain_id)
               JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(a.domain_id,a.record_type)
              WHERE a.subject_id=$1 AND a.domain_id=$6 AND a.id=$2 AND b.id=$3
                AND a.revision=$4 AND b.revision=$5
                AND a.deleted_at IS NULL AND b.deleted_at IS NULL
                AND a.erasure_requested_at IS NULL AND b.erasure_requested_at IS NULL
                AND watch_tower.record_source_access_allowed(a.subject_id,a.domain_id,a.id,a.payload)
                AND watch_tower.record_source_access_allowed(b.subject_id,b.domain_id,b.id,b.payload)
                AND watch_tower.record_overlap_candidate(a,b,t.deduplicate_interval,t.retention,true)
              FOR SHARE OF a,b",
            &[
                &subject_id,
                &canonical_id,
                &candidate_id,
                &canonical_revision,
                &candidate_revision,
                &domain,
            ],
        )
        .await?;
    let Some(pair) = pair else {
        anyhow::bail!("overlap review is stale or the records are unavailable");
    };
    let canonical_type: String = pair.get(0);
    let inserted = tx.execute(
        "INSERT INTO watch_tower.record_overlap_review
            (subject_id,idempotency_key,canonical_record_id,canonical_revision,candidate_record_id,candidate_revision,decision,actor_identity,domain_id)
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
         ON CONFLICT(subject_id,domain_id,idempotency_key) DO NOTHING",
        &[&subject_id,&idempotency_key,&canonical_id,&canonical_revision,&candidate_id,&candidate_revision,&decision,&actor_identity,&domain],
    ).await?;
    if inserted == 0 {
        let prior = tx
            .query_one(
                "SELECT canonical_record_id,canonical_revision,candidate_record_id,candidate_revision,decision,actor_identity
                   FROM watch_tower.record_overlap_review WHERE subject_id=$1 AND idempotency_key=$2 AND domain_id=$3",
                &[&subject_id,&idempotency_key,&domain],
            )
            .await?;
        anyhow::ensure!(
            prior.get::<_, String>(0) == canonical_id
                && prior.get::<_, i64>(1) == canonical_revision
                && prior.get::<_, String>(2) == candidate_id
                && prior.get::<_, i64>(3) == candidate_revision
                && prior.get::<_, String>(4) == decision
                && prior.get::<_, String>(5) == actor_identity,
            "overlap review idempotency key was reused for different input"
        );
    } else {
        crate::timetable::goal_followups::reconcile(
            &tx,subject_id,domain,crate::timetable::goal_followups::Change::Record(&canonical_type,None,None),
        ).await?;
    }
    tx.commit().await?;
    Ok(
        json!({"reviewed":true,"subject_id":subject_id,"idempotency_key":idempotency_key,"canonical_record_id":canonical_id,
        "canonical_revision":canonical_revision,"candidate_record_id":candidate_id,
        "candidate_revision":candidate_revision,"decision":decision,"actor_identity":actor_identity,
        "inserted":inserted==1}),
    )
}

/// Lock the selected grant through the caller's durable write and follow-up.
/// Operator revocation takes an exclusive lock on the same row.
pub async fn lock_domain_consent(
    tx: &tokio_postgres::Transaction<'_>,
    subject_id: &str,
    client_id: &str,
    domain: &str,
    scope: &str,
    expected_grant: Option<&str>,
) -> Result<(String, i64)> {
    let row = tx.query_opt(
        "SELECT c.grant_id,c.version,watch_tower.consent_is_active(c)
         FROM watch_tower.consent_grant c
         WHERE c.grant_id=(SELECT selected.grant_id
             FROM watch_tower.select_domain_consent($1,$2,$3,$4) selected)
         FOR SHARE OF c",
        &[&subject_id,&client_id,&domain,&scope],
    ).await?.context("consent is missing or was revoked")?;
    let grant: String = row.get(0);
    anyhow::ensure!(
        row.get::<_, bool>(2) && expected_grant.is_none_or(|id| id==grant),
        "consent changed or expired before persistence"
    );
    Ok((grant,row.get(1)))
}

pub async fn with_domain_write_consent<F, Fut>(
    pool: &Pool,
    subject_id: &str,
    client_id: &str,
    domain: &str,
    expected_grant: &str,
    apply: F,
) -> Result<Value>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Value>>,
{
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    anyhow::ensure!(lock_active_subject(&*tx,subject_id).await?, "subject is unavailable");
    lock_domain_consent(&tx,subject_id,client_id,domain,"records.write",Some(expected_grant)).await?;
    let result = apply().await?;
    tx.commit().await?;
    Ok(result)
}

#[cfg(test)]
pub async fn create_followup(
    pool: &Pool,
    request: &watch_tower_core::followups::FollowupRequest,
    domain: &str,
    assignees: &[String],
) -> Result<Value> {
    anyhow::ensure!(
        !assignees.is_empty() && assignees.iter().all(|assignee| !assignee.trim().is_empty()),
        "a follow-up requires at least one currently authorized assignee"
    );
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    anyhow::ensure!(
        lock_record_source_access(&tx,&request.subject_id,domain,&request.record_id).await?,
        "record source access was revoked"
    );
    let result = create_followup_in(&tx, request, domain, Some(assignees)).await?;
    tx.commit().await?;
    Ok(result)
}

pub async fn lock_record_source_access(
    tx: &tokio_postgres::Transaction<'_>, subject: &str, domain: &str, id: &str,
) -> Result<bool> {
    Ok(tx.query_one(
        "SELECT watch_tower.lock_record_source_access($1,$2,$3)",
        &[&subject,&domain,&id],
    ).await?.get(0))
}

pub async fn submit_record_followup(
    pool: &Pool,
    subject: &str,
    client_id: &str,
    write_grant: &str,
    args: &Value,
) -> Result<Value> {
    use watch_tower_core::followups::FollowupRequest;

    let domain = crate::timetable::domain_records::field(args, "domain_id")?;
    let role = crate::timetable::domain_records::field(args, "role")?;
    let request = FollowupRequest {
        idempotency_key: crate::timetable::domain_records::field(args, "idempotency_key")?.into(),
        subject_id: subject.into(),
        adapter_id: domain.into(),
        record_id: crate::timetable::domain_records::field(args, "record_id")?.into(),
        record_revision: args["record_revision"].as_i64().context("missing record_revision")?,
        reason_code: crate::timetable::domain_records::field(args, "reason_code")?.into(),
        urgency: crate::timetable::domain_records::field(args, "urgency")?.into(),
        role: role.into(),
    };
    anyhow::ensure!(request.is_valid() && request.reason_code!="goal_missed", "invalid follow-up request");
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    anyhow::ensure!(lock_active_subject(&*tx,subject).await?, "subject is unavailable");
    anyhow::ensure!(
        followup_role_registered(&*tx, domain, role).await?,
        "follow-up role is not registered for this domain"
    );
    let (read_grant, _) = lock_domain_consent(&tx,subject,client_id,domain,"records.read",None).await?;
    let (write_grant, _) = lock_domain_consent(&tx,subject,client_id,domain,"records.write",Some(write_grant)).await?;
    crate::timetable::goal_followups::lock_domain(&tx,subject,domain).await?;
    anyhow::ensure!(lock_record_source_access(&tx,subject,domain,&request.record_id).await?,
        "record source access was revoked");
    let active = tx.query_opt(
        "SELECT 1 FROM watch_tower.record r JOIN watch_tower.timetable_record_type t
           ON (t.id,t.domain_id)=(r.record_type,r.domain_id)
          WHERE (r.subject_id,r.domain_id,r.id,r.revision)=($1,$2,$3,$4)
            AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
            AND watch_tower.retention_allows(r.occurred_at,t.retention) FOR SHARE OF r",
        &[&subject,&domain,&request.record_id,&request.record_revision],
    ).await?.is_some();
    anyhow::ensure!(active, "current record revision is unavailable");
    let result = create_followup_in(&tx, &request, domain, None).await?;
    if result["idempotency_key"]==request.idempotency_key {
        tx.execute(
            "INSERT INTO watch_tower.record_followup(idempotency_key,client_id,read_grant,write_grant)
             VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
            &[&request.idempotency_key,&client_id,&read_grant,&write_grant],
        ).await?;
    }
    anyhow::ensure!(tx.query_one(
        "SELECT watch_tower.followup_invalid_reason($1) IS NULL",
        &[&result["idempotency_key"].as_str()],
    ).await?.get::<_,bool>(0), "follow-up key refers to an outdated request");
    tx.commit().await?;
    Ok(result)
}

pub(crate) async fn followup_role_registered(
    db: &impl tokio_postgres::GenericClient, domain: &str, role: &str,
) -> Result<bool> {
    Ok(db.query_one(
        "SELECT EXISTS (SELECT FROM watch_tower.followup_role WHERE (domain_id,role)=($1,$2))",
        &[&domain,&role],
    ).await?.get(0))
}

pub async fn create_followup_in(
    tx: &tokio_postgres::Transaction<'_>,
    request: &watch_tower_core::followups::FollowupRequest,
    domain: &str,
    assignees: Option<&[String]>,
) -> Result<Value> {
    let assign_pending = assignees.is_some();
    let assignees = serde_json::to_value(assignees.unwrap_or_default())?;
    let row = tx.query_opt(
        "SELECT id, idempotency_key, subject_id, adapter_id, record_id, record_revision, reason_code, role, urgency, assignees, dispatch_state, domain_id \
         FROM watch_tower.followup_request WHERE idempotency_key=$1 FOR UPDATE",
        &[&request.idempotency_key],
    ).await?;
    if let Some(row) = row {
        anyhow::ensure!(
            row.get::<_, String>(2) == request.subject_id
                && row.get::<_, String>(3) == request.adapter_id
                && row.get::<_, String>(4) == request.record_id
                && row.get::<_, i64>(5) == request.record_revision
                && row.get::<_, String>(6) == request.reason_code
                && row.get::<_, String>(7) == request.role
                && row.get::<_, String>(8) == request.urgency
                && row.get::<_, &str>(11) == domain,
            "idempotency key was reused for a different follow-up"
        );
        if assign_pending && row.get::<_, String>(10) == "pending" {
            tx.execute(
                "UPDATE watch_tower.followup_request SET assignees=$2 WHERE id=$1",
                &[&row.get::<_, i64>(0), &assignees],
            )
            .await?;
        }
    } else {
        tx.execute(
        "INSERT INTO watch_tower.followup_request \
         (idempotency_key, subject_id, adapter_id, record_id, record_revision, reason_code, role, urgency, assignees, domain_id) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT DO NOTHING",
        &[&request.idempotency_key, &request.subject_id, &request.adapter_id, &request.record_id,
          &request.record_revision, &request.reason_code, &request.role, &request.urgency, &assignees, &domain],
        ).await.context("creating generic Super Planet follow-up")?;
    }
    let row = tx.query_one(
        "SELECT id, idempotency_key, subject_id, adapter_id, record_id, record_revision, reason_code, role, urgency, assignees, dispatch_state, domain_id \
         FROM watch_tower.followup_request WHERE idempotency_key=$1 \
         UNION ALL SELECT id, idempotency_key, subject_id, adapter_id, record_id, record_revision, reason_code, role, urgency, assignees, dispatch_state, domain_id \
         FROM watch_tower.followup_request WHERE subject_id=$2 AND adapter_id=$3 AND record_id=$4 AND record_revision=$5 AND reason_code=$6 AND role=$7 AND urgency=$8 AND domain_id=$9 \
         LIMIT 1",
        &[&request.idempotency_key, &request.subject_id, &request.adapter_id, &request.record_id, &request.record_revision,
          &request.reason_code, &request.role, &request.urgency, &domain],
    ).await.context("reading idempotent Super Planet follow-up")?;
    anyhow::ensure!(
        row.get::<_, String>(2) == request.subject_id
            && row.get::<_, String>(3) == request.adapter_id
            && row.get::<_, String>(4) == request.record_id
            && row.get::<_, i64>(5) == request.record_revision
            && row.get::<_, String>(6) == request.reason_code
            && row.get::<_, String>(7) == request.role
            && row.get::<_, String>(8) == request.urgency
            && row.get::<_, &str>(11) == domain,
        "idempotency key was reused for a different follow-up"
    );
    Ok(serde_json::json!({
        "id": row.get::<_, i64>(0),
        "idempotency_key": row.get::<_, String>(1),
        "subject_id": row.get::<_, String>(2),
        "adapter_id": row.get::<_, String>(3),
        "record_id": row.get::<_, String>(4),
        "record_revision": row.get::<_, i64>(5),
        "reason_code": row.get::<_, String>(6),
        "role": row.get::<_, String>(7),
        "urgency": row.get::<_, String>(8),
        "assignees": row.get::<_, serde_json::Value>(9),
        "dispatch_state": row.get::<_, String>(10),
    }))
}

pub async fn refresh_claimed_followup_assignees(
    pool: &Pool,
    idempotency_key: &str,
    worker_id: &str,
    assignees: &[String],
) -> Result<bool> {
    let client = pool.get().await?;
    let value = serde_json::to_value(assignees)?;
    let updated = client.execute(
        "UPDATE watch_tower.followup_request SET assignees=$3, \
           dispatch_state=CASE WHEN jsonb_array_length($3)=0 THEN 'pending' ELSE dispatch_state END, \
           lease_owner=CASE WHEN jsonb_array_length($3)=0 THEN NULL ELSE lease_owner END, \
           lease_until=CASE WHEN jsonb_array_length($3)=0 THEN NULL ELSE lease_until END \
         WHERE idempotency_key=$1 AND lease_owner=$2 AND dispatch_state='dispatching' AND lease_until > now()
           AND watch_tower.followup_invalid_reason(idempotency_key) IS NULL",
        &[&idempotency_key, &worker_id, &value],
    ).await?;
    Ok(updated == 1)
}

pub async fn claim_followups(pool: &Pool, worker_id: &str, limit: i64) -> Result<Vec<Value>> {
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let rows = tx.query(
        "WITH picked AS (\
           SELECT id FROM watch_tower.followup_request \
           WHERE (dispatch_state = 'pending' OR (dispatch_state = 'dispatching' AND lease_until < now())) \
             AND watch_tower.followup_invalid_reason(idempotency_key) IS NULL \
           ORDER BY created_at, id LIMIT $1 FOR UPDATE SKIP LOCKED\
         ) UPDATE watch_tower.followup_request f \
           SET dispatch_state = 'dispatching', lease_owner = $2, lease_until = now() + interval '5 minutes' \
           FROM picked WHERE f.id = picked.id \
           RETURNING f.id, f.idempotency_key, f.subject_id, f.adapter_id, f.record_id, f.record_revision, f.reason_code, f.role, f.urgency, f.assignees, f.rule_decision_id, f.rule_id, f.rule_version, f.domain_id",
        &[&limit.clamp(1, 100), &worker_id],
    ).await?;
    let results = rows
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "id": row.get::<_, i64>(0),
                "idempotency_key": row.get::<_, String>(1),
                "subject_id": row.get::<_, String>(2),
                "adapter_id": row.get::<_, String>(3),
                "record_id": row.get::<_, String>(4),
                "record_revision": row.get::<_, i64>(5),
                "reason_code": row.get::<_, String>(6),
                "role": row.get::<_, String>(7),
                "urgency": row.get::<_, String>(8),
                "assignees": row.get::<_, serde_json::Value>(9),
                "rule_decision_id": row.get::<_, Option<String>>(10),
                "rule_id": row.get::<_, Option<String>>(11),
                "rule_version": row.get::<_, Option<String>>(12),
                "domain_id": row.get::<_, &str>(13),
            })
        })
        .collect();
    tx.commit().await?;
    Ok(results)
}

pub async fn bind_followup_workflow(
    pool: &Pool,
    idempotency_key: &str,
    worker_id: &str,
    workflow: &watch_tower_core::followups::WorkflowExecutionRef,
) -> Result<bool> {
    anyhow::ensure!(workflow.is_valid(), "invalid Workflow execution reference");
    anyhow::ensure!(
        workflow
            .workflow_id
            .as_deref()
            .is_some_and(|id| !id.trim().is_empty())
            && workflow.task_key == idempotency_key,
        "Workflow reference must identify this follow-up and a saved workflow"
    );
    let client = pool.get().await?;
    let updated = client.execute(
        "UPDATE watch_tower.followup_request SET dispatch_state='dispatched', lease_until=NULL, assigned_actor=$3, \
         workflow_id=$4, workflow_run_id=$5, task_key=$6, dispatched_at=now(), workflow_deadline_at=$7, workflow_deadline_alerted_at=NULL, \
         workflow_heartbeat_deadline_at=now()+(SELECT heartbeat_timeout FROM watch_tower.workflow_delivery_policy WHERE singleton),workflow_heartbeat_alerted_at=NULL \
         WHERE idempotency_key=$1 AND lease_owner=$2 AND dispatch_state='dispatching' AND lease_until > now()
           AND watch_tower.followup_invalid_reason(idempotency_key) IS NULL",
        &[&idempotency_key, &worker_id, &workflow.assignee_id, &workflow.workflow_id, &workflow.run_id, &workflow.task_key, &workflow.deadline_at],
    ).await?;
    Ok(updated == 1)
}

/// Refresh the liveness lease for a running AI Agent Workflow without changing
/// its user-response deadline or recording its response.
pub async fn heartbeat_followup_workflow(
    pool: &Pool,
    idempotency_key: &str,
    workflow_run_id: &str,
) -> Result<bool> {
    let client = pool.get().await?;
    Ok(client
        .execute(
            "UPDATE watch_tower.followup_request f
                SET workflow_heartbeat_deadline_at=now()+p.heartbeat_timeout,
                    workflow_heartbeat_alerted_at=NULL
               FROM watch_tower.workflow_delivery_policy p
              WHERE p.singleton AND f.idempotency_key=$1 AND f.workflow_run_id=$2
                AND f.dispatch_state='dispatched' AND f.workflow_finished_at IS NULL
                AND f.cancellation_requested_at IS NULL
                AND watch_tower.followup_invalid_reason(f.idempotency_key) IS NULL",
            &[&idempotency_key, &workflow_run_id],
        )
        .await?
        == 1)
}

/// Store only that OpenHuman observed a terminal Workflow run. The Workflow
/// remains the sole owner of the decision and deadline outcome.
pub async fn finish_followup_workflow(
    pool: &Pool,
    idempotency_key: &str,
    workflow_run_id: &str,
) -> Result<bool> {
    let client = pool.get().await?;
    let updated = client
        .execute(
            "UPDATE watch_tower.followup_request \
             SET dispatch_state='finished', workflow_finished_at=COALESCE(workflow_finished_at, now()) \
             WHERE idempotency_key=$1 AND workflow_run_id=$2 AND dispatch_state IN ('dispatched','finished')",
            &[&idempotency_key, &workflow_run_id],
        )
        .await?;
    Ok(updated == 1)
}

pub async fn acknowledge_followup_cancellation(
    pool: &Pool,
    idempotency_key: &str,
    workflow_run_id: Option<&str>,
    outcome: &str,
) -> Result<bool> {
    anyhow::ensure!(
        matches!(
            outcome,
            "cancelled"
                | "completed_without_effect"
                | "compensation_required"
                | "compensation_completed"
        ),
        "unsupported follow-up cancellation outcome"
    );
    let client = pool.get().await?;
    let updated = client.execute(
        "UPDATE watch_tower.followup_request
            SET cancellation_acknowledged_at=coalesce(cancellation_acknowledged_at,now()),
                cancellation_outcome=$3
          WHERE idempotency_key=$1 AND workflow_run_id IS NOT DISTINCT FROM $2
            AND dispatch_state='cancelled' AND cancellation_requested_at IS NOT NULL
            AND (cancellation_outcome IS NULL OR cancellation_outcome=$3
                 OR (cancellation_outcome='compensation_required' AND $3='compensation_completed'))",
        &[&idempotency_key,&workflow_run_id,&outcome],
    ).await?;
    Ok(updated == 1)
}

pub async fn monitor_followup_deadlines(pool: &Pool) -> Result<u64> {
    let client = pool.get().await?;
    client
        .query_one("SELECT watch_tower.cancel_invalid_goal_followups()", &[])
        .await?;
    client
        .query_one("SELECT watch_tower.cancel_invalid_state_followups()", &[])
        .await?;
    let deadlines = client
        .execute(
            "UPDATE watch_tower.followup_request
            SET workflow_deadline_alerted_at=now()
          WHERE dispatch_state='dispatched' AND workflow_finished_at IS NULL
            AND workflow_deadline_at <= now() AND workflow_deadline_alerted_at IS NULL",
            &[],
        )
        .await?;
    let heartbeats = client
        .execute(
            "UPDATE watch_tower.followup_request
            SET workflow_heartbeat_alerted_at=now()
          WHERE dispatch_state='dispatched' AND workflow_finished_at IS NULL
            AND workflow_heartbeat_deadline_at <= now()
            AND workflow_heartbeat_alerted_at IS NULL
            AND cancellation_requested_at IS NULL",
            &[],
        )
        .await?;
    Ok(deadlines + heartbeats)
}

fn alert_cursor<T: serde::de::DeserializeOwned>(args: &Value, name: &str) -> Result<Option<T>> {
    let Some(value) = args.get(name) else { return Ok(None) };
    let cursor = value.as_str().filter(|cursor| cursor.len() <= 4096).context("invalid alert cursor")?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(cursor).context("invalid alert cursor")?;
    Ok(Some(serde_json::from_slice(&bytes).context("invalid alert cursor")?))
}

fn encode_alert_cursor(value: &Value) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
}

fn incident_groups(workflows: &[Value], processing: &[Value]) -> Vec<Value> {
    use std::collections::BTreeMap;

    struct Group<'a> {
        first: DateTime<Utc>,
        last: DateTime<Utc>,
        keys: Vec<&'a str>,
    }
    let mut groups = BTreeMap::<_, Group<'_>>::new();
    for (item, workflow) in workflows.iter().map(|item| (item,true))
        .chain(processing.iter().map(|item| (item,false))) {
        let optional = |field: &str| item[field].as_str().filter(|value| !value.is_empty());
        let (stage, kind, cause, key, time) = if workflow {
            let cause = optional("incident_cause").unwrap_or("dispatch_pending");
            let date_field = match cause {
                "cancellation_pending" => "cancellation_requested_at",
                "heartbeat_overdue" => "workflow_heartbeat_deadline_at",
                "completion_overdue" => "workflow_deadline_at",
                _ => "created_at",
            };
            ("workflow",optional("role"),cause,optional("idempotency_key"),optional(date_field))
        } else {
            (optional("stage").unwrap_or("unknown"),optional("source_id").or_else(|| optional("kind"))
                .or_else(|| optional("rule_id")),
                optional("last_error_code").or_else(|| optional("failure_reason")).or_else(|| optional("status")).unwrap_or("unknown"),
                optional("work_key"),optional("alert_at"))
        };
        let (Some(key),Some(time)) = (key,time.and_then(|value| value.parse::<DateTime<Utc>>().ok()))
            else { continue };
        let group = groups.entry((stage,optional("domain_id"),kind,cause))
            .or_insert_with(|| Group {first:time,last:time,keys:Vec::new()});
        group.first = group.first.min(time);
        group.last = group.last.max(time);
        group.keys.push(key);
    }
    groups.into_iter().map(|((stage,domain,kind,cause),group)| {
        let scope = serde_json::json!([stage,domain,kind,cause]);
        serde_json::json!({"group_key":encode_alert_cursor(&scope),
            "stage":stage,"domain_id":domain,"source_or_kind":kind,"cause":cause,
            "count":group.keys.len(),"first_alert_at":group.first,"last_alert_at":group.last,
            "item_keys":group.keys})
    }).collect()
}

pub async fn list_followup_delivery_alerts(pool: &Pool, args: &Value) -> Result<Value> {
    let (workflow_time, workflow_id) = alert_cursor::<(DateTime<Utc>,i64)>(args,"workflow_cursor")?
        .map_or((None,None), |(time,id)| (Some(time),Some(id)));
    let (time, stage, key) = alert_cursor::<(DateTime<Utc>,String,String)>(args,"processing_cursor")?
        .map_or((None,None,None), |(time,stage,key)| (Some(time),Some(stage),Some(key)));
    let client = pool.get().await?;
    let rows = client.query(
        "SELECT idempotency_key,subject_id,record_id,record_revision,role,urgency,dispatch_state,
                workflow_id,workflow_run_id,workflow_deadline_at,workflow_deadline_alerted_at,created_at,
                superseded_by_revision,cancellation_requested_at,cancellation_acknowledged_at,cancellation_outcome,
                cancellation_reason,workflow_heartbeat_deadline_at,workflow_heartbeat_alerted_at,
                rule_decision_id,rule_id,rule_version,coalesce(workflow_deadline_at,created_at),id,domain_id,
                watch_tower.followup_cancellation_pending(cancellation_requested_at,cancellation_acknowledged_at,cancellation_outcome),
                dispatch_state='dispatched' AND workflow_finished_at IS NULL AND workflow_heartbeat_deadline_at<=now(),
                dispatch_state='dispatched' AND workflow_finished_at IS NULL AND workflow_deadline_at<=now()
           FROM watch_tower.followup_request
          WHERE ((dispatch_state='pending' AND created_at < now()-interval '5 minutes')
             OR (dispatch_state='dispatched' AND workflow_finished_at IS NULL
                 AND workflow_deadline_at <= now())
             OR (dispatch_state='dispatched' AND workflow_finished_at IS NULL
                 AND workflow_heartbeat_deadline_at <= now())
             OR watch_tower.followup_cancellation_pending(
                   cancellation_requested_at,cancellation_acknowledged_at,cancellation_outcome))
            AND ($1::timestamptz IS NULL OR (coalesce(workflow_deadline_at,created_at),id)>($1,$2))
          ORDER BY coalesce(workflow_deadline_at,created_at),id LIMIT 201",
        &[&workflow_time,&workflow_id],
    ).await?;
    let workflow_next_cursor = (rows.len()>200).then(|| {
        let row = &rows[199];
        encode_alert_cursor(&json!([row.get::<_,DateTime<Utc>>(22),row.get::<_,i64>(23)]))
    });
    let alerts: Vec<Value> = rows.iter().take(200).map(|row| serde_json::json!({
        "idempotency_key":row.get::<_,String>(0),"subject_id":row.get::<_,String>(1),
        "record_id":row.get::<_,String>(2),"record_revision":row.get::<_,i64>(3),
        "role":row.get::<_,String>(4),"urgency":row.get::<_,String>(5),
        "dispatch_state":row.get::<_,String>(6),"workflow_id":row.get::<_,Option<String>>(7),
        "workflow_run_id":row.get::<_,Option<String>>(8),
        "workflow_deadline_at":row.get::<_,Option<DateTime<Utc>>>(9),
        "alerted_at":row.get::<_,Option<DateTime<Utc>>>(10),"created_at":row.get::<_,DateTime<Utc>>(11),
        "superseded_by_revision":row.get::<_,Option<i64>>(12),
        "cancellation_requested_at":row.get::<_,Option<DateTime<Utc>>>(13),
        "cancellation_acknowledged_at":row.get::<_,Option<DateTime<Utc>>>(14),
        "cancellation_outcome":row.get::<_,Option<String>>(15),
        "cancellation_reason":row.get::<_,Option<String>>(16),
        "workflow_heartbeat_deadline_at":row.get::<_,Option<DateTime<Utc>>>(17),
        "workflow_heartbeat_alerted_at":row.get::<_,Option<DateTime<Utc>>>(18),
        "rule_decision_id":row.get::<_,Option<String>>(19),
        "rule_id":row.get::<_,Option<String>>(20),
        "rule_version":row.get::<_,Option<String>>(21),
        "domain_id":row.get::<_,String>(24),
        "incident_cause":if row.get::<_,Option<bool>>(25)==Some(true) {"cancellation_pending"}
            else if row.get::<_,Option<bool>>(26)==Some(true) {"heartbeat_overdue"}
            else if row.get::<_,Option<bool>>(27)==Some(true) {"completion_overdue"} else {"dispatch_pending"}
    })).collect();
    let row = client.query_one(
        "WITH evaluation AS MATERIALIZED (
            SELECT id AS queue_id,subject_id,record_id,record_revision,rule_id,rule_version,
                   status,attempts,last_error_code,failure_reason,created_at,domain_id,
                   CASE status WHEN 'failed' THEN coalesce(completed_at,created_at)
                               WHEN 'claimed' THEN lease_until
                               ELSE created_at+interval '5 minutes' END AS alert_at
              FROM watch_tower.rule_evaluation_queue
             WHERE status='failed' OR (status='pending' AND created_at<now()-interval '5 minutes')
                 OR (status='claimed' AND lease_until<=now())
         ), legacy_evaluation AS (
            SELECT * FROM evaluation ORDER BY created_at,queue_id LIMIT 201
         ), rule_processing AS (
            SELECT alert_at, 'evaluation' AS stage, queue_id::text AS work_key, to_jsonb(e) AS details
              FROM evaluation e
            UNION ALL
            SELECT f.failed_at,'state_application',jsonb_build_array(f.subject_id,f.domain_id,f.record_id,f.revision)::text,
                   jsonb_build_object('subject_id',f.subject_id,'domain_id',f.domain_id,'record_id',f.record_id,
                       'record_revision',f.revision,'status','failed','attempts',f.attempts,
                       'failure_reason',f.reason_code,'last_error_code',f.last_error_code,
                       'sqlstate',f.sqlstate,'created_at',f.failed_at,'alert_at',f.failed_at)
              FROM watch_tower.record_rule_failure f
            UNION ALL
            SELECT timing.alert_at,'result_delivery',jsonb_build_array(w.decision_id,w.consumer_id)::text,
                   jsonb_build_object('subject_id',d.subject_id,'domain_id',d.domain_id,'record_id',d.record_id,
                       'record_revision',d.record_revision,'rule_id',d.rule_id,'rule_version',d.rule_version,
                       'decision_id',w.decision_id,'consumer_id',w.consumer_id,'status',w.status,
                       'attempts',w.attempts,'last_error_code',w.last_error_code,'failure_reason',w.failure_reason,
                       'created_at',d.evaluated_at,
                       'available_at',w.available_at,'alert_at',timing.alert_at)
              FROM watch_tower.rule_result_delivery w
              JOIN watch_tower.rule_decision_result d USING(decision_id)
              CROSS JOIN LATERAL (
                  SELECT CASE WHEN w.status='failed' THEN coalesce(w.failed_at,d.evaluated_at)
                              ELSE d.evaluated_at+interval '5 minutes' END AS alert_at
              ) timing
             WHERE w.status='failed' OR (w.status IN ('waiting','retry')
                   AND d.evaluated_at<now()-interval '5 minutes')
         ), bounded_rules AS (
            SELECT * FROM rule_processing ORDER BY alert_at,stage,work_key LIMIT 201
         ), processing AS (
            SELECT * FROM rule_processing
            UNION ALL
            SELECT f.failed_at,'event_storage',jsonb_build_array(f.stream_sequence,extract(epoch from f.published_at))::text,
                   jsonb_build_object('subject_id',f.subject_id,'domain_id',f.domain_id,'kind',f.kind,
                       'stream_sequence',f.stream_sequence,'published_at',f.published_at,
                       'status','failed','attempts',f.attempts,'last_error_code',f.reason_code,
                       'sqlstate',f.sqlstate,'created_at',f.failed_at,'alert_at',f.failed_at)
              FROM watch_tower.ingest_event_failure f
         ), bounded AS (
            SELECT * FROM processing
             WHERE $1::timestamptz IS NULL OR (alert_at,stage,work_key)>($1,$2,$3)
             ORDER BY alert_at,stage,work_key LIMIT 201
         )
         SELECT coalesce((SELECT jsonb_agg(to_jsonb(e) ORDER BY created_at,queue_id)
               FROM (SELECT * FROM legacy_evaluation ORDER BY created_at,queue_id LIMIT 200) e),'[]') AS evaluation,
                (SELECT count(*)>200 FROM legacy_evaluation),
                coalesce((SELECT jsonb_agg(details||jsonb_build_object('stage',stage)
                       ORDER BY alert_at,stage,work_key)
                 FROM (SELECT * FROM bounded_rules ORDER BY alert_at,stage,work_key LIMIT 200) work),'[]'),
                (SELECT count(*)>200 FROM bounded_rules),
                coalesce((SELECT jsonb_agg(details||jsonb_build_object('stage',stage,'work_key',work_key)
                           ORDER BY alert_at,stage,work_key)
                 FROM (SELECT * FROM bounded ORDER BY alert_at,stage,work_key LIMIT 200) work),'[]'),
                (SELECT count(*)>200 FROM bounded),
                CASE WHEN (SELECT count(*)>200 FROM bounded) THEN
                    (SELECT jsonb_build_array(alert_at,stage,work_key)
                       FROM bounded ORDER BY alert_at,stage,work_key OFFSET 199 LIMIT 1)
                END",
        &[&time,&stage,&key],
    ).await?;
    let processing_next_cursor = row.get::<_,Option<Value>>(6).as_ref().map(encode_alert_cursor);
    let processing: Vec<Value> = serde_json::from_value(row.get(4))?;
    let incident_groups = incident_groups(&alerts,&processing);
    Ok(serde_json::json!({
        "alerts":alerts,"truncated":workflow_next_cursor.is_some(),"workflow_next_cursor":workflow_next_cursor,
        "rule_evaluation_alerts":row.get::<_,Value>(0),"rule_evaluations_truncated":row.get::<_,bool>(1),
        "rule_processing_alerts":row.get::<_,Value>(2),"rule_processing_truncated":row.get::<_,bool>(3),
        "processing_alerts":processing,"processing_truncated":row.get::<_,bool>(5),
        "processing_next_cursor":processing_next_cursor,
        "incident_groups":incident_groups,"incident_group_scope":"returned_pages"
    }))
}

pub type AccountBindings = std::collections::BTreeMap<String, String>;

pub struct ResolvedSubject {
    pub subject_id: String,
    pub bindings: AccountBindings,
}

impl ResolvedSubject {
    #[cfg(test)]
    pub fn external_binding(&self, binding_type: &str) -> Option<&str> {
        self.bindings.get(binding_type).map(String::as_str)
    }
}

pub async fn resolve_identity(
    pool: &Pool,
    identity: &ExternalIdentity,
) -> Result<Option<ResolvedSubject>> {
    let client = pool.get().await?;
    let row = client
        .query_opt(
            "SELECT l.subject_id,watch_tower.identity_account_bindings(
                  l.subject_id,l.issuer,l.client_id,l.external_subject
             ) FROM watch_tower.identity_link l \
         JOIN watch_tower.subject s ON s.id=l.subject_id \
         WHERE l.issuer = $1 AND l.client_id = $2 AND l.external_subject = $3 \
           AND l.revoked_at IS NULL AND s.lifecycle_state='active'",
            &[&identity.issuer, &identity.client_id, &identity.subject],
        )
        .await?;
    row.map(|row| Ok(ResolvedSubject {
        subject_id: row.get(0),
        bindings: serde_json::from_value(row.get(1))?,
    })).transpose()
}

pub async fn subject_linked_accounts(
    db: &impl tokio_postgres::GenericClient,
    subject_id: &str,
    binding_types: &[String],
) -> Result<std::collections::HashMap<String, String>> {
    let rows = db
        .query(
            "SELECT issuer,external_subject,external_id FROM watch_tower.active_identity_accounts
             WHERE subject_id=$1 AND binding_type=ANY($2::text[])
             ORDER BY array_position($2::text[],binding_type) DESC,client_id",
            &[&subject_id,&binding_types],
        )
        .await?;
    let mut users = std::collections::HashMap::new();
    for row in rows {
        let issuer: String = row.get(0);
        let external_subject: String = row.get(1);
        let account_id: String = row.get(2);
        let key = fga_user_key(&issuer, &external_subject);
        users.insert(key, account_id);
    }
    Ok(users)
}

pub fn fga_user_key(issuer: &str, external_subject: &str) -> String {
    let digest = ring::digest::digest(
        &ring::digest::SHA256,
        format!("{issuer}\0{external_subject}").as_bytes(),
    );
    format!(
        "user:oidc_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest.as_ref())
    )
}

pub async fn current_domain_consent(
    pool: &Pool,
    subject_id: &str,
    client_id: &str,
    domain: &str,
    scope: &str,
) -> Result<Option<(ConsentGrant, bool)>> {
    let client = pool.get().await?;
    let row = client
        .query_opt(
            "SELECT c.grant_id,c.version,extract(epoch FROM c.expires_at)::bigint,
                    extract(epoch FROM c.revoked_at)::bigint,c.scope,watch_tower.consent_is_active(c)
             FROM watch_tower.select_domain_consent($1,$2,$3,$4) c",
            &[&subject_id,&client_id,&domain,&scope],
        )
        .await?;
    Ok(row.map(|row| {
        let expires_at: Option<i64> = row.get(2);
        let revoked_at: Option<i64> = row.get(3);
        (ConsentGrant {
            grant_id: row.get(0),
            subject_id: subject_id.to_owned(),
            client_id: client_id.to_owned(),
            scope: row.get(4),
            version: row.get(1),
            expires_at_unix: expires_at,
            revoked_at_unix: revoked_at,
        },row.get(5))
    }))
}

pub async fn begin_audit(pool: &Pool, event: &AuditEvent, client_id: &str) -> Result<i64> {
    let client = pool
        .get()
        .await
        .context("acquiring Super Planet audit connection")?;
    let row = client.query_one(
        "INSERT INTO watch_tower.mcp_audit \
         (client_id, operation, tool_name, actor_id, subject_id, authorization_allowed, consent_version) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
        &[&client_id, &event.operation, &event.resource_id, &event.actor_id,
          &event.subject_id, &event.allowed, &event.consent_version],
    ).await.context("writing Super Planet MCP audit start")?;
    Ok(row.get(0))
}

pub async fn finish_audit(pool: &Pool, id: i64, succeeded: bool) -> Result<()> {
    let client = pool
        .get()
        .await
        .context("acquiring Super Planet audit connection")?;
    let outcome = if succeeded { "succeeded" } else { "failed" };
    client
        .execute(
            "UPDATE watch_tower.mcp_audit SET finished_at = now(), outcome = $2 WHERE id = $1",
            &[&id, &outcome],
        )
        .await
        .context("writing Super Planet MCP audit outcome")?;
    Ok(())
}

#[cfg(test)]
pub(crate) const TEST_OWNER_BINDING: &str = "health.fitness.owner";

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn schema_verification_rejects_missing_objects_and_modified_checksums() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let pool = connect(fixture.url()).await?;
        let mut db = pool.get().await?;
        watch_tower_core::database::verify_database(&mut db).await?;

        db.batch_execute("DROP INDEX watch_tower.record_file_variant_expiry")
            .await?;
        let error = watch_tower_core::database::verify_database(&mut db)
            .await
            .expect_err("verify-only mode must detect a missing index");
        assert!(error.to_string().contains("record-file-transfers verification failed"), "{error:#}");

        db.execute(
            "UPDATE watch_tower.schema_change_ledger SET sql_sha256=repeat('0',64)
             WHERE id='20261204-record-file-transfers'",
            &[],
        ).await?;
        let error = watch_tower_core::database::initialize_database(&mut db)
            .await
            .expect_err("apply mode must reject a modified checksum");
        assert!(error.to_string().contains("record-file-transfers SQL checksum changed"), "{error:#}");
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn concurrent_instances_bootstrap_the_same_schema() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let (pool, _, _) = tokio::try_join!(
            connect(&url),
            connect(&url),
            connect(&url),
        )?;
        let db = pool.get().await?;
        let shared: bool = db.query_one(
            "SELECT to_regclass('watch_tower.record') IS NOT NULL
                AND to_regclass('watch_tower.record_revision') IS NOT NULL
                AND to_regclass('watch_tower.personal_health_record') IS NULL
                AND to_regclass('watch_tower.personal_health_record_revision') IS NULL
                AND to_regclass('watch_tower.domain_record') IS NULL
                AND to_regclass('watch_tower.domain_record_revision') IS NULL
                AND to_regclass('watch_tower.source_connection') IS NOT NULL
                AND to_regclass('watch_tower.series_source_connection') IS NULL
                AND (SELECT count(*) FROM pg_class WHERE oid IN
                    ('watch_tower.record'::regclass, 'watch_tower.record_revision'::regclass)
                    AND relkind='r') = 2
                AND to_regclass('watch_tower_connectors.nutrition_daily_state') IS NULL
                AND to_regclass('watch_tower_connectors.state_outbox') IS NULL
                AND to_regnamespace('avatar_hsm') IS NULL
                AND to_regclass('watch_tower_connectors.state_current') IS NULL
                AND to_regclass('watch_tower_connectors.state_event') IS NULL
                AND to_regclass('watch_tower_connectors.state_snapshot') IS NULL
                AND to_regclass('watch_tower_connectors.acute_decision') IS NULL
                AND to_regclass('watch_tower_connectors.health_outbox') IS NULL
                AND NOT EXISTS (SELECT FROM watch_tower.plan_source_adapter
                                WHERE id IN ('fitness_training_plan_v1','connector_schedule_v1'))
                AND to_regclass('watch_tower.domain_authorization_resource') IS NULL
                AND to_regnamespace('fitness') IS NULL
                AND NOT EXISTS (SELECT FROM watch_tower.subject_erasure_schema WHERE schema_name='fitness')
                AND NOT EXISTS (SELECT FROM watch_tower.subject_erasure_record_owner WHERE binding_type='health.fitness.owner')
                AND NOT EXISTS (SELECT FROM watch_tower.identity_binding_policy
                                WHERE binding_type IN ('openhuman.account','openhuman.assignee'))
                AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='watch_tower.rule_release'::regclass
                                AND attname='decision_model' AND NOT attisdropped)
                AND NOT EXISTS (SELECT FROM watch_tower.timetable_goal_rule)
                AND NOT EXISTS (SELECT FROM watch_tower.timetable_record_type)
                AND NOT EXISTS (SELECT FROM watch_tower.ingest_type)
                AND NOT EXISTS (SELECT FROM watch_tower.series_profile)
                AND NOT EXISTS (SELECT FROM watch_tower.state_machine_definition)
                AND NOT EXISTS (SELECT FROM watch_tower.followup_role)
                AND NOT EXISTS (SELECT FROM watch_tower.record_disposal_subscription)
                AND to_regclass('watch_tower.habit') IS NULL
                AND EXISTS (SELECT FROM watch_tower.schema_migration WHERE version=200)
                AND to_regclass('watch_tower.etl_run') IS NULL
                AND to_regclass('watch_tower.record_receipt') IS NULL
                AND to_regprocedure('watch_tower.delete_record_receipts()') IS NULL
                AND to_regnamespace('watch_tower_connectors') IS NULL
                AND to_regnamespace('avatar_catalog') IS NULL
                AND NOT EXISTS (SELECT FROM watch_tower.subject_erasure_schema WHERE schema_name <> 'watch_tower')
                AND to_regclass('watch_tower.clinical_record') IS NULL
                AND to_regclass('watch_tower.clinical_patient_binding') IS NULL
                AND to_regclass('watch_tower_fhir.clinical_patient_binding') IS NULL
                AND to_regclass('watch_tower.clinical_connector_outbox') IS NULL
                AND to_regnamespace('watch_tower_fhir') IS NULL
                AND to_regprocedure('watch_tower.sync_clinical_patient_binding()') IS NULL
                AND NOT EXISTS (SELECT FROM watch_tower.subject)
                AND to_regclass('watch_tower_connectors.product') IS NULL
                AND to_regclass('watch_tower_connectors.dur_coverage') IS NULL
                AND to_regclass('watch_tower_connectors.dur_pair') IS NULL
                AND to_regclass('watch_tower_connectors.regimen') IS NULL",
            &[],
        ).await?.get(0);
        assert!(shared);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in WATCH_TOWER_TEST_DATABASE_URL"]
    async fn record_items_journal_and_disposal_use_the_same_domain_scope() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("WATCH_TOWER_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = connect(&url).await?;
        let db = pool.get().await?;
        db.batch_execute(r#"
            INSERT INTO watch_tower.subject(id,timezone) VALUES ('synthetic-mvp','UTC');
            INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema)
            VALUES ('library.note','library','{"type":"object"}'),
                   ('study.note','study','{"type":"object"}');
            INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at,payload)
            VALUES ('synthetic-mvp','library','shared-record','library.note',now(),'{"owner":"library-owner"}'),
                   ('synthetic-mvp','study','shared-record','study.note',now(),'{}');
            INSERT INTO watch_tower.timetable_record_item(id,subject_id,domain_id,record_id,position,item_type,payload)
            VALUES ('library-item','synthetic-mvp','library','shared-record',1,'detail','{"pages":3}'),
                   ('study-item','synthetic-mvp','study','shared-record',1,'detail','{"minutes":8}');
            UPDATE watch_tower.timetable_record_item SET revision=2,payload='{"pages":4}'
            WHERE id='library-item';
        "#).await?;
        let claimed = db.query(
            "SELECT event_id,revision,fact FROM watch_tower.claim_record_item_changes('library','detail','worker-1',10)
             ORDER BY revision", &[],
        ).await?;
        assert_eq!(claimed.len(),2);
        assert_eq!(claimed[1].get::<_,Value>(2),json!({"pages":4}));
        let event_id: &str = claimed[1].get(0);
        assert!(event_id.starts_with("record-item:"));
        db.query_one(
            "SELECT watch_tower.finish_record_item_change('study','detail',$1,'worker-1',true,NULL)", &[&event_id],
        ).await?;
        assert!(db.query_one(
            "SELECT applied_at IS NULL FROM watch_tower.record_item_outbox WHERE event_id=$1", &[&event_id],
        ).await?.get::<_,bool>(0));
        db.query_one(
            "SELECT watch_tower.finish_record_item_change('library','detail',$1,'worker-1',true,NULL)", &[&event_id],
        ).await?;
        assert!(db.query_one(
            "SELECT applied_at IS NOT NULL FROM watch_tower.record_item_outbox WHERE event_id=$1", &[&event_id],
        ).await?.get::<_,bool>(0));
        db.execute(
            "UPDATE watch_tower.timetable_record_type SET record_change_policy=$1
             WHERE (domain_id,id)=('library','library.note')",
            &[&json!({"owner_field":"owner","owner_binding_type":"library.owner","preserve_payload":true,"align_interval":true,
                "item_type":"detail"})],
        ).await?;
        db.batch_execute(r#"
            CREATE TABLE public.fixture_record_projection (
                domain_id text NOT NULL,
                record_id text NOT NULL,
                input jsonb NOT NULL,
                PRIMARY KEY(domain_id,record_id)
            );
            CREATE TABLE public.fixture_disposal_blocked (locked boolean);
            CREATE FUNCTION public.fixture_project(input jsonb) RETURNS jsonb LANGUAGE sql AS $$
                INSERT INTO public.fixture_record_projection VALUES (input->>'domain_id',input->>'record_id',input)
                RETURNING 'null'::jsonb;
            $$;
            CREATE FUNCTION public.fixture_capture(input jsonb) RETURNS jsonb LANGUAGE sql STABLE AS $$
                SELECT to_jsonb(r) FROM watch_tower.record r
                WHERE (r.subject_id,r.domain_id,r.id)=
                      (input->>'subject_id',input->>'domain_id',input->>'record_id');
            $$;
            CREATE FUNCTION public.fixture_redact(p_input jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS(SELECT FROM public.fixture_disposal_blocked) THEN
                    RAISE EXCEPTION 'fixture redaction blocked';
                END IF;
                IF p_input#>>'{captured,revision}' IS DISTINCT FROM '2'
                   OR p_input#>>'{captured,domain_id}' IS DISTINCT FROM p_input->>'domain_id'
                   OR EXISTS(SELECT FROM watch_tower.record r
                        WHERE (r.subject_id,r.domain_id,r.id)=
                              (p_input->>'subject_id',p_input->>'domain_id',p_input->>'record_id'))
                THEN RAISE EXCEPTION 'fixture disposal phases were out of order'; END IF;
                DELETE FROM public.fixture_record_projection
                WHERE (domain_id,record_id)=(p_input->>'domain_id',p_input->>'record_id');
                RETURN to_jsonb(FOUND);
            END $$;
            INSERT INTO watch_tower.record_lifecycle_consumer(id,journal_handler,capture_handler,redact_handler)
            VALUES ('fixture','public.fixture_project(jsonb)','public.fixture_capture(jsonb)','public.fixture_redact(jsonb)');
            INSERT INTO watch_tower.record_disposal_subscription(consumer,domain_filter,record_type_filter)
            VALUES ('fixture','library','library.note'),('fixture','study','library.note');
            INSERT INTO watch_tower.record_journal_subscription(domain_id,record_type,operation,consumer)
            VALUES ('library','library.note','corrected','fixture');
            INSERT INTO public.fixture_record_projection VALUES ('study','shared-record','{}');
        "#).await?;
        let corrected_at = DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
        let change = json!({"domain_id":"library","record_type":"library.note","operation":"update_record",
            "id":"shared-record","expected_revision":1,"occurred_at":corrected_at,"payload":{}});
        assert!(crate::ingest::write_registered_record(&pool,"synthetic-mvp","fixture:caller",
            &change,&AccountBindings::from([("other.owner".into(),"library-owner".into())])).await.is_err());
        let changed = crate::ingest::write_registered_record(&pool,"synthetic-mvp","fixture:caller",
            &change,&AccountBindings::from([("library.owner".into(),"library-owner".into())])).await?;
        assert_eq!(changed["revision"],2);
        let projected: Value = db.query_one(
            "SELECT input FROM public.fixture_record_projection
             WHERE (domain_id,record_id)=('library','shared-record')",&[],
        ).await?.get(0);
        assert_eq!(projected["actor_id"],"fixture:caller");
        assert_eq!(projected["revision"],2);
        assert!(db.query_one(
            "SELECT EXISTS(
                SELECT FROM watch_tower.record r JOIN watch_tower.timetable_record_item i
                  ON (i.subject_id,i.domain_id,i.record_id)=(r.subject_id,r.domain_id,r.id)
                WHERE (r.subject_id,r.domain_id,r.id)=('synthetic-mvp','library','shared-record')
                  AND r.revision=2 AND r.started_at=$1 AND r.ended_at=$1 AND i.revision=3
             ) AND EXISTS (
                SELECT FROM watch_tower.record_revision e
                WHERE (e.subject_id,e.domain_id,e.record_id,e.revision)=('synthetic-mvp','library','shared-record',2)
                  AND e.actor_id='fixture:caller' AND e.operation='corrected'
             ) AND EXISTS (SELECT FROM watch_tower.timetable_record_item WHERE id='study-item' AND revision=1)",
            &[&corrected_at],
        ).await?.get::<_,bool>(0));
        let mut cleanup = pool.get().await?;
        db.execute("INSERT INTO public.fixture_disposal_blocked VALUES (true)",&[]).await?;
        let failing = cleanup.transaction().await?;
        assert!(crate::record_disposal::finish(
            &failing,"synthetic-mvp","library","shared-record",
        ).await.is_err());
        failing.rollback().await?;
        assert!(db.query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.record WHERE domain_id='library' AND id='shared-record')
                AND EXISTS(SELECT FROM watch_tower.record_journal_delivery WHERE domain_id='library' AND record_id='shared-record')
                AND EXISTS(SELECT FROM public.fixture_record_projection WHERE domain_id='library')",&[],
        ).await?.get::<_,bool>(0));
        db.execute("DELETE FROM public.fixture_disposal_blocked",&[]).await?;
        let tx = cleanup.transaction().await?;
        let disposed = crate::record_disposal::finish(
            &tx,"synthetic-mvp","library","shared-record",
        )
            .await?.context("expected the library record to be disposed")?;
        assert_eq!(disposed,std::collections::BTreeSet::from(["fixture".to_owned()]));
        tx.commit().await?;
        assert!(db.query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.record_journal_delivery WHERE domain_id='library' AND record_id='shared-record')
                AND NOT EXISTS(SELECT FROM public.fixture_record_projection WHERE domain_id='library')
                AND EXISTS(SELECT FROM public.fixture_record_projection WHERE domain_id='study' AND record_id='shared-record')",
            &[],
        ).await?.get::<_,bool>(0));
        let item_events = db.query(
            "SELECT domain_id,item_id FROM watch_tower.record_item_outbox WHERE record_id='shared-record'", &[],
        ).await?;
        assert_eq!(item_events.len(),1);
        assert_eq!(item_events[0].get::<_,&str>(0),"study");
        assert_eq!(item_events[0].get::<_,&str>(1),"study-item");
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires an isolated PostgreSQL database in WATCH_TOWER_TEST_DATABASE_URL"]
    async fn followup_replay_is_idempotent_and_new_record_revision_can_route_again() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("WATCH_TOWER_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = connect(&url).await?;
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let subject_id = format!("followup-test-{suffix}");
        let client = pool.get().await?;
        client.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject_id]).await?;
        client.execute(
            "INSERT INTO watch_tower.followup_role(domain_id,role) VALUES ('library','reviewer'),('archive','reviewer')", &[],
        ).await?;
        let request = |revision: i64, key: String| watch_tower_core::followups::FollowupRequest {
            idempotency_key: key,
            subject_id: subject_id.clone(),
            adapter_id: "scanner".into(),
            record_id: "scan-1".into(),
            record_revision: revision,
            reason_code: "needs_review".into(),
            role: "reviewer".into(),
            urgency: "soon".into(),
        };
        let assignees = ["openhuman-user-1".to_owned()];
        let first = create_followup(
            &pool,
            &request(1, format!("followup-{suffix}-r1")),
            "library",
            &assignees,
        )
        .await?;
        let replay = create_followup(
            &pool,
            &request(1, format!("followup-{suffix}-r1")),
            "library",
            &assignees,
        )
        .await?;
        let later_revision = create_followup(
            &pool,
            &request(2, format!("followup-{suffix}-r2")),
            "library",
            &assignees,
        )
        .await?;
        assert_eq!(first["id"], replay["id"]);
        assert_ne!(first["id"], later_revision["id"]);
        assert_eq!(replay["record_revision"], 1);
        assert_eq!(later_revision["record_revision"], 2);
        let independent = create_followup(
            &pool,
            &request(1,format!("followup-{suffix}-sibling")),
            "archive",
            &assignees,
        ).await?;
        assert_ne!(first["id"], independent["id"]);
        let conflicting = create_followup(
            &pool,
            &request(1,format!("followup-{suffix}-r1")),
            "archive",
            &assignees,
        ).await;
        assert!(conflicting.is_err());
        let claimed = claim_followups(&pool,"scope-test-worker",10).await?;
        assert!(claimed.iter().any(|item| item["id"]==first["id"]
            && item["domain_id"]=="library" && item["adapter_id"]=="scanner"));
        assert!(claimed.iter().any(|item| item["id"]==independent["id"]
            && item["domain_id"]=="archive" && item["adapter_id"]=="scanner"));
        pool.get()
            .await?
            .execute(
                "DELETE FROM watch_tower.followup_request WHERE subject_id=$1",
                &[&subject_id],
            )
            .await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires an isolated PostgreSQL database in WATCH_TOWER_TEST_DATABASE_URL"]
    async fn revoked_write_consent_blocks_the_owner_write_before_persistence() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("WATCH_TOWER_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = connect(&url).await?;
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let subject_id = format!("consent-test-{suffix}");
        let client_id = format!("client-{suffix}");
        let global_grant = format!("grant-{suffix}");
        let domain_grant = format!("domain-grant-{suffix}");
        let client = pool.get().await?;
        client.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject_id]).await?;
        client
            .execute(
                "INSERT INTO watch_tower.consent_grant
                 (grant_id,subject_id,client_id,scope,version,granted_by_identity)
                 VALUES ($1,$2,$3,'records.write',1,'owner:test'),($4,$2,$3,'library.write',1,'owner:test')",
                &[&global_grant, &subject_id, &client_id, &domain_grant],
            )
            .await?;
        let allowed = with_domain_write_consent(&pool, &subject_id, &client_id, "library", &domain_grant, || async {
            Ok(serde_json::json!({"saved":true}))
        })
        .await?;
        assert_eq!(allowed["saved"], true);
        client
            .execute(
                "UPDATE watch_tower.consent_grant SET revoked_at=now()
                 WHERE subject_id=$1 AND client_id=$2 AND scope='library.write'",
                &[&subject_id, &client_id],
            )
            .await?;
        let owner_write_called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let called = owner_write_called.clone();
        let (selected, active) = current_domain_consent(&pool, &subject_id, &client_id, "library", "records.write")
            .await?.context("missing revoked domain grant")?;
        assert_eq!(selected.grant_id, domain_grant);
        assert!(!active);
        let persisted: bool = client.query_one(
            "SELECT active FROM watch_tower.domain_grant($1,$2,'library','records.write')",
            &[&subject_id,&client_id],
        ).await?.get(0);
        assert!(!persisted);
        let denied = with_domain_write_consent(&pool, &subject_id, &client_id, "library", &global_grant, || async move {
            called.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(serde_json::json!({"saved":true}))
        })
        .await;
        assert!(denied.is_err());
        assert!(!owner_write_called.load(std::sync::atomic::Ordering::SeqCst));
        let (sibling, active) = current_domain_consent(&pool, &subject_id, &client_id, "study", "records.write")
            .await?.context("missing inherited grant")?;
        assert_eq!(sibling.grant_id,global_grant);
        assert!(active);
        client
            .execute(
                "DELETE FROM watch_tower.consent_grant WHERE subject_id=$1 AND client_id=$2",
                &[&subject_id, &client_id],
            )
            .await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires an isolated PostgreSQL database in WATCH_TOWER_TEST_DATABASE_URL"]
    async fn consent_revocation_waits_for_an_inflight_owner_write() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("WATCH_TOWER_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = connect(&url).await?;
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let subject_id = format!("consent-race-test-{suffix}");
        let client_id = format!("client-{suffix}");
        let grant = format!("grant-{suffix}");
        let client = pool.get().await?;
        client.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')", &[&subject_id]).await?;
        client
            .execute(
                "INSERT INTO watch_tower.consent_grant
                 (grant_id,subject_id,client_id,scope,version,granted_by_identity)
                 VALUES ($1,$2,$3,'study.write',1,'owner:test')",
                &[&grant, &subject_id, &client_id],
            )
            .await?;

        let (write_started_tx, write_started_rx) = tokio::sync::oneshot::channel();
        let (release_write_tx, release_write_rx) = tokio::sync::oneshot::channel();
        let write_pool = pool.clone();
        let write_subject = subject_id.clone();
        let write_client = client_id.clone();
        let write = tokio::spawn(async move {
            with_domain_write_consent(
                &write_pool,
                &write_subject,
                &write_client,
                "study",
                &grant,
                || async move {
                    let _ = write_started_tx.send(());
                    release_write_rx
                        .await
                        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                    Ok(serde_json::json!({"saved":true}))
                },
            )
            .await
        });
        write_started_rx.await?;

        let mut revoke_client = pool.get().await?;
        let revocation = revoke_client.transaction().await?;
        revocation.batch_execute("SET LOCAL lock_timeout='200ms'").await?;
        let revoke = "UPDATE watch_tower.consent_grant SET revoked_at=now()
                     WHERE subject_id=$1 AND client_id=$2 AND scope='study.write'";
        let blocked = revocation.execute(revoke, &[&subject_id,&client_id]).await
            .expect_err("the production write must lock the selected consent row");
        assert_eq!(blocked.code(),Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE));
        revocation.rollback().await?;
        release_write_tx
            .send(())
            .map_err(|_| anyhow::anyhow!("consent race test failed to release write"))?;
        assert_eq!(write.await??["saved"], true);
        assert_eq!(revoke_client.execute(revoke,&[&subject_id,&client_id]).await?,1);
        client
            .execute(
                "DELETE FROM watch_tower.consent_grant WHERE subject_id=$1 AND client_id=$2",
                &[&subject_id, &client_id],
            )
            .await?;
        Ok(())
    }
}
