use std::{env, time::Duration};

use crate::store;
use anyhow::{bail, ensure, Context, Result};
use ring::digest::{digest, SHA256};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProvisionRequest {
    operation_id: String,
    issuer: String,
    client_id: String,
    external_subject: String,
    subject_id: String,
    fitness_owner_id: String,
    timezone: String,
    #[serde(default)]
    openhuman_user_id: Option<String>,
    #[serde(default)]
    consent_scopes: Vec<String>,
    granted_by_identity: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeConsentRequest {
    issuer: String,
    client_id: String,
    external_subject: String,
    scope: String,
    actor_identity: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeIdentityRequest {
    issuer: String,
    client_id: String,
    external_subject: String,
    actor_identity: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleChangeRequest {
    issuer: String,
    client_id: String,
    external_subject: String,
    role: String,
    actor_identity: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ErasePersonalRecordRequest {
    subject_id: String,
    record_id: String,
    actor_identity: String,
    confirmation: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EraseSubjectRequest {
    subject_id: String,
    actor_identity: String,
    confirmation: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ErasureManifestRequest {
    format: String,
    subject_hashes: Vec<String>,
    #[serde(default)]
    record_hashes: Vec<String>,
    actor_identity: String,
    confirmation: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordSourcePriorityRequest {
    source_prefix: String,
    priority: i32,
    actor_identity: String,
}

pub async fn run_from_stdin(command: &str) -> Result<()> {
    let mut input = Vec::new();
    let mut stdin = std::io::stdin();
    std::io::Read::read_to_end(&mut stdin, &mut input)
        .context("reading operator provisioning JSON from stdin")?;
    let database_url = env::var("AVATAR_HSM_DATABASE_URL")
        .context("set AVATAR_HSM_DATABASE_URL to the Watch Tower PostgreSQL database")?;
    let result = match command {
        "provision-person" => {
            let request: ProvisionRequest = serde_json::from_slice(&input)
                .context("operator provisioning input must be one JSON object")?;
            provision(&database_url, request).await?
        }
        "revoke-consent" => {
            let request: RevokeConsentRequest = serde_json::from_slice(&input)
                .context("consent revocation input must be one JSON object")?;
            revoke_consent(&database_url, request).await?
        }
        "revoke-identity" => {
            let request: RevokeIdentityRequest = serde_json::from_slice(&input)
                .context("identity revocation input must be one JSON object")?;
            revoke_identity(&database_url, request).await?
        }
        "grant-role" | "revoke-role" => {
            let request: RoleChangeRequest =
                serde_json::from_slice(&input).context("role input must be one JSON object")?;
            change_role(&database_url, request, command == "grant-role").await?
        }
        "erase-personal-record" => {
            let request: ErasePersonalRecordRequest = serde_json::from_slice(&input)
                .context("record erasure input must be one JSON object")?;
            erase_personal_record(&database_url, request).await?
        }
        "erase-subject" => {
            let request: EraseSubjectRequest = serde_json::from_slice(&input)
                .context("subject erasure input must be one JSON object")?;
            erase_subject(&database_url, request).await?
        }
        "export-erasure-manifest" => export_erasure_manifest(&database_url).await?,
        "reapply-erasure-manifest" => {
            let request: ErasureManifestRequest = serde_json::from_slice(&input)
                .context("erasure manifest input must be one JSON object")?;
            reapply_erasure_manifest(&database_url, request).await?
        }
        "stage-rule" => crate::rules::stage(&database_url, &input).await?,
        "publish-rule" => crate::rules::publish(&database_url, &input).await?,
        "simulate-rule" => crate::rules::simulate(&database_url, &input).await?,
        "replay-rule-decision" => crate::rules::replay(&database_url, &input).await?,
        "set-record-source-priority" => {
            let request: RecordSourcePriorityRequest = serde_json::from_slice(&input)
                .context("record source priority input must be one JSON object")?;
            set_record_source_priority(&database_url, request).await?
        }
        _ => bail!("unknown operator provisioning command"),
    };
    println!("{}", serde_json::to_string(&result)?);
    Ok(())
}

async fn set_record_source_priority(
    database_url: &str,
    request: RecordSourcePriorityRequest,
) -> Result<Value> {
    ensure!(
        (1..=64).contains(&request.source_prefix.len())
            && request.source_prefix.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'_' | b'-' | b'.')
            })
            && (-1000..=1000).contains(&request.priority)
            && valid_token(&request.actor_identity, 255),
        "source priority requires a lowercase source prefix, priority from -1000 to 1000, and actor identity"
    );
    let pool = store::connect(database_url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    tx.query_one("SELECT pg_advisory_xact_lock(17842, 22)", &[])
        .await?;
    let previous: Option<i32> = tx
        .query_opt(
            "SELECT priority FROM watch_tower.record_source_priority WHERE source_prefix=$1 FOR UPDATE",
            &[&request.source_prefix],
        )
        .await?
        .map(|row| row.get(0));
    if previous == Some(request.priority) {
        tx.commit().await?;
        return Ok(
            json!({"source_prefix":request.source_prefix,"priority":request.priority,"changed":false}),
        );
    }
    tx.execute(
        "INSERT INTO watch_tower.record_source_priority(source_prefix,priority,updated_at)
         VALUES($1,$2,now())
         ON CONFLICT(source_prefix) DO UPDATE SET priority=EXCLUDED.priority,updated_at=now()",
        &[&request.source_prefix, &request.priority],
    )
    .await?;
    tx.execute(
        "INSERT INTO watch_tower.record_source_priority_audit(source_prefix,previous_priority,new_priority,actor_identity)
         VALUES($1,$2,$3,$4)",
        &[
            &request.source_prefix,
            &previous,
            &request.priority,
            &request.actor_identity,
        ],
    )
    .await?;
    tx.commit().await?;
    Ok(
        json!({"source_prefix":request.source_prefix,"previous_priority":previous,"priority":request.priority,"changed":true}),
    )
}

async fn export_erasure_manifest(database_url: &str) -> Result<Value> {
    let _hsm_pool = avatar_hsm::store::connect(database_url).await?;
    let pool = store::connect(database_url).await?;
    let client = pool.get().await?;
    let rows = client
        .query(
            "SELECT subject_hash FROM avatar_hsm.erased_subject ORDER BY erased_at,subject_hash",
            &[],
        )
        .await?;
    let subject_hashes: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    let record_rows=client.query("SELECT record_hash FROM watch_tower.erased_personal_record ORDER BY erased_at,record_hash",&[]).await?;
    let record_hashes: Vec<String> = record_rows.iter().map(|row| row.get(0)).collect();
    Ok(
        json!({"format":"health-watch-tower-erasure-manifest-v1","subject_hashes":subject_hashes,"record_hashes":record_hashes}),
    )
}

async fn reapply_erasure_manifest(
    database_url: &str,
    request: ErasureManifestRequest,
) -> Result<Value> {
    ensure!(
        valid_token(&request.actor_identity, 255)
            && request.format == "health-watch-tower-erasure-manifest-v1"
            && request.confirmation == "REAPPLY ERASURE MANIFEST"
            && request.subject_hashes.len() <= 10_000
            && request.subject_hashes.iter().all(|hash| {
                hash.len() == 64
                    && hash
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            }),
        "manifest reapplication requires valid hashes, operator identity, and exact confirmation"
    );
    ensure!(
        request.record_hashes.len() <= 100_000
            && request.record_hashes.iter().all(|hash| {
                hash.len() == 64
                    && hash
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            }),
        "manifest reapplication requires valid hashes, operator identity, and exact confirmation"
    );
    let _hsm_pool = avatar_hsm::store::connect(database_url).await?;
    let pool = store::connect(database_url).await?;
    let mut results = Vec::with_capacity(request.subject_hashes.len());
    for subject_hash in request
        .subject_hashes
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
    {
        let mut db = pool.get().await?;
        let tx = db.transaction().await?;
        tx.query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
            &[&format!("subject-lifecycle:{subject_hash}")],
        )
        .await?;
        let subject_id: Option<String> = tx
            .query_opt(
                "SELECT id FROM avatar_hsm.subject
                  WHERE encode(sha256(convert_to(id,'UTF8')),'hex')=$1 FOR UPDATE",
                &[subject_hash],
            )
            .await?
            .map(|row| row.get(0));
        if let Some(subject_id) = subject_id {
            let held: bool = tx
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM watch_tower.record_retention_hold
                      WHERE subject_id=$1 AND released_at IS NULL
                        AND (expires_at IS NULL OR expires_at>now()))",
                    &[&subject_id],
                )
                .await?
                .get(0);
            ensure!(
                !held,
                "erasure manifest entry is blocked by an active retention hold"
            );
            tx.execute(
                "UPDATE avatar_hsm.subject SET lifecycle_state='erasing'
                  WHERE id=$1 AND lifecycle_state='active'",
                &[&subject_id],
            )
            .await?;
            tx.execute(
                "INSERT INTO avatar_hsm.erased_subject(subject_hash) VALUES($1) ON CONFLICT DO NOTHING",
                &[subject_hash],
            )
            .await?;
            tx.commit().await?;
            let erased = erase_subject(
                database_url,
                EraseSubjectRequest {
                    confirmation: format!("ERASE SUBJECT/{subject_id}"),
                    subject_id,
                    actor_identity: request.actor_identity.clone(),
                },
            )
            .await?;
            results.push(json!({
                "subject_hash":subject_hash,
                "erased":erased["erased"],
                "awaiting_workflow_cancellation":erased["awaiting_workflow_cancellation"],
                "pending_workflows":erased["pending_workflows"],
            }));
        } else {
            tx.execute(
                "INSERT INTO avatar_hsm.erased_subject(subject_hash) VALUES($1) ON CONFLICT DO NOTHING",
                &[subject_hash],
            )
            .await?;
            tx.execute(
                "INSERT INTO watch_tower.mcp_audit
                    (client_id,operation,tool_name,outcome,finished_at,actor_id,subject_id,authorization_allowed)
                 VALUES('operator','privacy_erasure','reapply-erasure-manifest','succeeded',now(),$1,NULL,true)",
                &[&request.actor_identity],
            )
            .await?;
            tx.commit().await?;
            results.push(json!({"subject_hash":subject_hash,"erased":true,"already_absent":true}));
        }
    }
    for record_hash in request
        .record_hashes
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
    {
        let client = pool.get().await?;
        let row=client.query_opt(
            "SELECT subject_id,id FROM watch_tower.personal_health_record WHERE encode(sha256(convert_to(format('personal-record:%s:%s%s',octet_length(subject_id),subject_id,id),'UTF8')),'hex')=$1",
            &[record_hash],
        ).await?;
        if let Some(row) = row {
            let subject_id: String = row.get(0);
            let record_id: String = row.get(1);
            let erased = erase_personal_record(
                database_url,
                ErasePersonalRecordRequest {
                    subject_id: subject_id.clone(),
                    record_id: record_id.clone(),
                    actor_identity: request.actor_identity.clone(),
                    confirmation: format!("ERASE {subject_id}/{record_id}"),
                },
            )
            .await?;
            results.push(json!({"record_hash":record_hash,"erased":erased["erased"],
                "awaiting_workflow_cancellation":erased["awaiting_workflow_cancellation"],
                "pending_workflows":erased["pending_workflows"]}));
        } else {
            let client = pool.get().await?;
            client.execute(
                "INSERT INTO watch_tower.erased_personal_record(record_hash) VALUES($1) ON CONFLICT(record_hash) DO NOTHING",
                &[record_hash],
            ).await?;
            results.push(json!({"record_hash":record_hash,"erased":true,"already_absent":true}));
        }
    }
    Ok(json!({"reapplied":results.len(),"results":results}))
}

async fn erase_personal_record(
    database_url: &str,
    request: ErasePersonalRecordRequest,
) -> Result<serde_json::Value> {
    ensure!(
        valid_token(&request.subject_id, 255)
            && valid_token(&request.record_id, 255)
            && valid_token(&request.actor_identity, 255)
            && request.confirmation
                == format!("ERASE {}/{}", request.subject_id, request.record_id),
        "record erasure requires valid identifiers and exact ERASE subject/record confirmation"
    );
    let pool = store::connect(database_url).await?;
    let _hsm_pool = avatar_hsm::store::connect(database_url).await?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let record = tx
        .query_opt(
            "SELECT record_type,source FROM watch_tower.personal_health_record
          WHERE subject_id=$1 AND id=$2 FOR UPDATE",
            &[&request.subject_id, &request.record_id],
        )
        .await?;
    let Some(record) = record else {
        let record_hash = personal_record_hash(&request.subject_id, &request.record_id);
        let erased:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM watch_tower.erased_personal_record WHERE record_hash=$1)",&[&record_hash]).await?.get(0);
        if erased {
            tx.commit().await?;
            return Ok(json!({"erased":true,"already_absent":true,"record_hash":record_hash}));
        }
        bail!("personal health record does not exist");
    };
    let record_type: String = record.get(0);
    let source: String = record.get(1);
    ensure!(
        matches!(
            record_type.as_str(),
            "exercise" | "meal" | "medication" | "sleep" | "water" | "strength"
        )
            && !source.contains(':') && source != "fhir",
        "this command only erases common personal records; use the source owner's erasure workflow for wearable and FHIR data"
    );
    let held: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM watch_tower.record_retention_hold
          WHERE subject_id=$1 AND record_id=$2 AND released_at IS NULL
            AND (expires_at IS NULL OR expires_at>now()))",
            &[&request.subject_id, &request.record_id],
        )
        .await?
        .get(0);
    ensure!(!held, "record has an active documented retention hold");
    let erased_record_hash = personal_record_hash(&request.subject_id, &request.record_id);
    tx.execute(
        "INSERT INTO watch_tower.erased_personal_record(record_hash,subject_hash) VALUES($1,$2) ON CONFLICT(record_hash) DO NOTHING",
        &[&erased_record_hash,&subject_hash(&request.subject_id)],
    ).await?;
    tx.execute(
        "UPDATE watch_tower.personal_health_record
            SET erasure_requested_at=COALESCE(erasure_requested_at,now()),updated_at=now()
          WHERE subject_id=$1 AND id=$2 AND deleted_at IS NULL",
        &[&request.subject_id, &request.record_id],
    )
    .await?;
    tx.execute(
        "UPDATE watch_tower.rule_evaluation_queue
            SET status='superseded',lease_until=NULL,completed_at=now()
          WHERE subject_id=$1 AND record_id=$2 AND status IN ('pending','claimed')",
        &[&request.subject_id, &request.record_id],
    )
    .await?;

    // Stop and scrub any external Workflow before deleting its source record.
    // Return the same explicit wait state used by subject erasure so an
    // operator can poll alerts, obtain cancellation/compensation ACKs, then
    // retry this idempotent command.
    tx.execute(
        "UPDATE watch_tower.followup_request
            SET superseded_by_revision=record_revision+1,cancellation_reason='record_erased',
                cancellation_requested_at=COALESCE(cancellation_requested_at,now()),
                cancellation_acknowledged_at=CASE WHEN dispatch_state='pending'
                    THEN COALESCE(cancellation_acknowledged_at,now()) ELSE cancellation_acknowledged_at END,
                cancellation_outcome=CASE WHEN dispatch_state='pending'
                    THEN COALESCE(cancellation_outcome,'cancelled') ELSE cancellation_outcome END,
                dispatch_state=CASE WHEN dispatch_state IN ('pending','dispatching','dispatched','finished') THEN 'cancelled' ELSE dispatch_state END,
                lease_owner=NULL,lease_until=NULL
          WHERE subject_id=$1 AND record_id=$2 AND dispatch_state IN ('pending','dispatching','dispatched','finished')",
        &[&request.subject_id,&request.record_id],
    ).await?;
    let pending_cancellations:i64=tx.query_one(
        "SELECT count(*) FROM watch_tower.followup_request WHERE subject_id=$1 AND record_id=$2 AND cancellation_requested_at IS NOT NULL AND (cancellation_acknowledged_at IS NULL OR cancellation_outcome='compensation_required')",
        &[&request.subject_id,&request.record_id],
    ).await?.get(0);
    if pending_cancellations > 0 {
        tx.execute(
            "INSERT INTO watch_tower.mcp_audit(client_id,operation,tool_name,outcome,finished_at,actor_id,subject_id,authorization_allowed) VALUES('operator','privacy_erasure','erase-personal-record','started',now(),$1,$2,true)",
            &[&request.actor_identity,&request.subject_id],
        ).await?;
        tx.commit().await?;
        return Ok(json!({"erased":false,"awaiting_workflow_cancellation":true,
            "pending_workflows":pending_cancellations,
            "message":"Poll get_followup_delivery_alerts, stop or scrub each AI Agent Workflow, acknowledge cancellation or complete required compensation, then rerun erase-personal-record."}));
    }

    tx.execute(
        "INSERT INTO avatar_hsm.state_current(subject_id) VALUES($1) ON CONFLICT DO NOTHING",
        &[&request.subject_id],
    )
    .await?;
    tx.query_one(
        "SELECT sequence FROM avatar_hsm.state_current WHERE subject_id=$1 FOR UPDATE",
        &[&request.subject_id],
    )
    .await?;

    tx.execute(
        "UPDATE avatar_hsm.state_event
            SET payload=jsonb_build_object('record_type','redacted','revision',
                coalesce((payload->>'revision')::bigint,1),'deleted',true,'fact','{}'::jsonb)
          WHERE subject_id=$1 AND source_ref=$2",
        &[
            &request.subject_id,
            &format!("health-record:{}", request.record_id),
        ],
    )
    .await?;
    tx.execute(
        "WITH redacted AS (
            UPDATE avatar_hsm.state_event
               SET event_type='rule_decision_redacted',
                   event_id='privacy-erased:'||gen_random_uuid()::text,
                   actor_id='service:privacy-erasure',occurred_at=now(),
                   source_ref='privacy-erased:'||gen_random_uuid()::text,
                   correlation_id=NULL,causation_id=NULL,consent_version=NULL,
                   payload=jsonb_build_object('redacted',true)
             WHERE subject_id=$1 AND event_type='rule_decision_recorded'
               AND payload->>'input_record_ref'=$2
             RETURNING subject_id,sequence,event_id
         )
         UPDATE avatar_hsm.state_outbox o
            SET event_id=r.event_id,delivered_at=COALESCE(o.delivered_at,now()),
                lease_owner=NULL,lease_until=NULL
           FROM redacted r
          WHERE o.subject_id=r.subject_id AND o.sequence=r.sequence",
        &[
            &request.subject_id,
            &format!("health-record:{}", request.record_id),
        ],
    )
    .await?;
    tx.execute(
        "UPDATE avatar_hsm.state_outbox o
            SET delivered_at=COALESCE(o.delivered_at,now()),lease_owner=NULL,lease_until=NULL
           FROM avatar_hsm.state_event e
          WHERE e.subject_id=$1 AND e.source_ref=$2 AND o.subject_id=e.subject_id
            AND o.event_id=e.event_id",
        &[
            &request.subject_id,
            &format!("health-record:{}", request.record_id),
        ],
    )
    .await?;
    tx.execute(
        "WITH redacted AS (
            UPDATE avatar_hsm.state_event
               SET event_type=CASE event_type
                       WHEN 'personal_health_record_changed' THEN 'personal_health_record_redacted'
                       WHEN 'confirmed_diary_fact_recorded' THEN 'diary_entry_redacted'
                       WHEN 'completed_sleep_session_recorded' THEN 'sleep_session_redacted'
                       WHEN 'fitness_record_changed' THEN 'fitness_record_redacted'
                       ELSE 'personal_health_record_redacted'
                   END,
                   event_id='privacy-erased:'||gen_random_uuid()::text,
                   actor_id='service:privacy-erasure',occurred_at=now(),
                   source_ref='privacy-erased:'||gen_random_uuid()::text,
                   correlation_id=NULL,causation_id=NULL,consent_version=NULL,rule_version=NULL,
                   payload=jsonb_build_object('redacted',true)
             WHERE subject_id=$1 AND (
                    source_ref IN ($2,$3,$4)
                    OR payload->>'workout_id'=$5
             )
             RETURNING subject_id,sequence,event_id
         )
         UPDATE avatar_hsm.state_outbox o
            SET event_id=r.event_id,delivered_at=COALESCE(o.delivered_at,now()),
                lease_owner=NULL,lease_until=NULL
           FROM redacted r
          WHERE o.subject_id=r.subject_id AND o.sequence=r.sequence",
        &[
            &request.subject_id,
            &format!("health-record:{}", request.record_id),
            &format!("diary-entry:{}", request.record_id),
            &format!("sleep-session:{}", request.record_id),
            &request.record_id,
        ],
    )
    .await?;
    tx.execute(
        "DELETE FROM watch_tower.rule_evaluation_queue WHERE subject_id=$1 AND record_id=$2",
        &[&request.subject_id, &request.record_id],
    )
    .await?;
    tx.execute(
        "DELETE FROM watch_tower.rule_decision_result WHERE subject_id=$1 AND record_id=$2",
        &[&request.subject_id, &request.record_id],
    )
    .await?;
    tx.execute(
        "DELETE FROM avatar_hsm.state_snapshot WHERE subject_id=$1",
        &[&request.subject_id],
    )
    .await?;
    tx.execute(
        "UPDATE watch_tower.followup_request
            SET record_id='privacy-erased:'||gen_random_uuid()::text,assignees='[]'::jsonb,
                rule_decision_id=NULL,rule_id=NULL,rule_version=NULL,
                superseded_by_revision=record_revision+1,cancellation_reason='record_erased',
                cancellation_requested_at=COALESCE(cancellation_requested_at,now()),
                cancellation_acknowledged_at=CASE WHEN dispatch_state='pending'
                    THEN COALESCE(cancellation_acknowledged_at,now()) ELSE cancellation_acknowledged_at END,
                cancellation_outcome=CASE WHEN dispatch_state='pending'
                    THEN COALESCE(cancellation_outcome,'cancelled') ELSE cancellation_outcome END,
                dispatch_state=CASE WHEN dispatch_state IN ('pending','dispatching','dispatched','finished') THEN 'cancelled' ELSE dispatch_state END,
                lease_owner=NULL,lease_until=NULL
          WHERE subject_id=$1 AND record_id=$2",
        &[&request.subject_id, &request.record_id],
    )
    .await?;
    let deleted = tx
        .execute(
            "DELETE FROM watch_tower.personal_health_record WHERE subject_id=$1 AND id=$2",
            &[&request.subject_id, &request.record_id],
        )
        .await?;
    ensure!(
        deleted == 1,
        "personal health record disappeared during erasure"
    );
    avatar_hsm::state_machine::replay(&tx, &request.subject_id).await?;
    tx.execute(
        "INSERT INTO watch_tower.mcp_audit
            (client_id,operation,tool_name,outcome,finished_at,actor_id,subject_id,authorization_allowed)
         VALUES('operator','privacy_erasure','erase-personal-record','succeeded',now(),$1,$2,true)",
        &[&request.actor_identity,&request.subject_id],
    ).await?;
    tx.commit().await?;
    Ok(
        json!({"erased":true,"subject_id":request.subject_id,"record_type":record_type,
        "record_hash":erased_record_hash,"hsm_replayed":true,"history":"source record and revision snapshots removed; HSM record facts redacted"}),
    )
}

#[derive(Clone)]
struct EraseTable {
    schema: String,
    table: String,
    has_subject_id: bool,
    has_owner_id: bool,
}

async fn erase_subject(
    database_url: &str,
    request: EraseSubjectRequest,
) -> Result<serde_json::Value> {
    ensure!(
        valid_token(&request.subject_id, 255)
            && valid_token(&request.actor_identity, 255)
            && request.confirmation == format!("ERASE SUBJECT/{}", request.subject_id),
        "subject erasure requires valid identifiers and exact ERASE SUBJECT/<subject_id> confirmation"
    );
    let api_url = reqwest::Url::parse(&env::var("OPENFGA_API_URL").context("set OPENFGA_API_URL")?)
        .context("OPENFGA_API_URL must be an absolute URL")?;
    let host = api_url.host_str().unwrap_or_default();
    let private_http =
        api_url.scheme() == "http" && matches!(host, "localhost" | "127.0.0.1" | "::1" | "openfga");
    ensure!(
        api_url.scheme() == "https" || private_http,
        "OpenFGA API URL must use HTTPS, loopback, or the private Compose service name"
    );
    ensure!(
        api_url.username().is_empty() && api_url.password().is_none(),
        "OpenFGA API URL must not embed credentials"
    );
    let store_id = env::var("OPENFGA_STORE_ID").context("set OPENFGA_STORE_ID")?;
    let model_id =
        env::var("OPENFGA_AUTHORIZATION_MODEL_ID").context("set OPENFGA_AUTHORIZATION_MODEL_ID")?;
    ensure!(
        valid_openfga_id(&store_id) && valid_openfga_id(&model_id),
        "invalid OpenFGA store or model ID"
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()?;
    let api_token = env::var("OPENFGA_API_TOKEN")
        .ok()
        .filter(|value| !value.trim().is_empty());

    let pool = store::connect(database_url).await?;
    let _hsm_pool = avatar_hsm::store::connect(database_url).await?;
    let mut db = pool.get().await?;
    let audit_id: i64 = db
        .query_one(
            "INSERT INTO watch_tower.mcp_audit
         (client_id,operation,tool_name,outcome,actor_id,subject_id,authorization_allowed)
         VALUES('operator','privacy_erasure','erase-subject','started',$1,$2,true) RETURNING id",
            &[&request.actor_identity, &request.subject_id],
        )
        .await?
        .get(0);
    let result = erase_subject_transaction(
        &mut db,
        &request,
        &http,
        &api_url,
        &store_id,
        &model_id,
        api_token.as_deref(),
    )
    .await;
    let (outcome, result_value) = match result {
        Ok(value) => ("succeeded", Ok(value)),
        Err(error) => ("failed", Err(error)),
    };
    let audit_result = db
        .execute(
            "UPDATE watch_tower.mcp_audit SET outcome=$2,finished_at=now(),subject_id=NULL,
           actor_id=CASE WHEN $2='succeeded' THEN 'service:privacy-erasure' ELSE actor_id END
         WHERE id=$1 AND outcome='started'",
            &[&audit_id, &outcome],
        )
        .await?;
    ensure!(
        audit_result == 1,
        "subject erasure audit record was not finalized"
    );
    result_value
}

async fn erase_subject_transaction(
    db: &mut tokio_postgres::Client,
    request: &EraseSubjectRequest,
    http: &reqwest::Client,
    api_url: &reqwest::Url,
    store_id: &str,
    model_id: &str,
    api_token: Option<&str>,
) -> Result<serde_json::Value> {
    let tx = db.transaction().await?;
    let subject_hash = subject_hash(&request.subject_id);
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
        &[&format!("subject-lifecycle:{subject_hash}")],
    )
    .await?;
    let subject = tx
        .query_opt(
            "SELECT lifecycle_state FROM avatar_hsm.subject WHERE id=$1 FOR UPDATE",
            &[&request.subject_id],
        )
        .await?
        .context("subject does not exist in the Watch Tower identity store")?;
    let lifecycle_state: String = subject.get(0);
    ensure!(
        lifecycle_state == "active" || lifecycle_state == "erasing",
        "subject is not eligible for erasure"
    );
    let held: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM watch_tower.record_retention_hold
          WHERE subject_id=$1 AND released_at IS NULL
            AND (expires_at IS NULL OR expires_at>now()))",
            &[&request.subject_id],
        )
        .await?
        .get(0);
    ensure!(
        !held,
        "subject erasure is blocked by an active record retention hold"
    );
    tx.execute(
        "UPDATE avatar_hsm.subject SET lifecycle_state='erasing' WHERE id=$1 AND lifecycle_state='active'",
        &[&request.subject_id],
    )
    .await?;
    tx.execute(
        "INSERT INTO avatar_hsm.erased_subject(subject_hash) VALUES($1) ON CONFLICT DO NOTHING",
        &[&subject_hash],
    )
    .await?;
    // Persist the tombstone before calling OpenFGA. Failures remain retryable,
    // while concurrent provisioning can no longer recreate the erased identity.
    tx.commit().await?;
    let tx = db.transaction().await?;

    let links = tx
        .query(
            "SELECT issuer,external_subject,fitness_owner_id FROM watch_tower.identity_link
          WHERE subject_id=$1 FOR UPDATE",
            &[&request.subject_id],
        )
        .await?;
    let mut fga_users = Vec::new();
    let mut fitness_owners = Vec::new();
    for row in &links {
        let issuer: String = row.get(0);
        let external_subject: String = row.get(1);
        fga_users.push(store::fga_user_key(&issuer, &external_subject));
        let owner: String = row.get(2);
        if !fitness_owners.contains(&owner) {
            fitness_owners.push(owner);
        }
    }
    let historical_fitness_owners: Vec<String> = tx
        .query(
            "SELECT DISTINCT payload->>'owner_id' FROM watch_tower.personal_health_record
          WHERE subject_id=$1 AND payload ? 'owner_id' AND coalesce(payload->>'owner_id','')<>''",
            &[&request.subject_id],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    for owner in historical_fitness_owners {
        if !fitness_owners.contains(&owner) {
            fitness_owners.push(owner);
        }
    }
    if !fitness_owners.is_empty() {
        let shared_owner: bool = tx
            .query_one(
                "SELECT EXISTS(
                SELECT 1 FROM watch_tower.identity_link
                 WHERE subject_id<>$1 AND fitness_owner_id=ANY($2::text[])
                UNION ALL
                SELECT 1 FROM watch_tower.personal_health_record
                 WHERE subject_id<>$1 AND payload->>'owner_id'=ANY($2::text[])
            )",
                &[&request.subject_id, &fitness_owners],
            )
            .await?
            .get(0);
        ensure!(
            !shared_owner,
            "Fitness owner mapping is shared with another subject; refusing cross-subject deletion"
        );
    }

    // Remove tuples attached to this person and every linked identity before
    // deleting the local account mapping. Retrying is safe because deletes
    // use OpenFGA's on_missing=ignore behavior.
    let mut tuples = read_fga_tuples(
        http,
        api_url,
        store_id,
        model_id,
        api_token,
        json!({"object":format!("person:{}",request.subject_id)}),
    )
    .await?;
    for user in &fga_users {
        tuples.extend(
            read_fga_tuples(
                http,
                api_url,
                store_id,
                model_id,
                api_token,
                json!({"user":user}),
            )
            .await?,
        );
    }
    let mut unique = std::collections::HashMap::<String, Value>::new();
    for tuple in tuples {
        let key = tuple.get("key").cloned().unwrap_or(tuple);
        if key.get("user").is_some() && key.get("relation").is_some() && key.get("object").is_some()
        {
            unique.insert(serde_json::to_string(&key)?, key);
        }
    }
    let tuple_keys: Vec<Value> = unique.into_values().collect();
    for batch in tuple_keys.chunks(100) {
        let url = format!(
            "{}/stores/{store_id}/write",
            api_url.as_str().trim_end_matches('/')
        );
        let mut outbound = http.post(url).json(&json!({
            "authorization_model_id":model_id,
            "deletes":{"tuple_keys":batch,"on_missing":"ignore"}
        }));
        if let Some(token) = api_token {
            outbound = outbound.bearer_auth(token);
        }
        outbound
            .send()
            .await?
            .error_for_status()
            .context("OpenFGA rejected subject tuple erasure")?;
    }

    tx.execute(
        "UPDATE watch_tower.followup_request
            SET superseded_by_revision=record_revision+1,cancellation_reason='record_erased',
                cancellation_requested_at=COALESCE(cancellation_requested_at,now()),
                cancellation_acknowledged_at=CASE WHEN dispatch_state='pending'
                    THEN COALESCE(cancellation_acknowledged_at,now()) ELSE cancellation_acknowledged_at END,
                cancellation_outcome=CASE WHEN dispatch_state='pending'
                    THEN COALESCE(cancellation_outcome,'cancelled') ELSE cancellation_outcome END,
                dispatch_state=CASE WHEN dispatch_state IN ('pending','dispatching','dispatched','finished')
                                    THEN 'cancelled' ELSE dispatch_state END,
                lease_owner=NULL,lease_until=NULL
          WHERE subject_id=$1 AND dispatch_state IN ('pending','dispatching','dispatched','finished')
            AND cancellation_requested_at IS NULL",
        &[&request.subject_id],
    ).await?;
    let pending_cancellations: i64 = tx.query_one(
        "SELECT count(*) FROM watch_tower.followup_request
          WHERE subject_id=$1 AND cancellation_requested_at IS NOT NULL
            AND (cancellation_acknowledged_at IS NULL OR cancellation_outcome='compensation_required')",
        &[&request.subject_id],
    ).await?.get(0);
    if pending_cancellations > 0 {
        tx.commit().await?;
        return Ok(json!({"erased":false,"awaiting_workflow_cancellation":true,
            "pending_workflows":pending_cancellations,
            "message":"OpenFGA access is revoked. Poll get_followup_delivery_alerts, stop or compensate each AI Agent Workflow, acknowledge it, then rerun erase-subject."}));
    }

    let providers: Vec<String> = tx.query(
        "SELECT provider FROM avatar_hsm.device_connection WHERE subject_id=$1 ORDER BY provider",
        &[&request.subject_id],
    ).await?.iter().map(|row|row.get(0)).collect();

    let table_rows = tx
        .query(
            "SELECT n.nspname,c.relname,
                bool_or(a.attname='subject_id') AS has_subject_id,
                bool_or(a.attname='owner_id') AS has_owner_id
           FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
           JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
          WHERE n.nspname IN ('avatar_hsm','watch_tower','fitness')
            AND c.relkind IN ('r','p') AND NOT c.relispartition
          GROUP BY n.nspname,c.relname
         HAVING bool_or(a.attname='subject_id')
             OR (n.nspname='fitness' AND bool_or(a.attname='owner_id'))
         ORDER BY n.nspname,c.relname",
            &[],
        )
        .await?;
    let tables: Vec<EraseTable> = table_rows
        .iter()
        .map(|row| EraseTable {
            schema: row.get(0),
            table: row.get(1),
            has_subject_id: row.get(2),
            has_owner_id: row.get(3),
        })
        .collect();
    let foreign_keys = tx
        .query(
            "SELECT cn.nspname,cc.relname,pn.nspname,pc.relname
           FROM pg_constraint f
           JOIN pg_class cc ON cc.oid=f.conrelid JOIN pg_namespace cn ON cn.oid=cc.relnamespace
           JOIN pg_class pc ON pc.oid=f.confrelid JOIN pg_namespace pn ON pn.oid=pc.relnamespace
          WHERE f.contype='f' AND cn.nspname IN ('avatar_hsm','watch_tower','fitness')
            AND pn.nspname IN ('avatar_hsm','watch_tower','fitness')",
            &[],
        )
        .await?;
    let mut children = std::collections::HashMap::<String, Vec<String>>::new();
    let keys: std::collections::HashSet<String> = tables.iter().map(erase_table_key).collect();
    for row in foreign_keys {
        let child = format!("{}.{}", row.get::<_, String>(0), row.get::<_, String>(1));
        let parent = format!("{}.{}", row.get::<_, String>(2), row.get::<_, String>(3));
        if child != parent && keys.contains(&child) && keys.contains(&parent) {
            children.entry(parent).or_default().push(child);
        }
    }
    for dependents in children.values_mut() {
        dependents.sort();
        dependents.dedup();
    }
    let mut state = std::collections::HashMap::<String, u8>::new();
    let mut order = Vec::with_capacity(tables.len());
    for table in &tables {
        visit_erase_table(&erase_table_key(table), &children, &mut state, &mut order)?;
    }
    let by_key: std::collections::HashMap<String, &EraseTable> = tables
        .iter()
        .map(|table| (erase_table_key(table), table))
        .collect();
    let mut deleted_tables = 0usize;
    let mut deleted_rows = 0u64;
    for key in order {
        let table = by_key[&key];
        if table.schema == "watch_tower" && table.table == "mcp_audit" {
            tx.execute(
                "UPDATE watch_tower.mcp_audit SET subject_id=NULL WHERE subject_id=$1",
                &[&request.subject_id],
            )
            .await?;
            continue;
        }
        let mut predicates = Vec::new();
        if table.has_subject_id {
            predicates.push("subject_id::text=$1");
        }
        if table.schema == "fitness" && table.has_owner_id && !fitness_owners.is_empty() {
            predicates.push(if table.has_subject_id {
                "owner_id::text=ANY($2::text[])"
            } else {
                "owner_id::text=ANY($1::text[])"
            });
        }
        if predicates.is_empty() {
            continue;
        }
        let sql = format!(
            "DELETE FROM {}.{} WHERE {}",
            quote_identifier(&table.schema),
            quote_identifier(&table.table),
            predicates.join(" OR ")
        );
        let count = if table.has_subject_id
            && table.schema == "fitness"
            && table.has_owner_id
            && !fitness_owners.is_empty()
        {
            tx.execute(&sql, &[&request.subject_id, &fitness_owners])
                .await?
        } else if table.has_subject_id {
            tx.execute(&sql, &[&request.subject_id]).await?
        } else {
            tx.execute(&sql, &[&fitness_owners]).await?
        };
        if count > 0 {
            deleted_tables += 1;
            deleted_rows += count;
        }
    }
    let subject_deleted = tx
        .execute(
            "DELETE FROM avatar_hsm.subject WHERE id=$1",
            &[&request.subject_id],
        )
        .await?;
    ensure!(
        subject_deleted == 1,
        "subject row was not deleted after its subject-scoped records"
    );
    tx.execute(
        "INSERT INTO watch_tower.mcp_audit
         (client_id,operation,tool_name,outcome,finished_at,actor_id,subject_id,authorization_allowed)
         VALUES('operator','privacy_erasure','erase-subject','succeeded',now(),'service:privacy-erasure',NULL,true)",
        &[],
    ).await?;
    tx.commit().await?;
    Ok(
        json!({"erased":true,"subject_id":request.subject_id,"subject_hash":subject_hash,
        "deleted_tables":deleted_tables,
        "deleted_rows":deleted_rows,"openfga_relationships_removed":tuple_keys.len(),
        "provider_connections_removed":providers,"external_provider_and_backup_erasure":"separate provider and backup retention procedures still required"}),
    )
}

async fn read_fga_tuples(
    http: &reqwest::Client,
    api_url: &reqwest::Url,
    store_id: &str,
    model_id: &str,
    api_token: Option<&str>,
    filter: Value,
) -> Result<Vec<Value>> {
    let url = format!(
        "{}/stores/{store_id}/read",
        api_url.as_str().trim_end_matches('/')
    );
    let mut continuation = None::<String>;
    let mut tuples = Vec::new();
    for _ in 0..100 {
        let mut body =
            json!({"authorization_model_id":model_id,"tuple_key":filter,"page_size":100});
        if let Some(token) = &continuation {
            body["continuation_token"] = json!(token);
        }
        let mut outbound = http.post(&url).json(&body);
        if let Some(token) = api_token {
            outbound = outbound.bearer_auth(token);
        }
        let response: Value = outbound.send().await?.error_for_status()?.json().await?;
        tuples.extend(response["tuples"].as_array().cloned().unwrap_or_default());
        continuation = response["continuation_token"].as_str().map(str::to_owned);
        if continuation.is_none() {
            return Ok(tuples);
        }
    }
    bail!("OpenFGA tuple pagination exceeded the 10,000 relationship safety limit")
}

fn erase_table_key(table: &EraseTable) -> String {
    format!("{}.{}", table.schema, table.table)
}

fn visit_erase_table(
    key: &str,
    children: &std::collections::HashMap<String, Vec<String>>,
    state: &mut std::collections::HashMap<String, u8>,
    order: &mut Vec<String>,
) -> Result<()> {
    match state.get(key).copied().unwrap_or(0) {
        2 => return Ok(()),
        1 => bail!("subject erasure found a foreign-key cycle at {key}; refusing partial deletion"),
        _ => {}
    }
    state.insert(key.to_owned(), 1);
    if let Some(dependents) = children.get(key) {
        for child in dependents {
            visit_erase_table(child, children, state, order)?;
        }
    }
    state.insert(key.to_owned(), 2);
    order.push(key.to_owned());
    Ok(())
}

fn quote_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

async fn change_role(
    database_url: &str,
    request: RoleChangeRequest,
    grant: bool,
) -> Result<serde_json::Value> {
    validate_identity(
        &request.issuer,
        &request.client_id,
        &request.external_subject,
    )?;
    ensure!(
        matches!(
            request.role.as_str(),
            "owner" | "caregiver" | "clinician" | "trainer" | "nutritionist"
        ) && valid_token(&request.actor_identity, 255),
        "invalid Watch Tower role change"
    );
    let api_url = reqwest::Url::parse(&env::var("OPENFGA_API_URL").context("set OPENFGA_API_URL")?)
        .context("OPENFGA_API_URL must be an absolute URL")?;
    let host = api_url.host_str().unwrap_or_default();
    let private_http =
        api_url.scheme() == "http" && matches!(host, "localhost" | "127.0.0.1" | "::1" | "openfga");
    ensure!(
        api_url.scheme() == "https" || private_http,
        "OpenFGA API URL must use HTTPS, loopback, or the private Compose service name"
    );
    ensure!(
        api_url.username().is_empty() && api_url.password().is_none(),
        "OpenFGA API URL must not embed credentials"
    );
    let store_id = env::var("OPENFGA_STORE_ID").context("set OPENFGA_STORE_ID")?;
    let model_id =
        env::var("OPENFGA_AUTHORIZATION_MODEL_ID").context("set OPENFGA_AUTHORIZATION_MODEL_ID")?;
    ensure!(
        valid_openfga_id(&store_id) && valid_openfga_id(&model_id),
        "invalid OpenFGA store or model ID"
    );

    let pool = store::connect(database_url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let row = tx
        .query_opt(
            "SELECT subject_id FROM watch_tower.identity_link
             WHERE issuer=$1 AND client_id=$2 AND external_subject=$3 AND revoked_at IS NULL",
            &[
                &request.issuer,
                &request.client_id,
                &request.external_subject,
            ],
        )
        .await?
        .context("role subject has no active Watch Tower identity link")?;
    let subject_id: String = row.get(0);
    let operation = if grant { "grant-role" } else { "revoke-role" };
    let audit_id: i64 = tx
        .query_one(
            "INSERT INTO watch_tower.mcp_audit
             (client_id,operation,tool_name,outcome,actor_id,subject_id,authorization_allowed)
             VALUES($1,'operator_access_change',$2,'started',$3,$4,true) RETURNING id",
            &[
                &request.client_id,
                &operation,
                &request.actor_identity,
                &subject_id,
            ],
        )
        .await?
        .get(0);
    let lifecycle_state: String = tx
        .query_one(
            "SELECT lifecycle_state FROM avatar_hsm.subject WHERE id=$1 FOR UPDATE",
            &[&subject_id],
        )
        .await?
        .get(0);
    ensure!(
        lifecycle_state == "active",
        "cannot change a role while subject erasure is in progress"
    );

    let tuple = json!({
        "user": store::fga_user_key(&request.issuer, &request.external_subject),
        "relation": request.role,
        "object": format!("person:{subject_id}"),
    });
    let body = if grant {
        json!({
            "authorization_model_id": model_id,
            "writes": {"tuple_keys": [tuple], "on_duplicate": "ignore"}
        })
    } else {
        json!({
            "authorization_model_id": model_id,
            "deletes": {"tuple_keys": [tuple], "on_missing": "ignore"}
        })
    };
    let endpoint = format!(
        "{}/stores/{store_id}/write",
        api_url.as_str().trim_end_matches('/')
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let mut outbound = http.post(endpoint).json(&body);
    if let Ok(token) = env::var("OPENFGA_API_TOKEN") {
        if !token.trim().is_empty() {
            outbound = outbound.bearer_auth(token);
        }
    }
    let fga_result = outbound
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);
    let succeeded = fga_result.is_ok();
    let audit_result = tx
        .execute(
            "UPDATE watch_tower.mcp_audit SET outcome=$2,finished_at=now()
             WHERE id=$1 AND outcome='started'",
            &[&audit_id, if succeeded { &"succeeded" } else { &"failed" }],
        )
        .await?;
    ensure!(
        audit_result == 1,
        "role change audit record was not finalized"
    );
    tx.commit().await?;
    fga_result.context("OpenFGA rejected the role relationship change")?;
    Ok(json!({
        "role_updated": true,
        "action": operation,
        "subject_id": subject_id,
        "role": request.role,
    }))
}

fn subject_hash(subject_id: &str) -> String {
    let hash = digest(&SHA256, subject_id.as_bytes());
    hash.as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn personal_record_hash(subject_id: &str, record_id: &str) -> String {
    let material = format!(
        "personal-record:{}:{}{}",
        subject_id.len(),
        subject_id,
        record_id
    );
    let hash = digest(&SHA256, material.as_bytes());
    hash.as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn valid_openfga_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

async fn provision(database_url: &str, request: ProvisionRequest) -> Result<serde_json::Value> {
    validate_identity(
        &request.issuer,
        &request.client_id,
        &request.external_subject,
    )?;
    ensure!(
        valid_token(&request.operation_id, 120)
            && valid_token(&request.subject_id, 160)
            && valid_token(&request.fitness_owner_id, 160)
            && valid_token(&request.granted_by_identity, 255),
        "invalid operator provisioning identifier"
    );
    ensure!(
        request.timezone.len() <= 128 && !request.timezone.trim().is_empty(),
        "invalid subject timezone"
    );
    if let Some(user_id) = request.openhuman_user_id.as_deref() {
        ensure!(valid_token(user_id, 255), "invalid OpenHuman user ID");
    }
    ensure!(
        request.consent_scopes.len() <= 2
            && request
                .consent_scopes
                .iter()
                .all(|scope| matches!(scope.as_str(), "records.read" | "records.write")),
        "consent scopes must be records.read and/or records.write"
    );

    let hsm_pool = avatar_hsm::store::connect(database_url)
        .await
        .context("applying HSM schemas before subject provisioning")?;
    drop(hsm_pool);
    let policy_pool = store::connect(database_url).await?;
    let mut client = policy_pool.get().await?;
    let tx = client.transaction().await?;
    let subject_hash = subject_hash(&request.subject_id);
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
        &[&format!("subject-lifecycle:{subject_hash}")],
    )
    .await?;
    let erased: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM avatar_hsm.erased_subject WHERE subject_hash=$1)",
            &[&subject_hash],
        )
        .await?
        .get(0);
    ensure!(
        !erased,
        "cannot provision an identity for an erased subject"
    );
    let timezone_exists: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_timezone_names WHERE name=$1)",
            &[&request.timezone],
        )
        .await?
        .get(0);
    ensure!(timezone_exists, "unknown subject timezone");

    tx.execute(
        "INSERT INTO avatar_hsm.subject(id,timezone) VALUES($1,$2)
         ON CONFLICT(id) DO UPDATE SET timezone=EXCLUDED.timezone",
        &[&request.subject_id, &request.timezone],
    )
    .await
    .context("provisioning HSM subject")?;
    let lifecycle_state: String = tx
        .query_one(
            "SELECT lifecycle_state FROM avatar_hsm.subject WHERE id=$1 FOR UPDATE",
            &[&request.subject_id],
        )
        .await?
        .get(0);
    ensure!(
        lifecycle_state == "active",
        "cannot link an identity while subject erasure is in progress"
    );
    tx.execute(
        "INSERT INTO watch_tower.identity_link
            (issuer,client_id,external_subject,subject_id,fitness_owner_id,openhuman_user_id,revoked_at)
         VALUES($1,$2,$3,$4,$5,$6,NULL)
         ON CONFLICT(issuer,client_id,external_subject) DO UPDATE SET
            subject_id=EXCLUDED.subject_id,
            fitness_owner_id=EXCLUDED.fitness_owner_id,
            openhuman_user_id=COALESCE(EXCLUDED.openhuman_user_id,watch_tower.identity_link.openhuman_user_id),
            linked_at=now(),revoked_at=NULL",
        &[
            &request.issuer,
            &request.client_id,
            &request.external_subject,
            &request.subject_id,
            &request.fitness_owner_id,
            &request.openhuman_user_id,
        ],
    )
    .await
    .context("linking external identity to Watch Tower subject")?;

    for scope in &request.consent_scopes {
        let grant_id = format!("provision:{}:{scope}", request.operation_id);
        if grant_id.len() > 255 {
            bail!("operator provisioning ID is too long for consent grant IDs");
        }
        let lock_key = format!(
            "consent:{}:{}:{}",
            request.subject_id, request.client_id, scope
        );
        tx.query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
            &[&lock_key],
        )
        .await?;
        let existing = tx
            .query_opt(
                "SELECT subject_id,client_id,scope,granted_by_identity FROM watch_tower.consent_grant WHERE grant_id=$1 FOR UPDATE",
                &[&grant_id],
            )
            .await?;
        if let Some(row) = existing {
            ensure!(
                row.get::<_, String>(0) == request.subject_id
                    && row.get::<_, String>(1) == request.client_id
                    && row.get::<_, String>(2) == *scope
                    && row.get::<_, String>(3) == request.granted_by_identity,
                "operation_id was reused for a different consent grant"
            );
            continue;
        }
        let version: i64 = tx
            .query_one(
                "SELECT COALESCE(MAX(version),0)+1 FROM watch_tower.consent_grant
                 WHERE subject_id=$1 AND client_id=$2 AND scope=$3",
                &[&request.subject_id, &request.client_id, scope],
            )
            .await?
            .get(0);
        tx.execute(
            "INSERT INTO watch_tower.consent_grant
                (grant_id,subject_id,client_id,scope,version,granted_by_identity)
             VALUES($1,$2,$3,$4,$5,$6)",
            &[
                &grant_id,
                &request.subject_id,
                &request.client_id,
                scope,
                &version,
                &request.granted_by_identity,
            ],
        )
        .await?;
    }
    tx.execute(
        "INSERT INTO watch_tower.mcp_audit
            (client_id,operation,tool_name,outcome,finished_at,actor_id,subject_id,authorization_allowed)
         VALUES($1,'operator_provision','provision-person','succeeded',now(),$2,$3,true)",
        &[
            &request.client_id,
            &request.granted_by_identity,
            &request.subject_id,
        ],
    )
    .await?;
    tx.commit().await?;
    Ok(json!({
        "provisioned": true,
        "subject_id": request.subject_id,
        "identity_linked": true,
        "consent_scopes": request.consent_scopes,
    }))
}

fn valid_token(value: &str, maximum: usize) -> bool {
    !value.trim().is_empty() && value.len() <= maximum && !value.chars().any(char::is_control)
}

async fn revoke_consent(
    database_url: &str,
    request: RevokeConsentRequest,
) -> Result<serde_json::Value> {
    validate_identity(
        &request.issuer,
        &request.client_id,
        &request.external_subject,
    )?;
    ensure!(
        matches!(request.scope.as_str(), "records.read" | "records.write")
            && valid_token(&request.actor_identity, 255),
        "invalid consent revocation request"
    );
    let pool = store::connect(database_url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let row = tx
        .query_opt(
            "SELECT grant_id,subject_id,version,revoked_at IS NOT NULL
             FROM watch_tower.consent_grant
             WHERE client_id=$1 AND scope=$2 AND subject_id=(
                SELECT subject_id FROM watch_tower.identity_link
                WHERE issuer=$3 AND client_id=$1 AND external_subject=$4 AND revoked_at IS NULL
             ) ORDER BY version DESC LIMIT 1 FOR UPDATE",
            &[
                &request.client_id,
                &request.scope,
                &request.issuer,
                &request.external_subject,
            ],
        )
        .await?
        .context("no consent grant found for the linked identity")?;
    let grant_id: String = row.get(0);
    let subject_id: String = row.get(1);
    let version: i64 = row.get(2);
    let already_revoked: bool = row.get(3);
    if !already_revoked {
        tx.execute(
            "UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id=$1",
            &[&grant_id],
        )
        .await?;
    }
    audit_operator_action(
        &tx,
        &request.client_id,
        &request.actor_identity,
        &subject_id,
        "revoke-consent",
    )
    .await?;
    tx.commit().await?;
    Ok(json!({
        "revoked": !already_revoked,
        "already_revoked": already_revoked,
        "subject_id": subject_id,
        "scope": request.scope,
        "version": version,
    }))
}

async fn revoke_identity(
    database_url: &str,
    request: RevokeIdentityRequest,
) -> Result<serde_json::Value> {
    validate_identity(
        &request.issuer,
        &request.client_id,
        &request.external_subject,
    )?;
    ensure!(
        valid_token(&request.actor_identity, 255),
        "invalid operator identity"
    );
    let pool = store::connect(database_url).await?;
    let mut client = pool.get().await?;
    let tx = client.transaction().await?;
    let row = tx
        .query_opt(
            "UPDATE watch_tower.identity_link SET revoked_at=COALESCE(revoked_at,now())
             WHERE issuer=$1 AND client_id=$2 AND external_subject=$3
             RETURNING subject_id,revoked_at",
            &[
                &request.issuer,
                &request.client_id,
                &request.external_subject,
            ],
        )
        .await?
        .context("no identity link found to revoke")?;
    let subject_id: String = row.get(0);
    audit_operator_action(
        &tx,
        &request.client_id,
        &request.actor_identity,
        &subject_id,
        "revoke-identity",
    )
    .await?;
    tx.commit().await?;
    Ok(json!({
        "revoked": true,
        "subject_id": subject_id,
        "identity_link_revoked": true,
    }))
}

fn validate_identity(issuer: &str, client_id: &str, external_subject: &str) -> Result<()> {
    ensure!(
        (issuer.starts_with("https://")
            || issuer.starts_with("http://127.0.0.1")
            || issuer.starts_with("http://localhost"))
            && valid_token(issuer, 512)
            && valid_token(client_id, 200)
            && valid_token(external_subject, 255),
        "invalid external identity"
    );
    Ok(())
}

async fn audit_operator_action(
    tx: &tokio_postgres::Transaction<'_>,
    client_id: &str,
    actor_identity: &str,
    subject_id: &str,
    action: &str,
) -> Result<()> {
    tx.execute(
        "INSERT INTO watch_tower.mcp_audit
            (client_id,operation,tool_name,outcome,finished_at,actor_id,subject_id,authorization_allowed)
         VALUES($1,'operator_access_change',$2,'succeeded',now(),$3,$4,true)",
        &[&client_id, &action, &actor_identity, &subject_id],
    )
    .await?;
    Ok(())
}
