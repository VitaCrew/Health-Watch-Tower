use std::{env, time::Duration};

use crate::store;
use anyhow::{bail, ensure, Context, Result};
use ring::digest::{digest, SHA256};
use serde::Deserialize;
use serde_json::{json, Value};

const ERASURE_MANIFEST_FORMAT: &str = "health-watch-tower-erasure-manifest-v2";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProvisionRequest {
    operation_id: String,
    issuer: String,
    client_id: String,
    external_subject: String,
    subject_id: String,
    #[serde(default)]
    external_bindings: store::AccountBindings,
    timezone: String,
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
    domain: String,
    actor_identity: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FollowupRoleRegistration {
    domain: String,
    role: String,
    actor_identity: String,
    #[serde(default)]
    recipient_binding_types: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EraseRecordRequest {
    subject_id: String,
    domain_id: String,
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
    let database_url = crate::settings::secret("WATCH_TOWER_DATABASE_URL")?;
    let result = match command {
        "register-event-quality" => crate::data_quality::register(&database_url,&input).await?,
        "review-event-quality" => crate::data_quality::review(&database_url,&input).await?,
        "link-source-alias" => crate::data_lineage::link_alias(&database_url,&input).await?,
        "register-source-map" => crate::data_lineage::register_map(&database_url,&input).await?,
        "export-data-package" => crate::data_portability::export(&database_url,&input).await?,
        "import-data-package" => crate::data_portability::import(&database_url,&input).await?,
        "check-domain-release" | "activate-domain-release" =>
            crate::domain_release::run(&database_url, &input, command=="activate-domain-release").await?,
        "compare-rule-release" => crate::rules::compare_release(&database_url,&input).await?,
        "set-data-sharing" => crate::sharing::configure(&database_url,&input).await?,
        "track-external-copy" => crate::sharing::track_copy(&database_url,&input).await?,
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
        "grant-role" | "revoke-role" | "grant-followup-role" | "revoke-followup-role" => {
            let request: RoleChangeRequest =
                serde_json::from_slice(&input).context("role input must be one JSON object")?;
            change_role(&database_url, request, command).await?
        }
        "register-followup-role" => {
            let request: FollowupRoleRegistration = serde_json::from_slice(&input)
                .context("follow-up role input must be one JSON object")?;
            register_followup_role(&database_url, request).await?
        }
        "erase-record" => {
            let request: EraseRecordRequest = serde_json::from_slice(&input)
                .context("record erasure input must be one JSON object")?;
            erase_record(&database_url, request).await?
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
    let pool = store::connect(database_url).await?;
    let client = pool.get().await?;
    let rows = client
        .query(
            "SELECT subject_hash FROM watch_tower.erased_subject ORDER BY erased_at,subject_hash",
            &[],
        )
        .await?;
    let subject_hashes: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    let record_rows=client.query("SELECT record_hash FROM watch_tower.record_erasure_tombstone ORDER BY erased_at,record_hash",&[]).await?;
    let record_hashes: Vec<String> = record_rows.iter().map(|row| row.get(0)).collect();
    Ok(
        json!({"format":ERASURE_MANIFEST_FORMAT,"subject_hashes":subject_hashes,"record_hashes":record_hashes}),
    )
}

async fn reapply_erasure_manifest(
    database_url: &str,
    request: ErasureManifestRequest,
) -> Result<Value> {
    ensure!(
        request.format == ERASURE_MANIFEST_FORMAT,
        "unsupported erasure manifest format"
    );
    ensure!(
        valid_token(&request.actor_identity, 255)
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
                "SELECT id FROM watch_tower.subject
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
                "UPDATE watch_tower.subject SET lifecycle_state='erasing'
                  WHERE id=$1 AND lifecycle_state='active'",
                &[&subject_id],
            )
            .await?;
            tx.execute(
                "INSERT INTO watch_tower.erased_subject(subject_hash) VALUES($1) ON CONFLICT DO NOTHING",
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
                "awaiting_file_deletion":erased["awaiting_file_deletion"],
                "pending_files":erased["pending_files"],
            }));
        } else {
            tx.execute(
                "INSERT INTO watch_tower.erased_subject(subject_hash) VALUES($1) ON CONFLICT DO NOTHING",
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
            let mut result = json!({"subject_hash":subject_hash,"erased":true,"already_absent":true});
            crate::record_files::report_pending(&mut result, crate::record_files::pending(&tx, Some(subject_hash), None).await?);
            tx.commit().await?;
            results.push(result);
        }
    }
    for record_hash in request
        .record_hashes
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
    {
        let mut client = pool.get().await?;
        let tx = client.transaction().await?;
        tx.query_one("SELECT watch_tower.lock_record_erasure_hash($1)",&[record_hash]).await?;
        let row=tx.query_opt(
            "SELECT subject_id,domain_id,id FROM watch_tower.find_record_for_erasure_hash($1)",
            &[record_hash],
        ).await?;
        if let Some(row) = row {
            let subject_id: String = row.get(0);
            let domain_id: String = row.get(1);
            let record_id: String = row.get(2);
            tx.commit().await?;
            drop(client);
            let erased = erase_record(
                database_url,
                EraseRecordRequest {
                    confirmation: format!("ERASE {subject_id}/{domain_id}/{record_id}"),
                    subject_id,
                    domain_id,
                    record_id,
                    actor_identity: request.actor_identity.clone(),
                },
            )
            .await?;
            results.push(json!({"record_hash":record_hash,"erased":erased["erased"],
                "awaiting_workflow_cancellation":erased["awaiting_workflow_cancellation"],
                "pending_workflows":erased["pending_workflows"],
                "awaiting_file_deletion":erased["awaiting_file_deletion"],
                "pending_files":erased["pending_files"]}));
        } else {
            tx.execute(
                "INSERT INTO watch_tower.record_erasure_tombstone(record_hash) VALUES($1) ON CONFLICT(record_hash) DO NOTHING",
                &[record_hash],
            ).await?;
            let mut result = json!({"record_hash":record_hash,"erased":true,"already_absent":true});
            crate::record_files::report_pending(&mut result, crate::record_files::pending(&tx, None, Some(record_hash)).await?);
            tx.commit().await?;
            results.push(result);
        }
    }
    Ok(json!({"reapplied":results.len(),"results":results}))
}

pub(crate) async fn erase_record(
    database_url: &str,
    request: EraseRecordRequest,
) -> Result<serde_json::Value> {
    let domain = request.domain_id.as_str();
    let confirmation = format!("ERASE {}/{domain}/{}", request.subject_id, request.record_id);
    ensure!(
        valid_token(&request.subject_id, 255)
            && valid_token(domain, 160)
            && valid_token(&request.record_id, 255)
            && valid_token(&request.actor_identity, 255)
            && request.confirmation == confirmation,
        "record erasure requires valid identifiers and exact ERASE confirmation"
    );
    let pool = store::connect(database_url).await?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    crate::timetable::goal_followups::lock_domain(&tx, &request.subject_id, domain).await?;
    let record_hash: String = tx
        .query_one(
            "SELECT watch_tower.record_scope_hash($1,$2,$3)",
            &[&request.subject_id, &domain, &request.record_id],
        )
        .await?
        .get(0);
    tx.query_one("SELECT watch_tower.lock_record_disposal_source($1,$2,$3)",
        &[&request.subject_id,&domain,&request.record_id]).await?;
    let record = tx
        .query_opt(
            "SELECT r.record_type,watch_tower.record_allows_local_disposal(r,t.disposal_policy,true),
                    source.identity_hash
               FROM watch_tower.record r
               JOIN watch_tower.timetable_record_type t ON (t.id,t.domain_id)=(r.record_type,r.domain_id)
               LEFT JOIN watch_tower.record_source_erasure_identity source
                 ON (source.subject_id,source.domain_id,source.record_id)=(r.subject_id,r.domain_id,r.id)
              WHERE (r.subject_id,r.domain_id,r.id)=($1,$2,$3) FOR UPDATE OF r",
            &[&request.subject_id, &domain, &request.record_id],
        )
        .await?;
    let Some(record) = record else {
        let erased:bool=tx.query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.record_erasure_tombstone WHERE record_hash=$1)",
            &[&record_hash],
        ).await?.get(0);
        if erased {
            let mut result = json!({"erased":true,"already_absent":true,"record_hash":record_hash});
            crate::record_files::report_pending(&mut result, crate::record_files::pending(&tx, None, Some(&record_hash)).await?);
            tx.commit().await?;
            return Ok(result);
        }
        bail!("record does not exist");
    };
    let record_type: String = record.get(0);
    let locally_disposable: bool = record.get(1);
    let source_hash: Option<&str> = record.get(2);
    let source_locked: bool = tx.query_one(
        "SELECT watch_tower.lock_record_disposal_source($1,$2,$3,false)",
        &[&request.subject_id,&domain,&request.record_id],
    ).await?.get(0);
    ensure!(source_locked, "record source is busy; retry erasure");
    ensure!(
        locally_disposable,
        "this record requires its source owner's erasure workflow"
    );
    let held: bool = tx
        .query_one(
            "SELECT watch_tower.record_has_retention_hold($1,$2,$3)",
            &[&request.subject_id, &domain, &request.record_id],
        )
        .await?
        .get(0);
    ensure!(!held, "record has an active documented retention hold");
    tx.execute(
        "INSERT INTO watch_tower.record_erasure_tombstone(record_hash,subject_hash)
         SELECT fingerprint,$3 FROM unnest(ARRAY[$1,$2]::text[]) hashes(fingerprint)
         WHERE fingerprint IS NOT NULL ON CONFLICT(record_hash) DO NOTHING",
        &[&record_hash,&source_hash,&subject_hash(&request.subject_id)],
    ).await?;
    tx.execute(
        "UPDATE watch_tower.record
            SET erasure_requested_at=COALESCE(erasure_requested_at,now()),updated_at=now()
          WHERE (subject_id,domain_id,id)=($1,$2,$3)",
        &[&request.subject_id, &domain, &request.record_id],
    )
    .await?;

    // Stop and scrub any external Workflow before deleting its source record.
    // Return the same explicit wait state used by subject erasure so an
    // operator can poll alerts, obtain cancellation/compensation ACKs, then
    // retry this idempotent command.
    let pending_cancellations:i64=tx.query_one(
        "SELECT watch_tower.prepare_record_disposal($1,$2,$3)",
        &[&request.subject_id,&domain,&request.record_id],
    ).await?.get(0);
    if pending_cancellations > 0 {
        tx.execute(
            "INSERT INTO watch_tower.mcp_audit(client_id,operation,tool_name,outcome,finished_at,actor_id,subject_id,authorization_allowed) VALUES('operator','privacy_erasure','erase-record','started',now(),$1,$2,true)",
            &[&request.actor_identity,&request.subject_id],
        ).await?;
        tx.commit().await?;
        return Ok(json!({"erased":false,"awaiting_workflow_cancellation":true,
            "pending_workflows":pending_cancellations,
            "message":"Poll get_followup_delivery_alerts, stop or scrub each AI Agent Workflow, acknowledge cancellation or complete required compensation, then retry record erasure."}));
    }

    let updated_consumers = crate::record_disposal::finish(
        &tx,&request.subject_id,domain,&request.record_id,
    )
        .await?.context("record is no longer eligible for erasure")?;
    tx.execute(
        "INSERT INTO watch_tower.mcp_audit
            (client_id,operation,tool_name,outcome,finished_at,actor_id,subject_id,authorization_allowed)
         VALUES('operator','privacy_erasure','erase-record','succeeded',now(),$1,$2,true)",
        &[&request.actor_identity,&request.subject_id],
    ).await?;
    let mut result = json!({"erased":true,"subject_id":request.subject_id,"domain_id":domain,"record_type":record_type,
         "record_hash":record_hash,"updated_consumers":updated_consumers});
    crate::record_files::report_pending(&mut result, crate::record_files::pending(&tx, None, Some(&record_hash)).await?);
    tx.commit().await?;
    Ok(result)
}

#[derive(Clone)]
struct EraseTable {
    schema: String,
    table: String,
    has_subject_id: bool,
    owner_scope: Option<(String, String)>,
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
    let api_token = crate::settings::optional_secret("OPENFGA_API_TOKEN")?;

    let pool = store::connect(database_url).await?;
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
            "SELECT lifecycle_state FROM watch_tower.subject WHERE id=$1 FOR UPDATE",
            &[&request.subject_id],
        )
        .await?;
    let Some(subject) = subject else {
        let erased: bool = tx.query_one("SELECT EXISTS(SELECT FROM watch_tower.erased_subject WHERE subject_hash=$1)",
            &[&subject_hash]).await?.get(0);
        ensure!(erased, "subject does not exist in the Super Planet identity store");
        let mut result = json!({"erased":true,"already_absent":true,"subject_hash":subject_hash});
        crate::record_files::report_pending(&mut result, crate::record_files::pending(&tx, Some(&subject_hash), None).await?);
        tx.commit().await?;
        return Ok(result);
    };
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
        "UPDATE watch_tower.subject SET lifecycle_state='erasing' WHERE id=$1 AND lifecycle_state='active'",
        &[&request.subject_id],
    )
    .await?;
    tx.execute(
        "INSERT INTO watch_tower.erased_subject(subject_hash) VALUES($1) ON CONFLICT DO NOTHING",
        &[&subject_hash],
    )
    .await?;
    tx.execute("UPDATE watch_tower.external_copy SET revoked_at=now(),subject_id=NULL,record_id=NULL
        WHERE subject_id=$1 AND revoked_at IS NULL",&[&request.subject_id]).await?;
    // Persist the tombstone before calling OpenFGA. Failures remain retryable,
    // while concurrent provisioning can no longer recreate the erased identity.
    tx.commit().await?;
    let tx = db.transaction().await?;

    let links = tx
        .query(
            "SELECT issuer,external_subject FROM watch_tower.identity_link
          WHERE subject_id=$1 FOR UPDATE",
            &[&request.subject_id],
        )
        .await?;
    let mut fga_users = std::collections::HashSet::new();
    for row in &links {
        let issuer: String = row.get(0);
        let external_subject: String = row.get(1);
        fga_users.insert(store::fga_user_key(&issuer, &external_subject));
    }
    let tables = subject_erasure_tables(&tx).await?;
    subject_erasure_owners(&tx, &request.subject_id, &tables).await?;

    // Remove tuples attached to this subject and every linked identity before
    // deleting the local account mapping. Retrying is safe because deletes
    // use OpenFGA's on_missing=ignore behavior.
    let tuples = read_fga_tuples(
        http, api_url, store_id, model_id, api_token,
        |tuple| {
            let key = tuple.get("key").unwrap_or(tuple);
            key["object"].as_str().is_some_and(|object| {
                crate::auth::object_belongs_to_subject(object, &request.subject_id)
                    || (object.starts_with("domain_resource:") || object.starts_with("review_role:"))
                        && key["user"].as_str().is_some_and(|user| fga_users.contains(user))
            })
        },
    ).await?;
    let mut unique = std::collections::HashMap::<String, Value>::new();
    for tuple in tuples {
        let entry = tuple.get("key").unwrap_or(&tuple);
        if let (Some(user), Some(relation), Some(object)) = (
            entry["user"].as_str(),
            entry["relation"].as_str(),
            entry["object"].as_str(),
        ) {
            let key = json!({"user":user,"relation":relation,"object":object});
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
        "SELECT watch_tower.cancel_followup(id,'record_erased',record_revision+1,true)
           FROM watch_tower.followup_request
          WHERE subject_id=$1 AND cancellation_requested_at IS NULL",
        &[&request.subject_id],
    ).await?;
    let pending_cancellations: i64 = tx.query_one(
        "SELECT count(*) FROM watch_tower.followup_request
          WHERE subject_id=$1 AND watch_tower.followup_cancellation_pending(
            cancellation_requested_at,cancellation_acknowledged_at,cancellation_outcome)",
        &[&request.subject_id],
    ).await?.get(0);
    if pending_cancellations > 0 {
        tx.commit().await?;
        return Ok(json!({"erased":false,"awaiting_workflow_cancellation":true,
            "pending_workflows":pending_cancellations,
            "message":"OpenFGA access is revoked. Poll get_followup_delivery_alerts, stop or compensate each AI Agent Workflow, acknowledge it, then rerun erase-subject."}));
    }

    // Keep references stable during local deletion, without holding the locks
    // while calling OpenFGA or waiting for Workflow acknowledgements.
    tx.batch_execute(
        "LOCK TABLE watch_tower.record,watch_tower.external_subject_binding IN SHARE ROW EXCLUSIVE MODE",
    ).await?;
    let tables = subject_erasure_tables(&tx).await?;
    let scoped_tables: Vec<_> = tables
        .iter()
        .filter(|table| table.has_subject_id && table.owner_scope.is_some())
        .map(erase_table_sql_name)
        .collect();
    if !scoped_tables.is_empty() {
        tx.batch_execute(&format!(
            "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE", scoped_tables.join(", "),
        )).await?;
    }
    let connections: Value = tx.query_one(
        "SELECT coalesce(jsonb_agg(jsonb_build_object('connection_type',connection_type,
                         'connection_key',connection_key) ORDER BY connection_type,connection_key),'[]')
         FROM watch_tower.source_connection WHERE subject_id=$1",
        &[&request.subject_id],
    ).await?.get(0);
    let owners = subject_erasure_owners(&tx, &request.subject_id, &tables).await?;
    let foreign_keys = tx
        .query(
            "SELECT cn.nspname,cc.relname,pn.nspname,pc.relname
           FROM pg_constraint f
           JOIN pg_class cc ON cc.oid=coalesce(pg_partition_root(f.conrelid),f.conrelid::regclass)
           JOIN pg_namespace cn ON cn.oid=cc.relnamespace
           JOIN pg_class pc ON pc.oid=coalesce(pg_partition_root(f.confrelid),f.confrelid::regclass)
           JOIN pg_namespace pn ON pn.oid=pc.relnamespace
          WHERE f.contype='f'
            AND EXISTS (SELECT FROM watch_tower.subject_erasure_schema s WHERE s.schema_name=cn.nspname)
            AND EXISTS (SELECT FROM watch_tower.subject_erasure_schema s WHERE s.schema_name=pn.nspname)",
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
    let record_cleanup = crate::record_disposal::capture_subject(&tx, &request.subject_id).await?;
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
        let mut parameters: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = Vec::new();
        if table.has_subject_id {
            predicates.push("subject_id::text=$1".to_owned());
            parameters.push(&request.subject_id);
        }
        if let Some((column, binding_type)) = &table.owner_scope {
            if let Some(ids) = owners.get(binding_type) {
                let owner_filter = format!("{}::text=ANY(${}::text[])", quote_identifier(column), parameters.len()+1);
                predicates.push(if table.has_subject_id {
                    format!("(subject_id IS NULL AND {owner_filter})")
                } else {
                    owner_filter
                });
                parameters.push(ids);
            }
        }
        if predicates.is_empty() {
            continue;
        }
        let sql = format!(
            "DELETE FROM {} WHERE {}",
            erase_table_sql_name(table),
            predicates.join(" OR ")
        );
        let count = tx.execute(&sql, &parameters).await?;
        if count > 0 {
            deleted_tables += 1;
            deleted_rows += count;
        }
    }
    crate::record_disposal::redact_subject(&tx, &request.subject_id, record_cleanup).await?;
    let subject_deleted = tx
        .execute(
            "DELETE FROM watch_tower.subject WHERE id=$1",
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
    let mut result = json!({"erased":true,"subject_id":request.subject_id,"subject_hash":subject_hash,
        "deleted_tables":deleted_tables,
        "deleted_rows":deleted_rows,"openfga_relationships_removed":tuple_keys.len(),
        "source_connections_removed":connections,"external_provider_and_backup_erasure":"separate provider and backup retention procedures still required"});
    crate::record_files::report_pending(&mut result, crate::record_files::pending(&tx, Some(&subject_hash), None).await?);
    tx.commit().await?;
    Ok(result)
}

async fn subject_erasure_tables(tx: &tokio_postgres::Transaction<'_>) -> Result<Vec<EraseTable>> {
    let rows = tx.query(
        "SELECT n.nspname,c.relname,
                bool_or(a.attname='subject_id') AS has_subject_id,
                CASE WHEN bool_or(a.attname=s.owner_column) THEN s.owner_column END,
                s.owner_binding_type
         FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
         JOIN watch_tower.subject_erasure_schema s ON s.schema_name=n.nspname
         JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
         WHERE c.relkind IN ('r','p') AND NOT c.relispartition
         GROUP BY n.nspname,c.relname,s.owner_column,s.owner_binding_type
         HAVING bool_or(a.attname='subject_id') OR bool_or(a.attname=s.owner_column)
         ORDER BY n.nspname,c.relname",
        &[],
    ).await?;
    Ok(rows.iter().map(|row| EraseTable {
        schema: row.get(0),
        table: row.get(1),
        has_subject_id: row.get(2),
        owner_scope: row.get::<_, Option<String>>(3).zip(row.get(4)),
    }).collect())
}

async fn subject_erasure_owners(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    tables: &[EraseTable],
) -> Result<std::collections::BTreeMap<String, Vec<String>>> {
    let mut owners = std::collections::BTreeMap::<String, Vec<String>>::new();
    for row in tx.query(
        "SELECT binding_type,external_id,shared FROM watch_tower.subject_erasure_owners($1)",
        &[&subject],
    ).await? {
        ensure!(
            !row.get::<_, bool>(2),
            "external owner mapping is shared with another subject; refusing cross-subject deletion",
        );
        owners.entry(row.get(0)).or_default().push(row.get(1));
    }
    for table in tables.iter().filter(|table| table.has_subject_id) {
        let Some((column, binding_type)) = &table.owner_scope else { continue; };
        let Some(ids) = owners.get(binding_type) else { continue; };
        let shared = tx.query_one(
            &format!(
                "SELECT EXISTS(SELECT FROM {} WHERE subject_id::text<>$1 AND {}::text=ANY($2::text[]))",
                erase_table_sql_name(table), quote_identifier(column),
            ),
            &[&subject,ids],
        ).await?.get::<_,bool>(0);
        ensure!(!shared, "external owner mapping is shared with another subject in registered storage");
    }
    Ok(owners)
}

async fn read_fga_tuples(
    http: &reqwest::Client,
    api_url: &reqwest::Url,
    store_id: &str,
    model_id: &str,
    api_token: Option<&str>,
    include: impl Fn(&Value) -> bool,
) -> Result<Vec<Value>> {
    let url = format!(
        "{}/stores/{store_id}/read",
        api_url.as_str().trim_end_matches('/')
    );
    let mut continuation = None::<String>;
    let mut tuples = Vec::new();
    loop {
        let mut body = json!({"authorization_model_id":model_id,"page_size":100});
        if let Some(token) = &continuation {
            body["continuation_token"] = json!(token);
        }
        let mut outbound = http.post(&url).json(&body);
        if let Some(token) = api_token {
            outbound = outbound.bearer_auth(token);
        }
        let response: Value = outbound.send().await?.error_for_status()?.json().await?;
        if let Some(page) = response["tuples"].as_array() {
            tuples.extend(page.iter().filter(|tuple| include(tuple)).cloned());
        }
        let next = response["continuation_token"]
            .as_str()
            .filter(|token| !token.is_empty());
        let Some(next) = next else {
            return Ok(tuples);
        };
        ensure!(continuation.as_deref() != Some(next), "OpenFGA tuple pagination did not advance");
        continuation = Some(next.to_owned());
    }
}

fn erase_table_key(table: &EraseTable) -> String {
    format!("{}.{}", table.schema, table.table)
}

fn erase_table_sql_name(table: &EraseTable) -> String {
    format!("{}.{}", quote_identifier(&table.schema), quote_identifier(&table.table))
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

fn valid_consent_scope(scope: &str) -> bool {
    scope.rsplit_once('.').is_some_and(|(domain,action)| {
        !domain.is_empty() && domain.len()<=64 && matches!(action,"read" | "write")
            && domain.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit()
                || matches!(byte,b'_'|b'-'))
    })
}

async fn change_role(
    database_url: &str,
    request: RoleChangeRequest,
    operation: &str,
) -> Result<serde_json::Value> {
    validate_identity(
        &request.issuer,
        &request.client_id,
        &request.external_subject,
    )?;
    let domain = request.domain.as_str();
    ensure!(
        !domain.is_empty() && domain.len() <= 64 && domain.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte,b'_'|b'-')),
        "invalid Super Planet domain"
    );
    ensure!(
        valid_token(&request.actor_identity, 255),
        "invalid Super Planet role change"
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
    let followup = matches!(operation, "grant-followup-role" | "revoke-followup-role");
    let grant = matches!(operation, "grant-role" | "grant-followup-role");
    if followup {
        ensure!(
            store::followup_role_registered(&*tx, domain, &request.role).await?,
            "follow-up role is not registered for this domain"
        );
    } else {
        ensure!(matches!(request.role.as_str(), "reader" | "writer"), "invalid Super Planet access role");
    }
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
        .context("role subject has no active Super Planet identity link")?;
    let subject_id: String = row.get(0);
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
            "SELECT lifecycle_state FROM watch_tower.subject WHERE id=$1 FOR UPDATE",
            &[&subject_id],
        )
        .await?
        .get(0);
    ensure!(
        lifecycle_state == "active",
        "cannot change a role while subject erasure is in progress"
    );

    let (relation, object) = if followup {
        ("assignee",crate::auth::review_role_object(domain,&subject_id,&request.role))
    } else {
        (request.role.as_str(), crate::auth::domain_resource_object(domain, &subject_id))
    };
    let tuple = json!({
        "user": store::fga_user_key(&request.issuer, &request.external_subject),
        "relation": relation,
        "object": object,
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
    if let Some(token) = crate::settings::optional_secret("OPENFGA_API_TOKEN")? {
        outbound = outbound.bearer_auth(token);
    }
    let fga_result = outbound
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);
    let succeeded = fga_result.is_ok();
    if succeeded && !grant && !followup && request.role == "writer" {
        tx.execute(
            "UPDATE watch_tower.data_connection SET revoked_at=now(),code_hash=NULL
             WHERE (subject_id,domain_id,issuer,issuer_subject)=($1,$2,$3,$4) AND revoked_at IS NULL",
            &[&subject_id,&domain,&request.issuer,&request.external_subject],
        ).await?;
        tx.execute(
            "UPDATE watch_tower.ingest_source SET enabled=false
             WHERE (subject_id,domain_id,issuer,issuer_subject)=($1,$2,$3,$4) AND enabled",
            &[&subject_id,&domain,&request.issuer,&request.external_subject],
        ).await?;
    }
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

async fn register_followup_role(database_url: &str, request: FollowupRoleRegistration) -> Result<Value> {
    ensure!(valid_consent_scope(&format!("{}.read",request.domain)) &&
        watch_tower_core::followups::valid_role(&request.role) &&
        valid_token(&request.actor_identity,255), "invalid follow-up role registration");
    ensure!(
        request.recipient_binding_types.len() <= 8
            && request.recipient_binding_types.iter().all(|kind| valid_token(kind, 120))
            && request.recipient_binding_types.iter().collect::<std::collections::HashSet<_>>().len()
                == request.recipient_binding_types.len(),
        "invalid recipient account binding types"
    );
    let pool = store::connect(database_url).await?;
    let db = pool.get().await?;
    db.execute(
        "INSERT INTO watch_tower.followup_role(domain_id,role,registered_by,recipient_binding_types)
         VALUES ($1,$2,$3,$4) ON CONFLICT (domain_id,role) DO UPDATE SET
            registered_by=EXCLUDED.registered_by, recipient_binding_types=EXCLUDED.recipient_binding_types",
        &[&request.domain,&request.role,&request.actor_identity,&request.recipient_binding_types],
    ).await?;
    Ok(json!({"domain":request.domain,"role":request.role,"registered":true,
        "recipient_binding_types":request.recipient_binding_types}))
}

fn subject_hash(subject_id: &str) -> String {
    let hash = digest(&SHA256, subject_id.as_bytes());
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
            && valid_token(&request.granted_by_identity, 255),
        "invalid operator provisioning identifier"
    );
    ensure!(
        request.external_bindings.len() <= 32
            && request
                .external_bindings
                .iter()
                .all(|(binding_type, id)| valid_token(binding_type, 120) && valid_token(id, 255)),
        "invalid external account binding",
    );
    ensure!(
        request.timezone.len() <= 128 && !request.timezone.trim().is_empty(),
        "invalid subject timezone"
    );
    ensure!(
        request.consent_scopes.len() <= 4
            && request
                .consent_scopes
                .iter()
                .all(|scope| valid_consent_scope(scope)),
        "unsupported consent scope"
    );

    let policy_pool = store::connect(database_url).await?;
    let mut client = policy_pool.get().await?;
    let tx = client.transaction().await?;
    let external_bindings = serde_json::to_value(&request.external_bindings)?;
    let bindings_allowed: bool = tx
        .query_one(
            "SELECT NOT EXISTS (
                SELECT FROM jsonb_each_text($2) AS b(binding_type, external_id)
                LEFT JOIN watch_tower.identity_binding_policy p USING (binding_type)
                WHERE octet_length(b.external_id) > coalesce(p.max_external_id_bytes, 160)
                   OR (p.required_client_id IS NOT NULL AND p.required_client_id <> $1)
                   OR p.excluded_client_id = $1
                   OR (p.external_id_pattern IS NOT NULL AND b.external_id !~ p.external_id_pattern)
             )",
            &[&request.client_id, &external_bindings],
        )
        .await?
        .get(0);
    ensure!(
        bindings_allowed,
        "external account binding is not allowed for this identity client or identifier"
    );
    let subject_hash = subject_hash(&request.subject_id);
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
        &[&format!("subject-lifecycle:{subject_hash}")],
    )
    .await?;
    let erased: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM watch_tower.erased_subject WHERE subject_hash=$1)",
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
        "INSERT INTO watch_tower.subject(id,timezone) VALUES($1,$2)
         ON CONFLICT(id) DO UPDATE SET timezone=EXCLUDED.timezone",
        &[&request.subject_id, &request.timezone],
    )
    .await
    .context("provisioning Super Planet subject")?;
    let lifecycle_state: String = tx
        .query_one(
            "SELECT lifecycle_state FROM watch_tower.subject WHERE id=$1 FOR UPDATE",
            &[&request.subject_id],
        )
        .await?
        .get(0);
    ensure!(
        lifecycle_state == "active",
        "cannot link an identity while subject erasure is in progress"
    );
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(
            'identity-link:'||watch_tower.identity_link_authority($1,$2,$3),0))",
        &[&request.issuer,&request.client_id,&request.external_subject],
    ).await?;
    tx.execute(
        "INSERT INTO watch_tower.identity_link
            (issuer,client_id,external_subject,subject_id,revoked_at)
         VALUES($1,$2,$3,$4,NULL)
         ON CONFLICT(issuer,client_id,external_subject) DO UPDATE SET
            subject_id=EXCLUDED.subject_id,
            linked_at=now(),revoked_at=NULL",
        &[
            &request.issuer,
            &request.client_id,
            &request.external_subject,
            &request.subject_id,
        ],
    )
    .await
    .context("linking external identity to Super Planet subject")?;
    tx.execute(
        "INSERT INTO watch_tower.external_subject_binding
            (subject_id,binding_type,authority,external_id,confirmed_by,confirmed_at)
         SELECT l.subject_id,b.key,watch_tower.identity_link_authority(l.issuer,l.client_id,l.external_subject),
                b.value,'watch_tower.identity_link',l.linked_at
         FROM watch_tower.identity_link l CROSS JOIN LATERAL jsonb_each_text($4) b
         WHERE (l.issuer,l.client_id,l.external_subject)=($1,$2,$3)
         ON CONFLICT (subject_id,binding_type,authority) DO UPDATE
         SET external_id=EXCLUDED.external_id,confirmed_at=EXCLUDED.confirmed_at,revoked_at=NULL",
        &[&request.issuer,&request.client_id,&request.external_subject,&external_bindings],
    ).await.context("linking external accounts to Super Planet identity")?;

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
        valid_consent_scope(&request.scope) && valid_token(&request.actor_identity, 255),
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
    tx.query_one(
        "SELECT watch_tower.cancel_invalid_goal_followups($1,$2)",
        &[&subject_id, &request.client_id],
    ).await?;
    tx.query_one("SELECT watch_tower.cancel_invalid_state_followups()", &[]).await?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in WATCH_TOWER_TEST_DATABASE_URL"]
    async fn provisioned_account_bindings_follow_identity_scope_and_revocation() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("WATCH_TOWER_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = store::connect(&url).await?;
        let issuer = "https://binding-fixture.example";
        let owner_binding = "archive.owner";
        let request = |subject: &str, bindings: Value| {
            serde_json::from_value::<ProvisionRequest>(json!({
                "operation_id":"binding-test","issuer":issuer,"client_id":"fixture-library-client",
                "external_subject":"binding-user","subject_id":subject,"timezone":"UTC",
                "granted_by_identity":"fixture","external_bindings":bindings
            }))
        };
        let db = pool.get().await?;
        db.execute(
            "INSERT INTO watch_tower.identity_binding_policy
                (binding_type, required_client_id, external_id_pattern)
             VALUES ('library.account', 'fixture-library-client', '^library-[a-z]+$'),
                    ('study.account', NULL, '^study-[a-z]+$'),
                    ($1, NULL, '^archive-[a-z]+$')",
            &[&owner_binding],
        ).await?;
        for bindings in [
            json!({"workflow.recipient":"invalid/recipient"}),
            json!({"library.account":"invalid-library"}),
        ] {
            let error = provision(&url, request("binding-target", bindings)?).await.unwrap_err();
            assert!(error.to_string().contains("external account binding is not allowed"), "{error:#}");
        }
        provision(&url, request("binding-target", json!({
            (owner_binding):"archive-fixture",
            "workflow.recipient":"workflow-user","library.account":"library-id","study.account":"study-id"
        }))?).await?;
        let identity = watch_tower_core::policy::ExternalIdentity {
            issuer: issuer.into(),
            client_id: "fixture-library-client".into(),
            subject: "binding-user".into(),
        };
        let mapped = store::resolve_identity(&pool,&identity).await?
            .context("existing account mapping")?;
        assert_eq!(mapped.external_binding(owner_binding),Some("archive-fixture"));
        assert_eq!(mapped.external_binding("library.account"),Some("library-id"));
        assert_eq!(mapped.external_binding("study.account"),Some("study-id"));
        provision(&url, serde_json::from_value(json!({
            "operation_id":"binding-assignee-test","issuer":issuer,"client_id":"study-client",
            "external_subject":"assignee-user","subject_id":"binding-assignee","timezone":"UTC",
            "external_bindings":{"workflow.recipient":"workflow-user"},"granted_by_identity":"fixture"
        }))?).await?;
        assert_eq!(store::subject_linked_accounts(
            &**db,"binding-assignee", &["workflow.recipient".into()],
        ).await?
            .get(&store::fga_user_key(issuer,"assignee-user")).map(String::as_str),Some("workflow-user"));
        db.execute(
            "UPDATE watch_tower.external_subject_binding SET revoked_at=now()-interval '1 hour'
             WHERE subject_id='binding-target' AND binding_type='study.account'", &[],
        ).await?;
        revoke_identity(&url, RevokeIdentityRequest {
            issuer:issuer.into(),client_id:"fixture-library-client".into(),
            external_subject:"binding-user".into(),actor_identity:"fixture".into(),
        }).await?;
        assert!(store::resolve_identity(&pool,&identity).await?.is_none());
        provision(&url, request("binding-target",json!({}))?).await?;
        let restored = store::resolve_identity(&pool,&identity).await?.context("identity reprovisioned")?;
        assert_eq!(restored.external_binding(owner_binding),Some("archive-fixture"));
        assert_eq!(restored.external_binding("library.account"),Some("library-id"));
        assert!(restored.external_binding("study.account").is_none());
        provision(&url, request("binding-other-subject",json!({}))?).await?;
        let reassigned = store::resolve_identity(&pool,&identity).await?.context("identity reassigned")?;
        assert_eq!(reassigned.subject_id,"binding-other-subject");
        assert!(reassigned.external_binding(owner_binding).is_none());
        assert!(reassigned.external_binding("library.account").is_none());
        assert!(reassigned.external_binding("workflow.recipient").is_none());
        provision(&url, request("binding-other-subject",json!({
            "workflow.recipient":"workflow-user","library.account":"library-id"
        }))?).await?;
        let verified = store::resolve_identity(&pool,&identity).await?
            .context("the explicitly supplied account links to the new subject")?;
        assert_eq!(verified.subject_id,"binding-other-subject");
        assert_eq!(verified.external_binding("library.account"),Some("library-id"));
        assert_eq!(verified.external_binding("workflow.recipient"),Some("workflow-user"));
        assert!(verified.external_binding(owner_binding).is_none());
        assert!(db.query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.external_subject_binding WHERE subject_id='binding-target')
               AND NOT EXISTS(SELECT FROM information_schema.columns WHERE table_schema='watch_tower'
                              AND table_name='identity_link' AND column_name IN ('fitness_owner_id','openhuman_user_id'))",
            &[],
        ).await?.get::<_,bool>(0));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in WATCH_TOWER_TEST_DATABASE_URL"]
    async fn subject_erasure_uses_registered_owner_scopes_and_preserves_other_subjects() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("WATCH_TOWER_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = store::connect(&url).await?;
        let mut db = pool.get().await?;
        db.batch_execute(r#"
            INSERT INTO watch_tower.subject(id,timezone)
            VALUES ('erase-target','UTC'),('retain-target','UTC');
            INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
            VALUES ('https://fixture.example','erasure-test','erased-user','erase-target');
            INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds)
            SELECT sha256(convert_to(id,'UTF8')),id,'library','reader',ARRAY['reading.session']
            FROM watch_tower.subject WHERE id IN ('erase-target','retain-target');
            INSERT INTO watch_tower.data_connection
              (subject_id,domain_id,source_id,mode,issuer,issuer_client_id,issuer_subject,write_grant_id,scope,expires_at)
            SELECT id,'library','reader','managed','https://fixture.example','erasure-test',id,'fixture',
                   '{"domain_id":"library","source_id":"reader","allowed_kinds":["reading.session"]}',now()+interval '10 minutes'
            FROM watch_tower.subject WHERE id IN ('erase-target','retain-target');
            INSERT INTO watch_tower.external_subject_binding
                (subject_id,binding_type,authority,external_id,confirmed_by,consent_version)
            VALUES ('erase-target','library.patient.external','fixture-hospital','Patient/erase','test',1),
                   ('retain-target','library.patient.external','fixture-hospital','Patient/retain','test',1);
            INSERT INTO watch_tower.source_connection(subject_id,connection_type,connection_key)
            VALUES ('erase-target','library-fixture','reader-account'),
                   ('erase-target','room-sensor','entry-counter'),
                   ('retain-target','library-fixture','reader-account');
            CREATE SCHEMA library_fixture;
            CREATE TABLE library_fixture.legacy_account(account_key text PRIMARY KEY);
            CREATE TABLE library_fixture.entry(id text PRIMARY KEY,subject_id text,account_key text);
            INSERT INTO library_fixture.legacy_account VALUES ('main-account'),('retained-account');
            INSERT INTO library_fixture.entry VALUES
             ('target','erase-target','main-account'),('earlier',NULL,'main-account'),
             ('someone-else','retain-target','main-account'),('other',NULL,'retained-account');
            INSERT INTO watch_tower.subject_erasure_schema(schema_name,owner_column,owner_binding_type)
            VALUES ('library_fixture','account_key','library.owner');
            INSERT INTO watch_tower.subject_erasure_record_owner(binding_type,domain_id,record_type_filter,payload_field)
            VALUES ('library.owner','library','library-fixture','legacy_key');
            INSERT INTO watch_tower.external_subject_binding(subject_id,binding_type,authority,external_id,confirmed_by)
            VALUES ('retain-target','library.owner','fixture','main-account','test'),
                   ('retain-target','archive.owner','fixture','main-account','test');
            INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema)
            VALUES ('library-fixture','library','{"type":"object"}');
            INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at,payload)
            VALUES ('erase-target','library','same-id','library-fixture',now(),'{"legacy_key":"main-account"}'),
                   ('retain-target','library','same-id','library-fixture',now(),'{"legacy_key":"retained-account"}'),
                   ('retain-target','library','soft-sibling','library-fixture',now(),'{"legacy_key":"main-account"}');
            SELECT watch_tower.append_record_revision(r,'test','created')
            FROM watch_tower.record r
            WHERE (subject_id,domain_id,id) IN (('erase-target','library','same-id'),('retain-target','library','soft-sibling'));
            SELECT watch_tower.apply_record_change(
                'erase-target','library','same-id',1,NULL,NULL,NULL,NULL,true,'test');
            SELECT watch_tower.apply_record_change(
                'retain-target','library','soft-sibling',1,NULL,NULL,NULL,NULL,true,'test');
        "#).await?;
        let date = chrono::Utc::now().date_naive();
        for subject in ["erase-target", "retain-target"] {
            let habit = crate::ingest::create_habit(&pool, subject, &json!({
                "domain_id":"library","aggregation":"checkin","title":"Book returned",
                "cadence":"daily","target_value":1,"timezone":"UTC","starts_on":date
            })).await?;
            crate::timetable::goals::change(&pool, subject, "library", "fixture", &json!({
                "recurring_action_id":habit["recurring_action_id"],"operation":"check_in","local_date":date,"status":"completed"
            })).await?;
        }
        let request = EraseSubjectRequest {
            subject_id: "erase-target".into(),
            actor_identity: "test".into(),
            confirmation: "test".into(),
        };
        let listener = tokio::net::TcpListener::bind(("127.0.0.1",0)).await?;
        let fga = reqwest::Url::parse(&format!("http://{}", listener.local_addr()?))?;
        let linked_user = store::fga_user_key("https://fixture.example", "erased-user");
        let target_record_access = json!({"user":"user:other","relation":"reader",
            "object":crate::auth::domain_resource_object("health", "erase-target")});
        let target_followup = json!({"user":"user:other","relation":"assignee",
            "object":crate::auth::review_role_object("library", "erase-target", "reviewer")});
        let linked_access = json!({"user":linked_user,"relation":"writer",
            "object":crate::auth::domain_resource_object("study", "retain-target")});
        let linked_followup = json!({"user":linked_user,"relation":"assignee",
            "object":crate::auth::review_role_object("library", "retain-target", "reviewer")});
        let expected = vec![target_record_access, target_followup, linked_access, linked_followup];
        let mut tuples: Vec<Value> = expected.iter().map(|key| json!({"key":key})).collect();
        tuples.push(json!({"key":{"user":"user:other","relation":"reader",
            "object":crate::auth::domain_resource_object("health", "retain-target")}}));
        let deleted = std::sync::Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
        let capture = deleted.clone();
        let router = axum::Router::new()
            .route("/stores/test/read", axum::routing::post(move || {
                let tuples = tuples.clone();
                async move { axum::Json(json!({"tuples":tuples})) }
            }))
            .route("/stores/test/write", axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let capture = capture.clone();
                async move {
                    capture.lock().await.extend(body["deletes"]["tuple_keys"].as_array().unwrap().clone());
                    axum::Json(json!({}))
                }
            }));
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let http = reqwest::Client::new();
        let error = erase_subject_transaction(&mut db, &request, &http, &fga, "test", "model", None)
            .await.expect_err("a shared account must block whole-subject erasure");
        assert!(error.to_string().contains("shared with another subject"));
        assert!(db.query_one(
            "SELECT EXISTS(SELECT FROM watch_tower.record WHERE subject_id='erase-target')", &[],
        ).await?.get::<_,bool>(0));
        db.execute(
            "DELETE FROM watch_tower.external_subject_binding
              WHERE (subject_id,binding_type)=('retain-target','library.owner')", &[],
        ).await?;
        assert!(db.query_one(
            "SELECT shared FROM watch_tower.subject_erasure_owners('erase-target')
              WHERE (binding_type,external_id)=('library.owner','main-account')", &[],
        ).await?.get::<_,bool>(0), "a deleted sibling retains its ownership scope");
        assert!(db.query_one(
            "SELECT watch_tower.dispose_record('retain-target','library','soft-sibling')", &[],
        ).await?.get::<_,bool>(0));
        let error = erase_subject_transaction(&mut db, &request, &http, &fga, "test", "model", None)
            .await.expect_err("explicit ownership in registered storage must also prevent account erasure");
        assert!(error.to_string().contains("shared with another subject in registered storage"));
        db.execute(
            "UPDATE library_fixture.entry SET account_key='retained-account' WHERE id='someone-else'", &[],
        ).await?;
        let result = erase_subject_transaction(&mut db, &request, &http, &fga, "test", "model", None).await?;
        assert_eq!(result["erased"],true);
        assert_eq!(result["source_connections_removed"],json!([
            {"connection_type":"library-fixture","connection_key":"reader-account"},
            {"connection_type":"room-sensor","connection_key":"entry-counter"}
        ]));
        let deleted = deleted.lock().await;
        assert_eq!(deleted.len(), expected.len());
        assert!(expected.iter().all(|tuple| deleted.contains(tuple)));
        assert!(db.query_one(
            "SELECT NOT EXISTS(SELECT FROM watch_tower.subject WHERE id='erase-target')
                AND NOT EXISTS(SELECT FROM watch_tower.record WHERE subject_id='erase-target')
                AND NOT EXISTS(SELECT FROM watch_tower.source_connection WHERE subject_id='erase-target')
                AND NOT EXISTS(SELECT FROM watch_tower.ingest_source WHERE subject_id='erase-target')
                AND NOT EXISTS(SELECT FROM watch_tower.data_connection WHERE subject_id='erase-target')
                AND EXISTS(SELECT FROM watch_tower.ingest_source WHERE subject_id='retain-target')
                AND EXISTS(SELECT FROM watch_tower.data_connection WHERE subject_id='retain-target')
                AND NOT EXISTS(SELECT FROM watch_tower.external_subject_binding
                    WHERE (subject_id,binding_type)=('erase-target','library.patient.external'))
                AND EXISTS(SELECT FROM watch_tower.external_subject_binding
                    WHERE (subject_id,binding_type)=('retain-target','library.patient.external'))
                AND EXISTS(SELECT FROM watch_tower.source_connection
                    WHERE (subject_id,connection_type,connection_key)=('retain-target','library-fixture','reader-account'))
                AND NOT EXISTS(SELECT FROM watch_tower.recurring_action WHERE subject_id='erase-target')
                AND NOT EXISTS(SELECT FROM watch_tower.habit_checkin WHERE subject_id='erase-target')
                AND EXISTS(SELECT FROM watch_tower.recurring_action WHERE subject_id='retain-target')
                AND EXISTS(SELECT FROM watch_tower.habit_checkin WHERE subject_id='retain-target')
                AND EXISTS(SELECT FROM watch_tower.record
                           WHERE (subject_id,domain_id,id)=('retain-target','library','same-id'))
                AND EXISTS(SELECT FROM watch_tower.external_subject_binding
                           WHERE (subject_id,binding_type)=('retain-target','archive.owner'))
                AND (SELECT array_agg(account_key ORDER BY account_key) FROM library_fixture.legacy_account)=ARRAY['retained-account']
                AND (SELECT array_agg(id ORDER BY id) FROM library_fixture.entry)=ARRAY['other','someone-else']",
            &[],
        ).await?.get::<_,bool>(0));
        server.abort();
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in WATCH_TOWER_TEST_DATABASE_URL"]
    async fn record_manifest_reapplies_record_and_source_hashes_without_crossing_domains() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("WATCH_TOWER_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = store::connect(&url).await?;
        let db = pool.get().await?;
        db.batch_execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES ('synthetic-mvp','UTC');
             INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema)
             SELECT 'manifest-note',domain,'{\"type\":\"object\"}'
             FROM unnest(ARRAY['archive','study','library']) AS domains(domain);
             INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at)
             SELECT 'synthetic-mvp',domain_id,'restored-note',id,now()
             FROM watch_tower.timetable_record_type WHERE id='manifest-note';
             INSERT INTO watch_tower.record_revision(subject_id,domain_id,record_id,revision,actor_id,operation,snapshot)
             SELECT subject_id,domain_id,id,1,'fixture:writer','created',to_jsonb(r) FROM watch_tower.record r;
             INSERT INTO watch_tower.state_machine_definition(domain_id,machine_id,version,entity_key_field,
                 initial_state,transitions,registered_by)
             SELECT domain_id,'restore-fixture',1,'id','{}','[]','fixture' FROM watch_tower.record;
             INSERT INTO watch_tower.state_machine_current(subject_id,domain_id,machine_id,entity_id,
                 definition_version,state)
             SELECT subject_id,domain_id,'restore-fixture',id,1,jsonb_build_object('domain',domain_id)
             FROM watch_tower.record;
             INSERT INTO watch_tower.state_machine_transition(subject_id,domain_id,machine_id,entity_id,
                 input_kind,kind,source_id,event_key,schema_version,occurred_at,definition_version,
                 previous_state,current_state,applied)
             SELECT subject_id,domain_id,'restore-fixture',id,'record',record_type,'record',
                 id||':1',1,occurred_at,1,'{}',jsonb_build_object('domain',domain_id),true
             FROM watch_tower.record;
             SELECT watch_tower.register_record_source_identity(
                'synthetic-mvp','library','restored-note','catalog-lineage:books:note');
             INSERT INTO watch_tower.record_retention_hold
                 (subject_id,domain_id,record_id,authority_reference,created_by)
             VALUES ('synthetic-mvp','study','restored-note','test-hold','fixture:operator');",
        ).await?;
        let fingerprints = db.query_one(
            "SELECT watch_tower.record_scope_hash('synthetic-mvp','archive','restored-note'),
                    watch_tower.record_scope_hash('synthetic-mvp','library','restored-note'),
                    watch_tower.record_source_scope_hash('synthetic-mvp','library','catalog-lineage:books:note'),
                    watch_tower.record_scope_hash('synthetic-mvp','library','missing-note')",
            &[],
        ).await?;
        let archive: String = fingerprints.get(0);
        let library: String = fingerprints.get(1);
        let source: String = fingerprints.get(2);
        let absent: String = fingerprints.get(3);
        let file = "a".repeat(48);
        let root = std::env::temp_dir().join(format!("watch-tower-restored-files-{}-{}",
            std::process::id(), chrono::Utc::now().timestamp_micros()));
        tokio::fs::create_dir(&root).await?;
        tokio::fs::write(root.join(&file), b"restored original").await?;
        db.execute("INSERT INTO watch_tower.record_file
            (id,subject_id,domain_id,record_type,uploader,request_key,filename,media_type,byte_count,sha256,ready_at,record_id,committed_offset)
          VALUES ($1,'synthetic-mvp','archive','manifest-note','fixture','original','restored.pdf','application/pdf',
            17,encode(sha256(convert_to('restored original','UTF8')),'hex'),now(),'restored-note',17)", &[&file]).await?;
        db.execute("INSERT INTO watch_tower.record_revision_file(subject_id,domain_id,record_id,revision,file_id)
            VALUES ('synthetic-mvp','archive','restored-note',1,$1)", &[&file]).await?;
        let manifest_request = |format: &str| ErasureManifestRequest {
            format:format.into(),
            subject_hashes:Vec::new(),
            record_hashes:vec![archive.clone(),source.clone(),absent.clone()],
            actor_identity:"fixture:operator".into(),
            confirmation:"REAPPLY ERASURE MANIFEST".into(),
        };
        let refused = reapply_erasure_manifest(&url,manifest_request("health-watch-tower-erasure-manifest-v1"))
            .await.expect_err("old manifest formats must be rejected");
        assert!(refused.to_string().contains("unsupported erasure manifest format"));
        let missing_domain = json!({
            "subject_id":"synthetic-mvp","record_id":"restored-note",
            "actor_identity":"fixture:operator","confirmation":"ERASE synthetic-mvp/restored-note"
        });
        assert!(serde_json::from_value::<EraseRecordRequest>(missing_domain).is_err());

        let record_request = |domain| EraseRecordRequest {
            subject_id:"synthetic-mvp".into(),
            domain_id:String::from(domain),
            record_id:"restored-note".into(),
            actor_identity:"fixture:operator".into(),
            confirmation:format!("ERASE synthetic-mvp/{domain}/restored-note"),
        };
        let held = erase_record(&url,record_request("study")).await
            .expect_err("only the held record's domain should be blocked");
        assert!(held.to_string().contains("active documented retention hold"));
        let report = reapply_erasure_manifest(&url,manifest_request(ERASURE_MANIFEST_FORMAT)).await?;
        let retry = erase_record(&url,record_request("archive")).await?;
        assert_eq!(retry["record_hash"],archive);
        assert_eq!(retry["already_absent"],true);
        assert_eq!(report["reapplied"],3);
        assert_eq!(retry["awaiting_file_deletion"],true);
        assert!(root.join(&file).exists());
        crate::record_files::reap(&pool,&root).await?;
        assert!(!root.join(&file).exists());
        tokio::fs::remove_dir(root).await?;
        let report = reapply_erasure_manifest(&url,manifest_request(ERASURE_MANIFEST_FORMAT)).await?;
        assert!(report["results"].as_array().unwrap().iter().all(|item| item["erased"]==true));
        let remaining = db.query(
            "SELECT domain_id FROM watch_tower.record WHERE subject_id='synthetic-mvp' AND id='restored-note'", &[],
        ).await?;
        assert_eq!(remaining.len(),1);
        assert_eq!(remaining[0].get::<_,&str>(0),"study");
        let transitions = db.query(
            "SELECT domain_id,current_state FROM watch_tower.state_machine_transition
             WHERE subject_id='synthetic-mvp' AND machine_id='restore-fixture'",
            &[],
        ).await?;
        assert_eq!(transitions.len(),1);
        assert_eq!(transitions[0].get::<_,&str>(0),"study");
        assert_eq!(transitions[0].get::<_,Value>(1),json!({"domain":"study"}));
        let current = db.query(
            "SELECT domain_id,state FROM watch_tower.state_machine_current
             WHERE subject_id='synthetic-mvp' AND machine_id='restore-fixture'", &[],
        ).await?;
        assert_eq!(current.len(),1);
        assert_eq!(current[0].get::<_,&str>(0),"study");
        assert_eq!(current[0].get::<_,Value>(1),json!({"domain":"study"}));
        let manifest = export_erasure_manifest(&url).await?;
        assert_eq!(manifest["format"],ERASURE_MANIFEST_FORMAT);
        for hash in [archive,library,source,absent] {
            assert!(manifest["record_hashes"].as_array().unwrap().contains(&json!(hash)));
        }
        let insert = "INSERT INTO watch_tower.record(subject_id,domain_id,id,record_type,occurred_at)
                     VALUES ('synthetic-mvp',$1,'missing-note',$2,now())";
        let rejected = db.execute(insert,&[&"library",&"manifest-note"]).await
            .expect_err("an absent restored identity must remain blocked");
        assert!(rejected.as_db_error().unwrap().message().contains("erased record identity"));
        assert_eq!(db.execute(insert,&[&"study",&"manifest-note"]).await?,1);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in WATCH_TOWER_TEST_DATABASE_URL"]
async fn subject_erasure_uses_registered_record_redaction_and_rolls_back_on_failure() -> Result<()> {
    let scratch = crate::test_database::TestDatabase::new("WATCH_TOWER_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(scratch.url()).await?;
    let db = pool.get().await?;
    db.batch_execute(r#"
        INSERT INTO watch_tower.subject(id,timezone) VALUES ('review-record','UTC'),('review-subject','UTC'),('review-retain','UTC');
        INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema)
        VALUES ('note','review-erasure','{"type":"object"}');
        INSERT INTO watch_tower.record(id,subject_id,domain_id,record_type,occurred_at,payload)
        VALUES ('individual-note','review-record','review-erasure','note',now(),'{"projection_key":"individual-derived"}'),
               ('subject-note','review-subject','review-erasure','note',now(),'{"projection_key":"subject-derived"}'),
               ('subject-note','review-retain','review-erasure','note',now(),'{"projection_key":"retained-derived"}');

        CREATE SCHEMA review_derived;
        CREATE TABLE review_derived.entries(key text PRIMARY KEY, value text NOT NULL);
        INSERT INTO review_derived.entries VALUES ('individual-derived','synthetic'),('subject-derived','synthetic'),('retained-derived','synthetic');
        CREATE TABLE review_derived.block_redaction(enabled boolean);
        INSERT INTO watch_tower.subject_erasure_schema(schema_name) VALUES ('review_derived');
        CREATE FUNCTION review_derived.capture(input jsonb) RETURNS jsonb LANGUAGE sql STABLE AS $$
            SELECT r.payload FROM watch_tower.record r
             WHERE (r.subject_id,r.domain_id,r.id)=
                   (input->>'subject_id',input->>'domain_id',input->>'record_id')
        $$;
        CREATE FUNCTION review_derived.redact(input jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
        BEGIN
            IF EXISTS(SELECT FROM review_derived.block_redaction) THEN
                RAISE EXCEPTION 'fixture redaction blocked';
            END IF;
            DELETE FROM review_derived.entries WHERE key=input#>>'{captured,projection_key}';
            RETURN to_jsonb(FOUND);
        END $$;
        INSERT INTO watch_tower.record_lifecycle_consumer(id,capture_handler,redact_handler)
        VALUES('review-derived','review_derived.capture(jsonb)','review_derived.redact(jsonb)');
        INSERT INTO watch_tower.record_disposal_subscription(consumer,domain_filter,record_type_filter)
        VALUES('review-derived','review-erasure','note');
    "#).await?;
    let record = erase_record(scratch.url(),serde_json::from_value(json!({
        "subject_id":"review-record","domain_id":"review-erasure","record_id":"individual-note",
        "actor_identity":"review","confirmation":"ERASE review-record/review-erasure/individual-note"
    }))?).await?;
    assert_eq!(record["erased"],true);
    assert_eq!(record["updated_consumers"],json!(["review-derived"]));
    assert!(db.query_one(
        "SELECT NOT EXISTS(SELECT FROM review_derived.entries WHERE key='individual-derived')",&[],
    ).await?.get::<_,bool>(0));

    let local = tokio::net::TcpListener::bind(("127.0.0.1",0)).await?;
    let fga = reqwest::Url::parse(&format!("http://{}",local.local_addr()?))?;
    let router = axum::Router::new()
        .route("/stores/fixture/read",axum::routing::post(|| async {axum::Json(json!({"tuples":[]}))}));
    let server = tokio::spawn(async move {axum::serve(local,router).await});
    let mut client = pool.get().await?;
    let request = EraseSubjectRequest {
        subject_id:"review-subject".into(),actor_identity:"review".into(),confirmation:"fixture".into()
    };
    db.execute("INSERT INTO review_derived.block_redaction VALUES (true)", &[]).await?;
    let http = reqwest::Client::new();
    let error = erase_subject_transaction(&mut client,&request,&http,&fga,"fixture","model",None)
        .await.expect_err("redaction failure must stop subject erasure");
    assert!(error.chain().any(|cause| cause.to_string().contains("fixture redaction blocked")));
    assert!(db.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.record WHERE subject_id='review-subject')
                AND EXISTS(SELECT FROM review_derived.entries WHERE key='subject-derived')",&[],
    ).await?.get::<_,bool>(0));
    db.execute("DELETE FROM review_derived.block_redaction", &[]).await?;
    let erased = erase_subject_transaction(&mut client,&request,&http,&fga,"fixture","model",None).await;
    server.abort();
    assert_eq!(erased?["erased"],true);
    assert!(db.query_one(
        "SELECT NOT EXISTS(SELECT FROM watch_tower.record WHERE subject_id='review-subject')
                AND NOT EXISTS(SELECT FROM review_derived.entries WHERE key='subject-derived')
                AND EXISTS(SELECT FROM review_derived.entries WHERE key='retained-derived')
                AND EXISTS(SELECT FROM watch_tower.record WHERE subject_id='review-retain' AND id='subject-note')",&[],
    ).await?.get::<_,bool>(0));
    Ok(())
}
