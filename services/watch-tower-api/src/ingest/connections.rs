use super::*;
use axum::http::header::CACHE_CONTROL;
use watch_tower_core::policy::ExternalIdentity;

const BEGIN: &str = "begin_data_connection";
const STATUS: &str = "get_data_connection";
const REVOKE: &str = "revoke_data_connection";

pub(super) fn tools() -> Vec<Value> {
    let identifier = json!({"type":"string","minLength":1,"maxLength":160});
    let kinds = json!({"type":"array","maxItems":100,"items":identifier});
    let schema = |properties: Value, required: &[&str]| {
        json!({
            "type":"object","properties":properties,"required":required,"additionalProperties":false
        })
    };
    vec![
        json!({"name":BEGIN,"description":"Start an external or managed data connection. Give the short-lived, single-use claim code to the authorized publisher or worker. Never supply provider credentials here.",
            "inputSchema":schema(json!({"domain_id":identifier,"source_id":identifier,
                "mode":{"enum":["external","managed"]},"mqtt":{"type":"boolean","description":"Provision broker credentials when the recipient claims the connection."},"allowed_kinds":kinds,
                "allowed_series_kinds":kinds,"allowed_record_types":kinds}), &["domain_id","source_id","mode"])}),
        json!({"name":STATUS,"description":"Get the lifecycle status of a data connection.",
            "inputSchema":schema(json!({"domain_id":identifier,"source_id":identifier}), &["domain_id","source_id"]),
            "annotations":{"readOnlyHint":true}}),
        json!({"name":REVOKE,"description":"Revoke a data connection and disable its source credential.",
            "inputSchema":schema(json!({"domain_id":identifier,"source_id":identifier}), &["domain_id","source_id"])}),
    ]
}

pub(crate) async fn call(
    pool: &Pool,
    name: &str,
    subject: &str,
    identity: &ExternalIdentity,
    grant: &str,
    args: &Value,
) -> Result<Value> {
    let domain = required(args, "domain_id")?;
    let source = required(args, "source_id")?;
    for (field, value) in [("domain_id", domain), ("source_id", source)] {
        ensure_identifier(value, field).map_err(|(_, message)| anyhow::anyhow!(message))?;
    }
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(
        crate::store::lock_active_subject(&*tx, subject).await?,
        "subject is unavailable"
    );
    crate::store::lock_domain_consent(
        &tx,
        subject,
        &identity.client_id,
        domain,
        "records.write",
        Some(grant),
    )
    .await?;
    let result = match name {
        BEGIN => {
            let mut scope = args.clone();
            let mode_value = scope
                .as_object_mut()
                .context("invalid connection scope")?
                .remove("mode");
            let mode = mode_value
                .as_ref()
                .and_then(Value::as_str)
                .context("mode is required")?;
            ensure!(
                matches!(mode, "external" | "managed"),
                "invalid connection mode"
            );
            let requested: DataSourceRequest =
                serde_json::from_value(scope.clone()).context("invalid connection scope")?;
            validate_source_scope(&*tx, &requested.for_subject(subject))
                .await
                .map_err(|(_, message)| anyhow::anyhow!(message))?;
            let mut bytes = [0u8; 32];
            SystemRandom::new()
                .fill(&mut bytes)
                .map_err(|_| anyhow::anyhow!("could not generate a claim code"))?;
            let code = URL_SAFE_NO_PAD.encode(bytes);
            let hash = digest::digest(&digest::SHA256, code.as_bytes())
                .as_ref()
                .to_vec();
            let row = tx.query_opt(
                "INSERT INTO watch_tower.data_connection(subject_id,domain_id,source_id,mode,issuer,
                     issuer_client_id,issuer_subject,write_grant_id,scope,code_hash,expires_at)
                 SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,now()+interval '10 minutes'
                  WHERE NOT EXISTS (
                    SELECT FROM watch_tower.ingest_source s WHERE (s.subject_id,s.domain_id,s.source_id)=($1,$2,$3)
                      AND (s.enabled OR (s.issuer,s.issuer_client_id,s.issuer_subject)
                            IS DISTINCT FROM ($5::text,$6::text,$7::text)
                           OR NOT EXISTS (SELECT FROM watch_tower.data_connection c
                                WHERE (c.subject_id,c.domain_id,c.source_id)=($1,$2,$3) AND c.claimed_at IS NOT NULL)))
                 ON CONFLICT(subject_id,domain_id,source_id) DO UPDATE SET mode=excluded.mode,
                     issuer=excluded.issuer,issuer_client_id=excluded.issuer_client_id,issuer_subject=excluded.issuer_subject,
                     write_grant_id=excluded.write_grant_id,scope=excluded.scope,code_hash=excluded.code_hash,
                     expires_at=excluded.expires_at,revoked_at=NULL
                  WHERE (data_connection.code_hash IS NOT NULL AND data_connection.expires_at<=now())
                     OR data_connection.revoked_at IS NOT NULL
                 RETURNING expires_at",
                &[&subject,&domain,&source,&mode,&identity.issuer,&identity.client_id,&identity.subject,&grant,&scope,&hash],
            ).await?.context("source or pending connection already exists")?;
            json!({"status":"pending","source_id":source,"mode":mode,"claim_code":code,
                "expires_at":row.get::<_,DateTime<Utc>>(0),"claim_path":"/ingest/v1/connections/claim"})
        }
        STATUS => {
            let row = tx.query_opt(
                "SELECT mode,status FROM watch_tower.data_source_status
                 WHERE (subject_id,domain_id,source_id)=($1,$2,$3) AND mode IS NOT NULL",
                &[&subject,&domain,&source],
            ).await?.context("connection not found")?;
            json!({"source_id":source,"mode":row.get::<_,&str>(0),"status":row.get::<_,&str>(1)})
        }
        REVOKE => {
            ensure!(tx.execute(
                "UPDATE watch_tower.data_connection SET revoked_at=coalesce(revoked_at,now()),code_hash=NULL
                 WHERE (subject_id,domain_id,source_id)=($1,$2,$3)",
                &[&subject,&domain,&source],
            ).await? == 1, "connection not found");
            tx.execute(
                "UPDATE watch_tower.ingest_source SET enabled=false
                WHERE (subject_id,domain_id,source_id)=($1,$2,$3)",
                &[&subject, &domain, &source],
            )
            .await?;
            json!({"source_id":source,"status":"revoked"})
        }
        _ => anyhow::bail!("unknown data connection operation"),
    };
    tx.commit().await?;
    Ok(result)
}

type HttpError = (StatusCode, String);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Claim {
    mode: String,
}

pub(super) async fn claim(
    State(state): State<StateData>,
    headers: HeaderMap,
    Json(request): Json<Claim>,
) -> Result<([(axum::http::HeaderName, &'static str); 1], Json<Value>), HttpError> {
    let hash = source_token_hash(&headers)?;
    let denied = || {
        (
            StatusCode::UNAUTHORIZED,
            "connection cannot be claimed".into(),
        )
    };
    let mut db = state.pool.get().await.map_err(internal)?;
    let tx = db.transaction().await.map_err(internal)?;
    let row = tx
        .query_opt(
        "SELECT subject_id,issuer,issuer_client_id,issuer_subject,write_grant_id,scope,claimed_at IS NOT NULL
           FROM watch_tower.data_connection WHERE code_hash=$1 AND mode=$2 AND expires_at>now()
             AND revoked_at IS NULL",
            &[&hash, &request.mode],
        )
        .await
        .map_err(internal)?
        .ok_or_else(denied)?;
    let subject: String = row.get(0);
    let identity = ExternalIdentity {
        issuer: row.get(1),
        client_id: row.get(2),
        subject: row.get(3),
    };
    let grant: String = row.get(4);
    let args: Value = row.get(5);
    let reconnect: bool = row.get(6);
    let scope: DataSourceRequest = serde_json::from_value(args).map_err(internal)?;
    if !crate::store::lock_active_subject(&*tx, &subject)
        .await
        .map_err(internal)?
    {
        return Err(denied());
    }
    crate::store::lock_domain_consent(
        &tx,
        &subject,
        &identity.client_id,
        &scope.domain_id,
        "records.write",
        Some(&grant),
    )
    .await
    .map_err(|_| denied())?;
    let linked = tx.query_opt(
        "SELECT 1 FROM watch_tower.identity_link WHERE
          (issuer,client_id,external_subject,subject_id)=($1,$2,$3,$4) AND revoked_at IS NULL FOR SHARE",
        &[&identity.issuer,&identity.client_id,&identity.subject,&subject],
    ).await.map_err(internal)?.is_some();
    if !linked {
        return Err(denied());
    }
    if tx
        .execute(
            "UPDATE watch_tower.data_connection SET claimed_at=now(),code_hash=NULL
         WHERE code_hash=$1 AND mode=$2 AND expires_at>now() AND revoked_at IS NULL",
            &[&hash, &request.mode],
        )
        .await
        .map_err(internal)?
        != 1
    {
        return Err(denied());
    }
    let registration = issue_source_with_publisher(
        &state.pool,
        &tx,
        &scope.for_subject(&subject),
        Some((&identity, &grant)),
        reconnect,
        state.mqtt_broker.as_ref(),
        state.mqtt_bridge_token.as_deref().map(String::as_str),
    )
    .await?;
    tx.commit().await.map_err(internal)?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(registration)))
}

pub(crate) async fn managed_identity(
    pool: &deadpool_postgres::Pool,
    headers: &HeaderMap,
) -> Result<(Vec<u8>, tokio_postgres::Row), HttpError> {
    let hash = source_token_hash(headers)?;
    let row = pool.get().await.map_err(internal)?.query_opt(
        "SELECT s.subject_id,s.domain_id,s.source_id,
                watch_tower.identity_account_bindings(s.subject_id,s.issuer,s.issuer_client_id,s.issuer_subject)
         FROM watch_tower.ingest_source s JOIN watch_tower.data_connection c USING(subject_id,domain_id,source_id)
         WHERE (s.token_hash=$1 OR s.next_token_hash=$1) AND watch_tower.source_token_matches(s,$1) AND c.mode='managed' AND c.claimed_at IS NOT NULL AND c.revoked_at IS NULL
           AND (s.issuer,s.issuer_client_id,s.issuer_subject,s.write_grant_id)=
               (c.issuer,c.issuer_client_id,c.issuer_subject,c.write_grant_id)
           AND watch_tower.ingest_source_active(s)",
        &[&hash],
    ).await.map_err(internal)?.ok_or((StatusCode::UNAUTHORIZED,"invalid managed source token".into()))?;
    Ok((hash, row))
}

pub(super) async fn records(
    State(state): State<StateData>,
    Path(operation): Path<String>,
    headers: HeaderMap,
    Json(args): Json<Value>,
) -> Result<Json<Value>, HttpError> {
    let (hash, row) = managed_identity(&state.pool, &headers).await?;
    let subject: String = row.get(0);
    if args.get("domain_id").and_then(Value::as_str) != Some(row.get(1)) {
        return Err((
            StatusCode::FORBIDDEN,
            "domain does not match the source".into(),
        ));
    }
    let domain: &str = row.get(1);
    if crate::store::has_pending_record_erasure(&state.pool, &subject, domain)
        .await
        .map_err(internal)?
    {
        return Err((
            StatusCode::FORBIDDEN,
            "record erasure is pending for this domain".into(),
        ));
    }
    let source: String = row.get(2);
    let result = match operation.as_str() {
        "query" => {
            // Reconciliation only: return identity and revision for the worker's own records.
            let provenance = args
                .get("payload_contains")
                .and_then(|v| v.get("provenance"));
            if !provenance
                .is_some_and(|value| value.is_object() && !value.as_object().unwrap().is_empty())
            {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "a provenance filter is required".into(),
                ));
            }
            let mut result =
                crate::timetable::domain_records::query(&state.pool, &subject, &args, Some(&hash))
                    .await;
            if let Ok(value) = &mut result {
                if let Some(records) = value["records"].as_array_mut() {
                    for record in records {
                        *record = json!({"id":record["id"],"revision":record["revision"],
                            "payload":{"provenance":record["payload"]["provenance"]}});
                    }
                }
            }
            result
        }
        "write" => {
            let bindings = serde_json::from_value(row.get(3)).map_err(internal)?;
            write_registered_record_from_source(
                &state.pool,
                &subject,
                &format!("source:{source}"),
                &args,
                &bindings,
                Some(&hash),
            )
            .await
        }
        _ => return Err((StatusCode::NOT_FOUND, "unknown record operation".into())),
    };
    let response = result.map(Json).map_err(|error| {
        let erased_source = crate::timetable::domain_records::ERASED_SOURCE_IDENTITY;
        if error.to_string() == erased_source {
            (
                StatusCode::GONE,
                erased_source.into(),
            )
        } else if error.downcast_ref::<tokio_postgres::Error>().is_some() {
            internal(error)
        } else {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "record rejected by its source scope or record contract".into(),
            )
        }
    });
    if operation == "write" {
        if let (Err((status, _)), Some(kind)) = (&response, args["record_type"].as_str()) {
            super::source_failure::record(&state.pool,&hash,"record",&[kind],*status,
                "record_request_rejected",Some(kind)).await;
        }
    }
    response
}
