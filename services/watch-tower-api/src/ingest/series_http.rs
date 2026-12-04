use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{ensure_identifier, internal, mqtt_http, StateData};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SeriesRequest {
    kind: String,
    request_key: String,
    samples: Vec<Value>,
    parent_source_record_id: Option<String>,
    snapshot_revision: Option<i64>,
}

pub(super) async fn write(
    State(state): State<StateData>,
    headers: HeaderMap,
    Json(request): Json<SeriesRequest>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let hash = mqtt_http::ingest_source_hash(&state, &headers, "series").await?;
    write_source_series(&state.pool, &hash, request).await
}

pub(super) async fn write_source_series(
    pool: &deadpool_postgres::Pool,
    hash: &[u8],
    request: SeriesRequest,
) -> Result<Json<Value>, (StatusCode, String)> {
    let kind = request.kind.clone();
    let result = write_authorized_series(pool, hash, request).await;
    if let Err(error) = &result {
        super::source_failure::record(pool,hash,"series",&[&kind],error.response.0,
            error.reason,error.rejected_kind.as_deref()).await;
    }
    result.map_err(|error| error.response)
}

async fn write_authorized_series(
    pool: &deadpool_postgres::Pool,
    hash: &[u8],
    request: SeriesRequest,
) -> Result<Json<Value>, super::source_failure::RequestFailure> {
    ensure_identifier(&request.kind, "kind")?;
    ensure_identifier(&request.request_key, "request_key")?;
    let mut client = pool.get().await.map_err(internal)?;
    let tx = client.transaction().await.map_err(internal)?;
    let unauthorized = || (StatusCode::UNAUTHORIZED, "invalid source token".into());
    let scope = tx
        .query_opt(
            "SELECT domain_id,source_id,$2=ANY(allowed_series_kinds),subject_id
           FROM watch_tower.lock_ingest_source($1)",
            &[&hash, &request.kind],
        )
        .await
        .map_err(internal)?
        .ok_or_else(unauthorized)?;
    if !scope.get::<_, bool>(2) {
        return Err((
            StatusCode::FORBIDDEN,
            "source is not allowed to write this series kind".into(),
        ).into());
    }
    let domain: &str = scope.get(0);
    let source: &str = scope.get(1);
    let subject: &str = scope.get(3);
    let actor = format!("source:{source}");
    let mut args = json!({
        "source_id":source, "request_key":request.request_key, "samples":request.samples
    });
    if let Some(parent) = request.parent_source_record_id {
        ensure_identifier(&parent, "parent_source_record_id")?;
        args["parent_source_identity"] = json!({"source_id":source,"source_record_id":parent});
    }
    if let Some(revision) = request.snapshot_revision {
        args["snapshot_revision"] = json!(revision);
    }
    let result = crate::series::ingest(
        &tx,
        subject,
        &actor,
        domain,
        &request.kind,
        &args,
        crate::series::WriteOrigin::RegisteredSource,
    )
    .await
    .map_err(|error| {
        if error.downcast_ref::<tokio_postgres::Error>().is_some() {
            super::source_failure::RequestFailure::from(internal(error))
        } else {
            let reason = if error.downcast_ref::<crate::series::InvalidSampleValue>().is_some() {
                "series_sample_invalid"
            } else {
                "series_contract_rejected"
            };
            super::source_failure::RequestFailure {
                response:(StatusCode::UNPROCESSABLE_ENTITY,error.to_string()),
                reason,rejected_kind:Some(request.kind.clone()),
            }
        }
    })?;
    if result["status"] == "accepted" && result["inserted_count"].as_i64().is_some_and(|count| count>0) {
        super::rotation::confirm_write(&tx,subject,domain,hash).await.map_err(internal)?;
    }
    tx.commit().await.map_err(internal)?;
    Ok(Json(result))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EmptyWindow {
    kind: String,
    start: chrono::DateTime<chrono::Utc>,
    end: chrono::DateTime<chrono::Utc>,
}

pub(super) async fn report_empty(
    State(state): State<StateData>, headers: HeaderMap, Json(window): Json<EmptyWindow>,
) -> Result<Json<Value>,(StatusCode,String)> {
    let hash = super::source_token_hash(&headers)?;
    ensure_identifier(&window.kind,"kind")?;
    let now = chrono::Utc::now();
    if window.start>=window.end || window.end>now || window.start<now-chrono::Duration::days(8)
        || window.end-window.start>chrono::Duration::days(7) {
        return Err((StatusCode::BAD_REQUEST,"invalid series window".into()));
    }
    let mut client = state.pool.get().await.map_err(internal)?;
    let tx = client.transaction().await.map_err(internal)?;
    let source = tx.query_opt(
        "SELECT s.subject_id,s.domain_id,s.source_id FROM watch_tower.lock_ingest_source($1) s
         JOIN watch_tower.series_profile p ON (p.domain_id,p.kind)=(s.domain_id,$2)
         WHERE $2=ANY(s.allowed_series_kinds) AND $3>=watch_tower.retention_cutoff(p.retention)",
        &[&hash,&window.kind,&window.start],
    ).await.map_err(internal)?.ok_or((StatusCode::FORBIDDEN,"series source is unavailable".into()))?;
    let subject: &str = source.get(0);
    let domain: &str = source.get(1);
    let source: &str = source.get(2);
    // Samples written by either route always take precedence over this declaration during reading.
    let has_samples: bool = tx.query_one("SELECT EXISTS(SELECT FROM watch_tower.series_read
        WHERE (subject_id,domain_id,kind,source_id)=($1,$2,$3,$4) AND occurred_at >= $5 AND occurred_at < $6)",
        &[&subject,&domain,&window.kind,&source,&window.start,&window.end],
    ).await.map_err(internal)?.get(0);
    if has_samples {
        return Err((StatusCode::CONFLICT,"window contains samples".into()));
    }
    tx.execute("INSERT INTO watch_tower.series_empty_window(subject_id,domain_id,kind,source_id,window_start,window_end)
        VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
        &[&subject,&domain,&window.kind,&source,&window.start,&window.end],
    ).await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(Json(json!({"status":"complete_empty","start":window.start,"end":window.end})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{Context, Result};

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn source_series_uses_registered_scope_and_shared_sample_store() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let subject = "collector-subject";
        let domain = "collector-domain";
        let source = "collector";
        let kind = "sample.count";
        let db = pool.get().await?;
        db.execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
            &[&subject],
        )
        .await?;
        drop(db);
        for kind in [kind, "sample.other", "sample.attached"] {
            crate::series::register(
                &pool,
                &json!({
                    "domain_id":domain, "kind":kind, "unit":"count",
                    "retention_seconds":86400, "schema":{"type":"integer"},
                    "requires_record":kind=="sample.attached"
                }),
            )
            .await?;
        }
        let admin = "fixture-control-bearer-for-series-http";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let root = format!("http://{}/ingest/v1", listener.local_addr()?);
        let app = crate::ingest::router(pool.clone(), admin.into(), false);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let http = reqwest::Client::new();
        let invalid = http.post(format!("{root}/sources")).bearer_auth(admin).json(&json!({
            "subject_id":subject,"domain_id":domain,"source_id":source,"allowed_series_kinds":["unknown"]
        })).send().await?;
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        let grant: Value = http.post(format!("{root}/sources")).bearer_auth(admin).json(&json!({
            "subject_id":subject,"domain_id":domain,"source_id":source,"allowed_series_kinds":[kind,"sample.attached"]
        })).send().await?.error_for_status()?.json().await?;
        let token = grant["token"]
            .as_str()
            .context("missing series source token")?;
        let scope: Value = http
            .get(format!("{root}/source"))
            .bearer_auth(token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(
            scope,
            json!({"subject_id":subject,"domain_id":domain,"source_id":source})
        );
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
        let batch = json!({
            "kind":kind,"request_key":"fixture-retry",
            "samples":[{"occurred_at":now,"sample_key":"sample-1","value":4}]
        });
        let post = |token: &str, batch: &Value| {
            http.post(format!("{root}/series"))
                .bearer_auth(token)
                .json(batch)
                .send()
        };
        assert_eq!(
            post(admin, &batch).await?.status(),
            StatusCode::UNAUTHORIZED
        );
        let mut other = batch.clone();
        other["kind"] = json!("sample.other");
        assert_eq!(post(token, &other).await?.status(), StatusCode::FORBIDDEN);
        let mut invalid_sample = batch.clone();
        invalid_sample["samples"][0]["value"] = json!("not-an-integer");
        assert_eq!(post(token,&invalid_sample).await?.status(),StatusCode::UNPROCESSABLE_ENTITY);
        assert!(pool.get().await?.query_one(
            "SELECT reason_code='series_sample_invalid' AND impact='direct'
             FROM watch_tower.ingest_source_failure WHERE (subject_id,domain_id,source_id,storage,type_id)=($1,$2,$3,'series',$4)",
            &[&subject,&domain,&source,&kind],
        ).await?.get::<_,bool>(0));
        crate::ingest::register_record_type(
            &pool,
            &json!({
                "domain_id":domain,"kind":"capture","unit":"entry","retention_seconds":86400,
                "schema":{"type":"object"}
            }),
        )
        .await?;
        for remote in [source, "other-collector"] {
            crate::ingest::write_record(
                &pool,
                subject,
                "fixture",
                &json!({
                    "domain_id":domain,"record_type":"capture","operation":"create_record",
                    "request_key":format!("capture-{remote}"),"occurred_at":now,"payload":{},
                    "source_identity":{"source_id":remote,"source_record_id":remote}
                }),
            )
            .await?;
        }
        let mut attached = batch.clone();
        attached["kind"] = json!("sample.attached");
        attached["parent_source_record_id"] = json!("other-collector");
        assert_eq!(
            post(token, &attached).await?.status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        attached["parent_source_record_id"] = json!(source);
        let linked: Value = post(token, &attached)
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(linked["status"], "accepted");
        let mut forged = batch.clone();
        forged["subject_id"] = json!("another-subject");
        assert_eq!(
            post(token, &forged).await?.status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        let accepted: Value = post(token, &batch)
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(accepted["status"], "accepted");
        let replay: Value = post(token, &batch)
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(replay["status"], "replayed");
        let mut conflicting = batch.clone();
        conflicting["samples"][0]["value"] = json!(5);
        assert_eq!(
            post(token, &conflicting).await?.status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        let window = json!({
            "start":(chrono::Utc::now()-chrono::Duration::minutes(1)).to_rfc3339(),
            "end":(chrono::Utc::now()+chrono::Duration::minutes(1)).to_rfc3339()
        });
        let read = || crate::series::query(&pool, subject, domain, kind, &window);
        let visible = read().await?;
        assert_eq!(visible["samples"].as_array().map(Vec::len), Some(1));
        assert_eq!(visible["samples"][0]["source_id"], source);
        assert_eq!(visible["samples"][0]["value"], 4);
        assert_eq!(
            visible["samples"][0]["provenance"],
            json!({"authority":"registered_source"})
        );
        let mut mcp = batch.clone();
        mcp["source_id"] = json!(source);
        mcp["request_key"] = json!("from-mcp");
        let mut db = pool.get().await?;
        let tx = db.transaction().await?;
        assert!(crate::series::ingest(
            &tx,
            subject,
            "mcp-actor",
            domain,
            kind,
            &mcp,
            crate::series::WriteOrigin::Mcp,
        )
        .await
        .is_err());
        tx.rollback().await?;
        mcp["samples"][0]["sample_key"] = json!("manual-sample");
        let tx = db.transaction().await?;
        crate::series::ingest(
            &tx,
            subject,
            "mcp-actor",
            domain,
            kind,
            &mcp,
            crate::series::WriteOrigin::Mcp,
        )
        .await?;
        tx.commit().await?;
        drop(db);
        let mut next = batch.clone();
        next["request_key"] = json!("next-batch");
        next["samples"][0]["sample_key"] = json!("sample-2");
        post(token, &next).await?.error_for_status()?;
        assert_eq!(read().await?["samples"].as_array().map(Vec::len), Some(3));
        http.post(format!("{root}/sources/{source}/revoke"))
            .bearer_auth(admin)
            .json(&json!({
                "subject_id":subject,"domain_id":domain
            }))
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(
            post(token, &batch).await?.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            http.get(format!("{root}/source"))
                .bearer_auth(token)
                .send()
                .await?
                .status(),
            StatusCode::UNAUTHORIZED
        );
        let visible = read().await?;
        assert_eq!(visible["samples"].as_array().map(Vec::len), Some(1));
        assert_eq!(visible["samples"][0]["sample_key"], "manual-sample");
        let grant: Value = http.post(format!("{root}/sources")).bearer_auth(admin).json(&json!({
            "subject_id":subject,"domain_id":domain,"source_id":source,"allowed_series_kinds":["sample.other"]
        })).send().await?.error_for_status()?.json().await?;
        let restricted = grant["token"]
            .as_str()
            .context("missing rotated source token")?;
        assert_eq!(
            post(restricted, &batch).await?.status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(read().await?["samples"].as_array().map(Vec::len), Some(1));
        server.abort();
        Ok(())
    }
}
