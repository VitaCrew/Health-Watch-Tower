use axum::http::StatusCode;
use deadpool_postgres::Pool;

pub(super) type HttpError = (StatusCode, String);

pub(super) struct RequestFailure {
    pub(super) response: HttpError,
    pub(super) reason: &'static str,
    pub(super) rejected_kind: Option<String>,
}

impl From<HttpError> for RequestFailure {
    fn from(response: HttpError) -> Self {
        let reason = if response.0.is_server_error() { "source_request_unavailable" } else { "source_request_invalid" };
        Self { response, reason, rejected_kind: None }
    }
}

pub(super) async fn record(
    pool: &Pool,
    source_hash: &[u8],
    storage: &str,
    kinds: &[&str],
    status: StatusCode,
    reason: &str,
    rejected_kind: Option<&str>,
) {
    if kinds.is_empty() || matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return;
    }
    let result = async {
        let db = pool.get().await?;
        db.execute(
            "INSERT INTO watch_tower.ingest_source_failure
                (subject_id,domain_id,source_id,storage,type_id,http_status,reason_code,impact)
             SELECT s.subject_id,s.domain_id,s.source_id,$2,t.kind,$4,
                 CASE WHEN $6::text IS NULL OR t.kind=$6 THEN $5 ELSE 'batch_aborted' END,
                 CASE WHEN $6 IS NULL THEN 'request' WHEN t.kind=$6 THEN 'direct' ELSE 'batch_aborted' END
             FROM watch_tower.ingest_source s
             CROSS JOIN (SELECT DISTINCT unnest($3::text[]) AS kind) t
             WHERE (s.token_hash=$1 OR s.next_token_hash=$1) AND watch_tower.source_token_matches(s,$1) AND watch_tower.ingest_source_active(s)
               AND t.kind=ANY(CASE $2 WHEN 'event' THEN s.allowed_kinds
                                      WHEN 'record' THEN s.allowed_record_types
                                      WHEN 'series' THEN s.allowed_series_kinds END)
             ON CONFLICT (subject_id,domain_id,source_id,storage,type_id) DO UPDATE
             SET (failed_at,http_status,reason_code,impact)=(excluded.failed_at,excluded.http_status,excluded.reason_code,excluded.impact)",
            &[&source_hash, &storage, &kinds, &i32::from(status.as_u16()), &reason, &rejected_kind],
        ).await?;
        Ok::<(), anyhow::Error>(())
    }.await;
    if let Err(error) = result {
        eprintln!("could not record an authenticated source failure: {error}");
    }
}
