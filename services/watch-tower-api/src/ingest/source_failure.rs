use axum::http::StatusCode;
use deadpool_postgres::Pool;

pub(super) async fn record(
    pool: &Pool,
    source_hash: &[u8],
    storage: &str,
    kinds: &[&str],
    status: StatusCode,
) {
    if kinds.is_empty() || matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return;
    }
    let result = async {
        let db = pool.get().await?;
        db.execute(
            "INSERT INTO watch_tower.ingest_source_failure
                (subject_id,domain_id,source_id,storage,type_id,http_status)
             SELECT s.subject_id,s.domain_id,s.source_id,$2,t.kind,$4
             FROM watch_tower.ingest_source s
             CROSS JOIN (SELECT DISTINCT unnest($3::text[]) AS kind) t
             WHERE s.token_hash=$1 AND watch_tower.ingest_source_active(s)
               AND t.kind=ANY(CASE $2 WHEN 'event' THEN s.allowed_kinds
                                      WHEN 'record' THEN s.allowed_record_types
                                      WHEN 'series' THEN s.allowed_series_kinds END)
             ON CONFLICT (subject_id,domain_id,source_id,storage,type_id) DO UPDATE
             SET (failed_at,http_status)=(excluded.failed_at,excluded.http_status)",
            &[&source_hash, &storage, &kinds, &i32::from(status.as_u16())],
        ).await?;
        Ok::<(), anyhow::Error>(())
    }.await;
    if let Err(error) = result {
        eprintln!("could not record an authenticated source failure: {error}");
    }
}
