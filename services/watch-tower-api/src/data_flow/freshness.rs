use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

pub(super) async fn configure(pool: &Pool, args: &Value) -> Result<Value> {
    let subject = super::field(args, "subject_id")?;
    let domain = super::field(args, "domain_id")?;
    let source = super::field(args, "source_id")?;
    let storage = super::field(args, "storage")?;
    let kind = super::field(args, "type_id")?;
    ensure!(
        matches!(storage, "event" | "series" | "record"),
        "invalid storage class"
    );
    let age = args
        .get("max_age_seconds")
        .context("max_age_seconds is required")?;
    let db = pool.get().await?;
    if age.is_null() {
        db.execute(
            "DELETE FROM watch_tower.source_freshness_policy
          WHERE (subject_id,domain_id,source_id,storage,type_id)=($1,$2,$3,$4,$5)",
            &[&subject, &domain, &source, &storage, &kind],
        )
        .await?;
        return Ok(json!({"status":"disabled"}));
    }
    let seconds = age
        .as_i64()
        .filter(|age| (60..=2592000).contains(age))
        .context("invalid age")? as i32;
    let rows=db.execute("INSERT INTO watch_tower.source_freshness_policy AS p
         (subject_id,domain_id,source_id,storage,type_id,max_age_seconds)
         SELECT $1,$2,$3,$4,$5,$6 FROM watch_tower.data_source_status s
         WHERE (s.subject_id,s.domain_id,s.source_id)=($1,$2,$3)
           AND $5=ANY(CASE $4 WHEN 'event' THEN s.events WHEN 'series' THEN s.series ELSE s.records END)
         ON CONFLICT(subject_id,domain_id,source_id,storage,type_id) DO UPDATE SET
          max_age_seconds=excluded.max_age_seconds,
          effective_at=CASE WHEN p.max_age_seconds=excluded.max_age_seconds THEN p.effective_at ELSE clock_timestamp() END",
        &[&subject,&domain,&source,&storage,&kind,&seconds]).await?;
    ensure!(rows == 1, "source type unavailable");
    Ok(json!({"status":"configured","max_age_seconds":seconds}))
}

pub(crate) async fn enrich(
    db: &tokio_postgres::Client,
    subject: &str,
    domain: &str,
    items: &mut [Value],
) -> Result<()> {
    let sources = items
        .iter()
        .filter_map(|item| item["source_id"].as_str())
        .collect::<Vec<_>>();
    let rows=db.query("SELECT p.source_id,p.storage,p.type_id, p.max_age_seconds, p.effective_at, now(),
      CASE p.storage
       WHEN 'event' THEN (SELECT max(e.occurred_at) FROM watch_tower.retained_ingest_event e
         WHERE (e.subject_id,e.domain_id,e.source_id,e.kind)=(p.subject_id,p.domain_id,p.source_id,p.type_id))
       WHEN 'series' THEN (SELECT max(s.occurred_at) FROM watch_tower.series_read s
         WHERE (s.subject_id,s.domain_id,s.source_id,s.kind)=(p.subject_id,p.domain_id,p.source_id,p.type_id))
       ELSE (SELECT max(r.occurred_at) FROM watch_tower.record_source_erasure_identity i
          JOIN watch_tower.retained_record r ON (r.subject_id,r.domain_id,r.id)=(i.subject_id,i.domain_id,i.record_id)
          WHERE (i.subject_id,i.domain_id,i.registered_source_id,r.record_type)=(p.subject_id,p.domain_id,p.source_id,p.type_id)
             AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL) END AS observed,
      CASE p.storage
       WHEN 'event' THEN (SELECT max(w.window_end) FROM watch_tower.source_sync_window w
         WHERE (w.subject_id,w.domain_id,w.source_id,w.kind)=(p.subject_id,p.domain_id,p.source_id,p.type_id))
       WHEN 'series' THEN (SELECT max(w.window_end) FROM watch_tower.series_empty_window w
         WHERE (w.subject_id,w.domain_id,w.source_id,w.kind)=(p.subject_id,p.domain_id,p.source_id,p.type_id)) END AS coverage,
      p.storage='event' AND EXISTS(SELECT FROM watch_tower.ingest_event_key k
        WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=(p.subject_id,p.domain_id,p.source_id,p.type_id)
          AND NOT k.persisted AND k.queued_at IS NOT NULL AND k.storage_failed_at IS NULL
          AND k.occurred_at>=now()-make_interval(secs=>p.max_age_seconds)
          AND NOT EXISTS(SELECT FROM watch_tower.event_quality_decision q
              WHERE (q.subject_id,q.domain_id,q.kind,q.source_id,q.event_key)=(k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key)
                 AND q.state IN ('held','rejected')))
      FROM watch_tower.source_freshness_policy p
      WHERE (p.subject_id,p.domain_id)=($1,$2) AND p.source_id=ANY($3::text[])",
      &[&subject,&domain,&sources]).await?;
    for row in rows {
        use chrono::{DateTime, Utc};
        let source: &str = row.get(0);
        let storage: &str = row.get(1);
        let kind: &str = row.get(2);
        let Some(item) = items.iter_mut().find(|item| item["source_id"] == source) else {
            continue;
        };
        let active = item["status"] == "active";
        let Some(ty) = item["types"].as_array_mut().and_then(|types| {
            types
                .iter_mut()
                .find(|ty| ty["storage"] == storage && ty["type_id"] == kind)
        }) else {
            continue;
        };
        let seconds: i32 = row.get(3);
        let start: DateTime<Utc> = row.get(4);
        let now: DateTime<Utc> = row.get(5);
        let observed: Option<DateTime<Utc>> = row.get(6);
        let coverage: Option<DateTime<Utc>> = row.get(7);
        let pending: bool = row.get(8);
        let cutoff = now - chrono::Duration::seconds(seconds.into());
        let status = if !active {
            "inactive"
        } else if observed.is_some_and(|t| t >= cutoff) {
            "current"
        } else if coverage.is_some_and(|t| t >= cutoff) {
            "covered_without_recent_observation"
        } else if pending {
            "awaiting_storage"
        } else if start >= cutoff {
            "warming_up"
        } else {
            "source_delayed"
        };
        ty["freshness"] = json!({"status":status,"max_age_seconds":seconds,
            "last_observed_at":observed,"last_covered_at":coverage});
    }
    Ok(())
}
