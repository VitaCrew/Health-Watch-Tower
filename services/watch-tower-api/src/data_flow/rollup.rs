use anyhow::{ensure, Context, Result};
use chrono::{Duration, NaiveDate, Utc};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

pub(super) async fn configure(pool: &Pool, args: &Value) -> Result<Value> {
    let domain = super::field(args, "domain_id")?;
    let kind = super::field(args, "kind")?;
    let enabled = args["enabled"]
        .as_bool()
        .context("enabled must be boolean")?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    tx.query_one("SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array('event-count',$1::text,$2::text)::text,0))",
        &[&domain,&kind]).await?;
    if enabled {
        let rows=tx.execute("INSERT INTO watch_tower.event_count_profile(domain_id,kind)
            SELECT $1,$2 WHERE EXISTS(SELECT FROM watch_tower.ingest_type WHERE (domain_id,kind)=($1,$2) AND enabled)
            ON CONFLICT(domain_id,kind) DO UPDATE SET kind=excluded.kind",&[&domain,&kind]).await?;
        ensure!(rows == 1, "unknown event kind");
    } else {
        tx.execute(
            "DELETE FROM watch_tower.event_count_profile WHERE (domain_id,kind)=($1,$2)",
            &[&domain, &kind],
        )
        .await?;
        tx.execute(
            "DELETE FROM watch_tower.event_count_bucket WHERE (domain_id,kind)=($1,$2)",
            &[&domain, &kind],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(json!({"status":if enabled {"enabled"}else{"disabled"}}))
}

pub(super) async fn read(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    let domain = super::field(args, "domain_id")?;
    let kind = super::field(args, "kind")?;
    let start: NaiveDate = super::field(args, "start")?.parse()?;
    let end: NaiveDate = super::field(args, "end")?.parse()?;
    ensure!(
        start < end && end - start <= Duration::days(31) && end <= Utc::now().date_naive(),
        "select up to 31 closed UTC days"
    );
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    ensure!(
        crate::store::lock_active_subject(&*tx, subject).await?,
        "subject unavailable"
    );
    tx.query_one("SELECT pg_advisory_xact_lock_shared(hashtextextended(jsonb_build_array('event-count',$1::text,$2::text)::text,0))",
        &[&domain,&kind]).await?;
    let profile = tx
        .query_opt(
            "SELECT (SELECT max(watch_tower.retention_cutoff(retention))
          FROM watch_tower.ingest_type t WHERE (t.domain_id,t.kind)=($1,$2))
       FROM watch_tower.event_count_profile WHERE (domain_id,kind)=($1,$2)",
            &[&domain, &kind],
        )
        .await?
        .context("daily event counts are disabled for this kind")?;
    let cutoff: Option<chrono::DateTime<Utc>> = profile.get(0);
    let mut items = Vec::new();
    for day in start.iter_days().take_while(|day| *day < end) {
        let from = day.and_hms_opt(0, 0, 0).context("invalid day")?.and_utc();
        let to = from + Duration::days(1);
        if cutoff.is_some_and(|time| from < time) {
            let count: i64 = count(&tx, subject, domain, kind, from, to).await?;
            items.push(
                json!({"day":day,"count":count,"materialized":false,"retention_boundary":true}),
            );
            continue;
        }
        tx.execute(
            "INSERT INTO watch_tower.event_count_bucket(subject_id,domain_id,kind,day)
            VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
            &[&subject, &domain, &kind, &day],
        )
        .await?;
        let row = tx
            .query_one(
                "SELECT dirty,count FROM watch_tower.event_count_bucket
            WHERE (subject_id,domain_id,kind,day)=($1,$2,$3,$4) FOR UPDATE",
                &[&subject, &domain, &kind, &day],
            )
            .await?;
        let stored: Option<i64> = row.get(1);
        let dirty: bool = row.get(0);
        let cached = stored.filter(|_| !dirty);
        let value = if let Some(value) = cached {
            value
        } else {
            let fresh = count(&tx, subject, domain, kind, from, to).await?;
            tx.execute(
                "UPDATE watch_tower.event_count_bucket SET dirty=false,count=$5
               WHERE (subject_id,domain_id,kind,day)=($1,$2,$3,$4)",
                &[&subject, &domain, &kind, &day, &fresh],
            )
            .await?;
            fresh
        };
        items.push(json!({"day":day,"count":value,"materialized":true,"reused":cached.is_some()}));
    }
    tx.commit().await?;
    Ok(json!({"domain_id":domain,"kind":kind,"timezone":"UTC","days":items}))
}

async fn count(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    kind: &str,
    from: chrono::DateTime<Utc>,
    to: chrono::DateTime<Utc>,
) -> Result<i64> {
    Ok(tx
        .query_one(
            "SELECT count(*) FROM watch_tower.retained_ingest_event
        WHERE (subject_id,domain_id,kind)=($1,$2,$3) AND occurred_at>=$4 AND occurred_at<$5",
            &[&subject, &domain, &kind, &from, &to],
        )
        .await?
        .get(0))
}
