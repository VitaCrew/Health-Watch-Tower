//! Dedicated high-volume wearable samples, bounded detail reads, retention,
//! aggregate rebuilds, and idempotent HSM projection delivery.
use anyhow::{ensure, Result};
use chrono::{DateTime, Duration, Utc};
use deadpool_postgres::Pool;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeriesQuery {
    pub kind: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub provider: Option<String>,
    pub source: Option<String>,
    pub source_id: Option<String>,
    #[serde(default)]
    pub details: bool,
    #[serde(default)]
    pub offset: i64,
    pub limit: Option<i64>,
}

pub async fn query(pool: &Pool, subject: &str, request: SeriesQuery) -> Result<Value> {
    ensure!(
        matches!(request.kind.as_str(), "heart_rate" | "hrv" | "gps")
            && request.start < request.end
            && request.end - request.start <= Duration::days(7)
            && (0..=100_000).contains(&request.offset)
            && request.limit.unwrap_or(200).clamp(1, 1000) <= 1000
            && [&request.provider, &request.source, &request.source_id]
                .into_iter()
                .flatten()
                .all(|value| !value.trim().is_empty() && value.len() <= 256),
        "invalid wearable series query"
    );
    let limit = request.limit.unwrap_or(200).clamp(1, 1000);
    let db = pool.get().await?;
    if !request.details {
        let rows = db.query(
            "SELECT series_kind,provider,source,source_id,bucket_start,bucket_seconds,sample_count,
                    min_value::text,max_value::text,average_value::text,distance_m,first_sample_at,last_sample_at,revision
             FROM avatar_hsm.wearable_series_summary
             WHERE subject_id=$1 AND series_kind=$2 AND bucket_start < $4 AND bucket_start + make_interval(secs=>bucket_seconds) > $3
               AND bucket_start >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind=$2)
               AND ($5::text IS NULL OR provider=$5) AND ($6::text IS NULL OR source=$6)
               AND ($7::text IS NULL OR source_id=$7)
               AND EXISTS(SELECT 1 FROM avatar_hsm.device_connection c
                    LEFT JOIN avatar_hsm.wearable_oauth_connection o USING(subject_id,provider)
                    WHERE c.subject_id=wearable_series_summary.subject_id
                      AND c.provider=wearable_series_summary.provider AND c.state='synced'
                      AND (($2='heart_rate' AND 'heart_rate'=ANY(c.grants))
                        OR ($2='hrv' AND ('heart_rate'=ANY(c.grants) OR 'metric'=ANY(c.grants)
                            OR (c.provider='garmin' AND coalesce((o.garmin_permissions & 1)<>0,false))))
                        OR ($2='gps' AND 'workout'=ANY(c.grants)
                            AND (c.provider<>'google_health' OR coalesce(o.google_location_granted,false))))
             ORDER BY bucket_start,provider,source,source_id LIMIT $8 OFFSET $9",
            &[&subject,&request.kind,&request.start,&request.end,&request.provider,&request.source,&request.source_id,&limit,&request.offset],
        ).await?;
        let records: Vec<Value> = rows.iter().map(|row| json!({
            "kind":row.get::<_,String>(0),"provider":row.get::<_,String>(1),"source":row.get::<_,String>(2),
            "source_id":row.get::<_,String>(3),"bucket_start":row.get::<_,DateTime<Utc>>(4),
            "bucket_seconds":row.get::<_,i32>(5),"sample_count":row.get::<_,i32>(6),
            "min":row.get::<_,Option<String>>(7),
            "max":row.get::<_,Option<String>>(8),
            "average":row.get::<_,Option<String>>(9),
            "distance_m":row.get::<_,Option<f64>>(10),"first_sample_at":row.get::<_,Option<DateTime<Utc>>>(11),
            "last_sample_at":row.get::<_,Option<DateTime<Utc>>>(12),"revision":row.get::<_,i64>(13)
        })).collect();
        let next_offset = (records.len() as i64 == limit).then_some(request.offset + limit);
        return Ok(
            json!({"kind":request.kind,"start":request.start,"end":request.end,"details":false,
            "records":records,"offset":request.offset,"truncated":next_offset.is_some(),"next_offset":next_offset}),
        );
    }
    ensure!(
        request.provider.is_some() && request.source.is_some() && request.source_id.is_some(),
        "sample detail reads require provider, source, and source_id"
    );
    let can_read: bool = db
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM avatar_hsm.device_connection c
              LEFT JOIN avatar_hsm.wearable_oauth_connection o USING(subject_id,provider)
              WHERE c.subject_id=$1 AND c.provider=$2 AND c.state='synced'
                AND (($3='heart_rate' AND 'heart_rate'=ANY(c.grants))
                  OR ($3='hrv' AND ('heart_rate'=ANY(c.grants) OR 'metric'=ANY(c.grants)
                      OR (c.provider='garmin' AND coalesce((o.garmin_permissions & 1)<>0,false))))
                  OR ($3='gps' AND 'workout'=ANY(c.grants)
                      AND (c.provider<>'google_health' OR coalesce(o.google_location_granted,false))))",
            &[&subject, &request.provider, &request.kind],
        )
        .await?
        .get(0);
    ensure!(can_read, "wearable-series permission is not active");
    let (sql, columns) = match request.kind.as_str() {
        "heart_rate" => ("SELECT sampled_at,bpm::text AS value,NULL::double precision AS latitude,NULL::double precision AS longitude FROM avatar_hsm.heart_rate_sample WHERE subject_id=$1 AND provider=$2 AND source=$3 AND source_id=$4 AND sampled_at >= $5 AND sampled_at < $6 AND sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='heart_rate') ORDER BY sampled_at,sample_key LIMIT $7 OFFSET $8", "heart_rate"),
        "hrv" => ("SELECT sampled_at,value_ms::text AS value,NULL::double precision AS latitude,NULL::double precision AS longitude FROM avatar_hsm.hrv_sample WHERE subject_id=$1 AND provider=$2 AND source=$3 AND source_id=$4 AND sampled_at >= $5 AND sampled_at < $6 AND sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='hrv') ORDER BY sampled_at,sample_key LIMIT $7 OFFSET $8", "hrv"),
        "gps" => ("SELECT sampled_at,NULL::text AS value,latitude,longitude FROM avatar_hsm.gps_point WHERE subject_id=$1 AND provider=$2 AND source=$3 AND source_id=$4 AND sampled_at >= $5 AND sampled_at < $6 AND sampled_at >= now()-(SELECT retention FROM avatar_hsm.wearable_series_retention WHERE series_kind='gps') ORDER BY point_index LIMIT $7 OFFSET $8", "gps"),
        _ => unreachable!(),
    };
    let rows = db
        .query(
            sql,
            &[
                &subject,
                &request.provider,
                &request.source,
                &request.source_id,
                &request.start,
                &request.end,
                &limit,
                &request.offset,
            ],
        )
        .await?;
    let records: Vec<Value> = rows.iter().map(|row| if columns=="gps" {
        json!({"sampled_at":row.get::<_,DateTime<Utc>>(0),"latitude":row.get::<_,Option<f64>>(2),"longitude":row.get::<_,Option<f64>>(3)})
    } else {json!({"sampled_at":row.get::<_,DateTime<Utc>>(0),"value":row.get::<_,Option<String>>(1)})}).collect();
    Ok(
        json!({"kind":request.kind,"provider":request.provider,"source":request.source,"source_id":request.source_id,
        "start":request.start,"end":request.end,"details":true,"records":records,"offset":request.offset,
        "next_offset":(records.len() as i64==limit).then_some(request.offset+limit)}),
    )
}

/// Replace one normalized source document in the same transaction as its
/// aggregate updates. Replaying identical sample keys is safe.
pub async fn replace_source(
    pool: &Pool,
    subject: &str,
    kind: &str,
    provider: &str,
    source: &str,
    source_id: &str,
    samples: &[Value],
) -> Result<usize> {
    ensure!(
        matches!(kind, "heart_rate" | "hrv" | "gps")
            && [provider, source, source_id]
                .iter()
                .all(|v| !v.trim().is_empty() && v.len() <= 256)
            && samples.len() <= 100_000,
        "invalid wearable series batch"
    );
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let authorized: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM avatar_hsm.device_connection c
          LEFT JOIN avatar_hsm.wearable_oauth_connection o USING(subject_id,provider)
          WHERE c.subject_id=$1 AND c.provider=$2 AND c.state='synced'
            AND (($3='heart_rate' AND 'heart_rate'=ANY(c.grants))
              OR ($3='hrv' AND ('heart_rate'=ANY(c.grants) OR 'metric'=ANY(c.grants)
                  OR (c.provider='garmin' AND coalesce((o.garmin_permissions & 1)<>0,false))))
              OR ($3='gps' AND 'workout'=ANY(c.grants)
                  AND (c.provider<>'google_health' OR coalesce(o.google_location_granted,false))))",
            &[&subject, &provider, &kind],
        )
        .await?
        .get(0);
    ensure!(authorized, "series write requires an active provider grant");
    let count = samples.len();
    match kind {
        "heart_rate" => {
            let normalized: Vec<Value>=samples.iter().enumerate().filter_map(|(i,s)| {
                let at=s.get("sampled_at").or_else(||s.get("timestamp"))?.as_str()?;
                let value=s.get("bpm").or_else(||s.get("heart_rate_bpm"))?.as_i64()?;
                ((1..=350).contains(&value)).then(||json!({"sample_key":s.get("sample_key").and_then(Value::as_str).map(str::to_owned).unwrap_or_else(||i.to_string()),"sampled_at":at,"bpm":value}))
            }).collect();
            ensure!(
                normalized.len() == count,
                "heart-rate samples require ISO sampled_at and bpm in 1..=350"
            );
            upsert_points(
                &tx,
                "heart_rate",
                subject,
                provider,
                source,
                source_id,
                &normalized,
            )
            .await?;
        }
        "hrv" => {
            let normalized: Vec<Value>=samples.iter().enumerate().filter_map(|(i,s)| {
                let at=s.get("sampled_at").or_else(||s.get("timestamp"))?.as_str()?;
                let value=s.get("value_ms").or_else(||s.get("value"))?.as_f64()?;
                (value>0.0 && value<=10000.0).then(||json!({"sample_key":s.get("sample_key").and_then(Value::as_str).map(str::to_owned).unwrap_or_else(||i.to_string()),"sampled_at":at,"value_ms":value,"metric":s.get("metric").and_then(Value::as_str).unwrap_or("hrv")}))
            }).collect();
            ensure!(
                normalized.len() == count,
                "HRV samples require ISO sampled_at and value_ms in (0,10000]"
            );
            upsert_points(
                &tx,
                "hrv",
                subject,
                provider,
                source,
                source_id,
                &normalized,
            )
            .await?;
        }
        "gps" => {
            let normalized: Vec<Value>=samples.iter().enumerate().filter_map(|(i,s)| {
                let at=s.get("sampled_at").or_else(||s.get("timestamp"))?.as_str()?;
                let lat=s.get("latitude")?.as_f64()?; let lon=s.get("longitude")?.as_f64()?;
                (lat.abs()<=90.0 && lon.abs()<=180.0).then(||json!({"point_index":i,"sampled_at":at,"latitude":lat,"longitude":lon,"altitude_m":s.get("altitude_m").and_then(Value::as_f64),"accuracy_m":s.get("accuracy_m").and_then(Value::as_f64)}))
            }).collect();
            ensure!(
                normalized.len() == count,
                "GPS samples require ISO sampled_at and valid latitude/longitude"
            );
            tx.execute("DELETE FROM avatar_hsm.gps_point WHERE subject_id=$1 AND provider=$2 AND source=$3 AND source_id=$4",&[&subject,&provider,&source,&source_id]).await?;
            tx.execute("INSERT INTO avatar_hsm.gps_point(subject_id,provider,source,source_id,point_index,sampled_at,latitude,longitude,altitude_m,accuracy_m) SELECT $1,$2,$3,$4,p.point_index,p.sampled_at,p.latitude,p.longitude,p.altitude_m,p.accuracy_m FROM jsonb_to_recordset($5) AS p(point_index integer,sampled_at timestamptz,latitude double precision,longitude double precision,altitude_m double precision,accuracy_m double precision)",&[&subject,&provider,&source,&source_id,&normalized]).await?;
        }
        _ => unreachable!(),
    }
    tx.commit().await?;
    Ok(count)
}

async fn upsert_points(
    tx: &tokio_postgres::Transaction<'_>,
    kind: &str,
    subject: &str,
    provider: &str,
    source: &str,
    source_id: &str,
    points: &[Value],
) -> Result<()> {
    // Table names are selected only from the fixed kind mapping above.
    let normalized = serde_json::to_value(points)?;
    let stale_sql=match kind {
        "heart_rate"=>"DELETE FROM avatar_hsm.heart_rate_sample s USING jsonb_to_recordset($5) p(sample_key text,sampled_at timestamptz) WHERE s.subject_id=$1 AND s.provider=$2 AND s.source=$3 AND s.source_id=$4 AND s.sample_key=p.sample_key AND s.sampled_at IS DISTINCT FROM p.sampled_at",
        "hrv"=>"DELETE FROM avatar_hsm.hrv_sample s USING jsonb_to_recordset($5) p(sample_key text,sampled_at timestamptz) WHERE s.subject_id=$1 AND s.provider=$2 AND s.source=$3 AND s.source_id=$4 AND s.sample_key=p.sample_key AND s.sampled_at IS DISTINCT FROM p.sampled_at",_=>unreachable!()};
    tx.execute(
        stale_sql,
        &[&subject, &provider, &source, &source_id, &normalized],
    )
    .await?;
    let sql=match kind {
        "heart_rate"=>"INSERT INTO avatar_hsm.heart_rate_sample(subject_id,provider,source,source_id,sample_key,sampled_at,bpm) SELECT $1,$2,$3,$4,p.sample_key,p.sampled_at,p.bpm FROM jsonb_to_recordset($5) AS p(sample_key text,sampled_at timestamptz,bpm smallint) ON CONFLICT DO UPDATE SET bpm=excluded.bpm WHERE avatar_hsm.heart_rate_sample.bpm IS DISTINCT FROM excluded.bpm",
        "hrv"=>"INSERT INTO avatar_hsm.hrv_sample(subject_id,provider,source,source_id,sample_key,sampled_at,value_ms,metric) SELECT $1,$2,$3,$4,p.sample_key,p.sampled_at,p.value_ms,p.metric FROM jsonb_to_recordset($5) AS p(sample_key text,sampled_at timestamptz,value_ms numeric,metric text) ON CONFLICT DO UPDATE SET value_ms=excluded.value_ms,metric=excluded.metric WHERE (avatar_hsm.hrv_sample.value_ms,avatar_hsm.hrv_sample.metric) IS DISTINCT FROM (excluded.value_ms,excluded.metric)",_=>unreachable!()};
    tx.execute(
        sql,
        &[&subject, &provider, &source, &source_id, &normalized],
    )
    .await?;
    let keys: Vec<String> = points
        .iter()
        .filter_map(|p| p["sample_key"].as_str().map(str::to_owned))
        .collect();
    let del = if kind == "heart_rate" {
        "DELETE FROM avatar_hsm.heart_rate_sample WHERE subject_id=$1 AND provider=$2 AND source=$3 AND source_id=$4 AND NOT(sample_key=ANY($5))"
    } else {
        "DELETE FROM avatar_hsm.hrv_sample WHERE subject_id=$1 AND provider=$2 AND source=$3 AND source_id=$4 AND NOT(sample_key=ANY($5))"
    };
    tx.execute(del, &[&subject, &provider, &source, &source_id, &keys])
        .await?;
    Ok(())
}

pub async fn purge_expired(pool: &Pool) -> Result<i64> {
    let db = pool.get().await?;
    Ok(db
        .query_one(
            "SELECT avatar_hsm.purge_expired_wearable_series()::bigint",
            &[],
        )
        .await?
        .get(0))
}

/// Apply summary-change events through the deterministic HSM journal. The
/// summary and outbox share the source-write transaction; delivery is replay-safe.
pub fn start_state_worker(pool: Pool) {
    tokio::spawn(async move {
        loop {
            if let Err(error) = advance_partition_migration(&pool).await {
                eprintln!("wearable series partition migration failed: {error:#}");
            }
            if let Err(error) = process_dirty_bucket_batches(&pool).await {
                eprintln!("wearable series aggregation failed: {error:#}");
            }
            if let Err(error) = report_dirty_bucket_backlog(&pool).await {
                eprintln!("wearable series backlog inspection failed: {error:#}");
            }
            if let Err(error) = dispatch_state_events(&pool).await {
                eprintln!("wearable series state delivery failed: {error:#}");
            }
            if let Err(error) = purge_expired(&pool).await {
                eprintln!("wearable series retention failed: {error:#}");
            }
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        }
    });
}

async fn process_dirty_buckets(pool: &Pool) -> Result<i32> {
    let db = pool.get().await?;
    Ok(db
        .query_one(
            "SELECT avatar_hsm.process_dirty_wearable_series(500)::integer",
            &[],
        )
        .await?
        .get(0))
}

async fn advance_partition_migration(pool: &Pool) -> Result<()> {
    let db = pool.get().await?;
    let has_migration_function: bool = db
        .query_one(
            "SELECT to_regprocedure('avatar_hsm.advance_wearable_series_partition_migration(integer)') IS NOT NULL",
            &[],
        )
        .await?
        .get(0);
    if !has_migration_function {
        return Ok(());
    }
    for _ in 0..10 {
        let db = pool.get().await?;
        let outcome: Value = db
            .query_one(
                "SELECT avatar_hsm.advance_wearable_series_partition_migration(1000)",
                &[],
            )
            .await?
            .get(0);
        let status = outcome["status"].as_str().unwrap_or("unknown");
        let copied = outcome["copied"].as_i64().unwrap_or_default();
        if copied > 0 {
            eprintln!("wearable series partition migration: copied_rows={copied} status={status}");
        }
        if outcome["completed_now"].as_bool().unwrap_or(false) {
            eprintln!("wearable series partition migration: cutover completed");
            break;
        }
        if status != "staging" || copied == 0 {
            break;
        }
    }
    Ok(())
}

async fn process_dirty_bucket_batches(pool: &Pool) -> Result<i32> {
    let mut processed_total = 0;
    for _ in 0..10 {
        let processed = process_dirty_buckets(pool).await?;
        processed_total += processed;
        if processed < 500 {
            break;
        }
    }
    Ok(processed_total)
}

async fn report_dirty_bucket_backlog(pool: &Pool) -> Result<()> {
    let db = pool.get().await?;
    let row = db
        .query_one(
            "SELECT (SELECT count(*) FROM (SELECT 1 FROM avatar_hsm.wearable_series_dirty_bucket LIMIT 5001) q),
                    (SELECT queued_at FROM avatar_hsm.wearable_series_dirty_bucket ORDER BY queued_at LIMIT 1)",
            &[],
        )
        .await?;
    let bounded_count: i64 = row.get(0);
    let oldest: Option<DateTime<Utc>> = row.get(1);
    let oldest_age_seconds = oldest.map(|queued_at| (Utc::now() - queued_at).num_seconds().max(0));
    if bounded_count >= 5_000 || oldest_age_seconds.is_some_and(|age| age >= 300) {
        eprintln!(
            "wearable series dirty-bucket backlog: at_least={bounded_count} oldest_age_seconds={}",
            oldest_age_seconds.unwrap_or_default()
        );
    }
    Ok(())
}

async fn dispatch_state_events(pool: &Pool) -> Result<usize> {
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let rows=tx.query("SELECT event_id,subject_id,series_kind,provider,source,source_id,bucket_start,revision FROM avatar_hsm.wearable_series_state_outbox WHERE delivered_at IS NULL ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED",&[]).await?;
    let mut delivered = 0;
    for row in rows {
        let (event_id, subject, kind, provider, source, source_id, bucket, revision): (
            String,
            String,
            String,
            String,
            String,
            String,
            DateTime<Utc>,
            i64,
        ) = (
            row.get(0),
            row.get(1),
            row.get(2),
            row.get(3),
            row.get(4),
            row.get(5),
            row.get(6),
            row.get(7),
        );
        let summary=tx.query_opt("SELECT sample_count,min_value::text,max_value::text,average_value::text,distance_m,first_sample_at,last_sample_at FROM avatar_hsm.wearable_series_summary WHERE subject_id=$1 AND series_kind=$2 AND provider=$3 AND source=$4 AND source_id=$5 AND bucket_start=$6",&[&subject,&kind,&provider,&source,&source_id,&bucket]).await?;
        let fact=summary.map(|r|json!({"record_type":"wearable_series_summary","kind":kind,"revision":revision,"deleted":false,"fact":{"series_kind":kind,"provider":provider,"source":source,"source_id":source_id,"bucket_start":bucket,"sample_count":r.get::<_,i32>(0),"min":r.get::<_,Option<String>>(1),"max":r.get::<_,Option<String>>(2),"average":r.get::<_,Option<String>>(3),"distance_m":r.get::<_,Option<f64>>(4),"first_sample_at":r.get::<_,Option<DateTime<Utc>>>(5),"last_sample_at":r.get::<_,Option<DateTime<Utc>>>(6)}})).unwrap_or_else(||json!({"record_type":"wearable_series_summary","kind":kind,"revision":revision,"deleted":true,"fact":{"series_kind":kind,"provider":provider,"source":source,"source_id":source_id,"bucket_start":bucket}}));
        let source_ref = format!(
            "series:{kind}:{}:{provider}:{}:{source}:{}:{source_id}:{}",
            provider.len(),
            source.len(),
            source_id.len(),
            bucket.timestamp()
        );
        crate::state_machine::append(
            &tx,
            &subject,
            &crate::state_machine::StateEvent {
                event_id: event_id.clone(),
                event_type: "wearable_series_summary_changed".into(),
                event_version: 1,
                actor_id: "service:wearable-series".into(),
                occurred_at: bucket,
                source_ref: Some(source_ref),
                correlation_id: Some(format!("{kind}:{provider}:{source}:{source_id}")),
                causation_id: None,
                consent_version: None,
                rule_version: None,
                payload: fact,
            },
            None,
        )
        .await?;
        tx.execute("UPDATE avatar_hsm.wearable_series_state_outbox SET delivered_at=now() WHERE event_id=$1",&[&event_id]).await?;
        delivered += 1;
    }
    tx.commit().await?;
    Ok(delivered)
}
