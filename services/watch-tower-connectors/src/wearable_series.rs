//! Dedicated high-volume wearable samples, bounded detail reads, retention,
//! aggregate rebuilds, and idempotent connector projection delivery.
use anyhow::{ensure, Context, Result};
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
            && [&request.provider, &request.source, &request.source_id]
                .into_iter()
                .flatten()
                .all(|value| !value.trim().is_empty() && value.len() <= 256),
        "invalid wearable series query"
    );
    let window = watch_tower_core::series::Window::new(
        request.start,
        request.end,
        request.offset,
        request.limit,
        Duration::days(7),
    )
    .context("invalid wearable series query")?;
    let limit = window.limit;
    let db = pool.get().await?;
    if !request.details {
        let rows = db.query(
            "SELECT series_kind,provider,source,source_id,bucket_start,bucket_seconds,sample_count,
                    min_value::text,max_value::text,average_value::text,distance_m,first_sample_at,last_sample_at,revision
             FROM watch_tower_connectors.wearable_series_summary
             WHERE subject_id=$1 AND series_kind=$2 AND bucket_start < $4 AND bucket_start + make_interval(secs=>bucket_seconds) > $3
               AND ($5::text IS NULL OR provider=$5) AND ($6::text IS NULL OR source=$6)
               AND ($7::text IS NULL OR source_id=$7)
               AND watch_tower_connectors.wearable_series_visible(subject_id,series_kind,provider,source,source_id,first_sample_at)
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
    let rows = db.query(
        "SELECT s.occurred_at,CASE $2 WHEN 'heart_rate' THEN s.value::text WHEN 'hrv' THEN s.value->>'value_ms' END,
                CASE WHEN $2='gps' THEN (s.value->>'latitude')::double precision END,
                CASE WHEN $2='gps' THEN (s.value->>'longitude')::double precision END
         FROM watch_tower.series_read s
         WHERE (s.subject_id,s.domain_id,s.kind)=($1,'health','wearable.'||$2)
           AND (s.provenance->>'provider',s.provenance->>'source',s.provenance->>'source_id')=($3,$4,$5)
           AND s.occurred_at >= $6 AND s.occurred_at < $7
         ORDER BY CASE WHEN $2='gps' THEN s.sample_key::integer END,s.occurred_at,s.sample_key LIMIT $8 OFFSET $9",
        &[&subject,&request.kind,&request.provider,&request.source,&request.source_id,&request.start,&request.end,&limit,&request.offset],
    ).await?;
    let records: Vec<Value> = rows.iter().map(|row| if request.kind=="gps" {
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
    if kind == "gps" {
        tx.query_one("SELECT pg_advisory_xact_lock(hashtext($1),hashtext($2))",
            &[&subject,&provider]).await?;
    }
    if kind == "gps" && tx.query_one(
        "SELECT watch_tower_connectors.wearable_session_is_erased($1,$2,'workout',$3,$4)",
        &[&subject,&provider,&source,&source_id],
    ).await?.get::<_,bool>(0) { return Ok(0); }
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
            upsert_points(&tx, kind, subject, provider, source, source_id, &normalized).await?;
        }
        _ => unreachable!(),
    }
    tx.commit().await?;
    Ok(count)
}

pub(crate) async fn upsert_points(
    tx: &tokio_postgres::Transaction<'_>,
    kind: &str,
    subject: &str,
    provider: &str,
    source: &str,
    source_id: &str,
    points: &[Value],
) -> Result<()> {
    if kind == "gps" {
        ensure!(
            points.iter().all(|point| point["accuracy_m"].as_f64().is_none_or(|value| value >= 0.0)),
            "GPS accuracy cannot be negative"
        );
    }
    if kind == "hrv" {
        ensure!(
            points.iter().all(|point| point["value_ms"].as_f64().is_some_and(|value| value >= 0.0005)),
            "HRV precision must leave a positive value"
        );
    }
    let samples: Vec<Value> = points.iter().map(|point| {
        let (key, value) = match kind {
            "heart_rate" => (point["sample_key"].clone(), point["bpm"].clone()),
            "hrv" => (point["sample_key"].clone(), json!({
                "value_ms":point["value_ms"].as_f64().map(|value| (value * 1000.0).round() / 1000.0),
                "metric":point["metric"]
            })),
            "gps" => (json!(point["point_index"].to_string()), json!({
                "latitude":point["latitude"],"longitude":point["longitude"],
                "altitude_m":point["altitude_m"],"accuracy_m":point["accuracy_m"]
            })),
            _ => unreachable!(),
        };
        json!({"occurred_at":point["sampled_at"],"sample_key":key,"value":value})
    }).collect();
    let schema: Value = tx.query_one(
        "SELECT sample_schema FROM watch_tower.series_profile
         WHERE domain_id='health' AND kind='wearable.'||$1::text FOR SHARE",
        &[&kind],
    ).await?.get(0);
    watch_tower_core::series::validate_values(&schema, samples.iter().map(|sample| &sample["value"]))
        .map_err(anyhow::Error::msg)?;
    let samples = Value::Array(samples);
    tx.query_one(
        "SELECT watch_tower.write_series_samples(
            $1,'health','wearable.'||$2::text,watch_tower_connectors.series_source_key($3,$4,$5),$6,
            jsonb_build_object('provider',$3::text,'source',$4::text,'source_id',$5::text,'received_at',now()))",
        &[&subject,&kind,&provider,&source,&source_id,&samples],
    ).await?;
    Ok(())
}

pub async fn purge_expired(pool: &Pool) -> Result<i64> {
    let db = pool.get().await?;
    Ok(db
        .query_one(
            "SELECT watch_tower_connectors.purge_expired_wearable_series()::bigint",
            &[],
        )
        .await?
        .get(0))
}

/// Apply summary-change events through the deterministic connector journal. The
/// summary and outbox share the source-write transaction; delivery is replay-safe.
pub fn start_state_worker(pool: Pool) {
    tokio::spawn(async move {
        loop {
            let retention = async {
                let db = pool.get().await?;
                watch_tower_core::database::purge_expired_series(&**db).await
            };
            if let Err(error) = retention.await {
                eprintln!("sample series retention failed: {error:#}");
            }
            maintain(&pool).await;
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        }
    });
}

pub async fn maintain(pool: &Pool) {
    if let Err(error) = process_dirty_bucket_batches(pool).await {
        eprintln!("wearable series aggregation failed: {error:#}");
    }
    if let Err(error) = report_dirty_bucket_backlog(pool).await {
        eprintln!("wearable series backlog inspection failed: {error:#}");
    }
    if let Err(error) = dispatch_state_events(pool).await {
        eprintln!("wearable series state delivery failed: {error:#}");
    }
    if let Err(error) = purge_expired(pool).await {
        eprintln!("wearable series retention failed: {error:#}");
    }
}

async fn process_dirty_buckets(pool: &Pool) -> Result<i32> {
    let db = pool.get().await?;
    Ok(db
        .query_one(
            "SELECT watch_tower_connectors.process_dirty_wearable_series(500)::integer",
            &[],
        )
        .await?
        .get(0))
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
            "SELECT (SELECT count(*) FROM (SELECT 1 FROM watch_tower_connectors.wearable_series_dirty_bucket LIMIT 5001) q),
                    (SELECT queued_at FROM watch_tower_connectors.wearable_series_dirty_bucket ORDER BY queued_at LIMIT 1)",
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
    let rows=tx.query("SELECT event_id,subject_id,series_kind,provider,source,source_id,bucket_start,revision FROM watch_tower_connectors.wearable_series_state_outbox WHERE delivered_at IS NULL ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED",&[]).await?;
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
        let ready = tx.query_one(
            "SELECT watch_tower_connectors.try_lock_gps_source($1,$2,$3)",
            &[&subject, &kind, &provider],
        ).await?.get::<_, bool>(0);
        if !ready {
            continue;
        }
        if kind == "gps" {
            let erased = tx.query_one(
                "SELECT watch_tower_connectors.wearable_session_is_erased($1,$2,'workout',$3,$4)",
                &[&subject, &provider, &source, &source_id],
            ).await?.get::<_, bool>(0);
            if erased {
                tx.execute("DELETE FROM watch_tower_connectors.wearable_series_state_outbox WHERE event_id=$1", &[&event_id]).await?;
                continue;
            }
        }
        let summary=tx.query_opt("SELECT sample_count,min_value::text,max_value::text,average_value::text,distance_m,first_sample_at,last_sample_at FROM watch_tower_connectors.wearable_series_summary WHERE subject_id=$1 AND series_kind=$2 AND provider=$3 AND source=$4 AND source_id=$5 AND bucket_start=$6",&[&subject,&kind,&provider,&source,&source_id,&bucket]).await?;
        let fact=summary.map(|r|json!({"record_type":"wearable_series_summary","kind":kind,"revision":revision,"deleted":false,"fact":{"series_kind":kind,"provider":provider,"source":source,"source_id":source_id,"bucket_start":bucket,"sample_count":r.get::<_,i32>(0),"min":r.get::<_,Option<String>>(1),"max":r.get::<_,Option<String>>(2),"average":r.get::<_,Option<String>>(3),"distance_m":r.get::<_,Option<f64>>(4),"first_sample_at":r.get::<_,Option<DateTime<Utc>>>(5),"last_sample_at":r.get::<_,Option<DateTime<Utc>>>(6)}})).unwrap_or_else(||json!({"record_type":"wearable_series_summary","kind":kind,"revision":revision,"deleted":true,"fact":{"series_kind":kind,"provider":provider,"source":source,"source_id":source_id,"bucket_start":bucket}}));
        let source_ref = format!(
            "series:{kind}:{}:{provider}:{}:{source}:{}:{source_id}:{}",
            provider.len(),
            source.len(),
            source_id.len(),
            bucket.timestamp()
        );
        crate::observation_journal(&subject).append(
            &tx,
            &crate::source_fact::series(watch_tower_core::state_journal::StateEvent {
                event_id: event_id.clone(),
                event_type: crate::source_fact::EVENT_TYPE.into(),
                event_version: 1,
                actor_id: "service:wearable-series".into(),
                occurred_at: bucket,
                source_ref: Some(source_ref),
                correlation_id: Some(format!("{kind}:{provider}:{source}:{source_id}")),
                causation_id: None,
                consent_version: None,
                rule_version: None,
                payload: fact,
            })?,
            None,
        )
        .await?;
        tx.execute("UPDATE watch_tower_connectors.wearable_series_state_outbox SET delivered_at=now() WHERE event_id=$1",&[&event_id]).await?;
        delivered += 1;
    }
    tx.commit().await?;
    Ok(delivered)
}
