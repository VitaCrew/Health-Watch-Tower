use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Duration, Utc};
use deadpool_postgres::Pool;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::Transaction;
use watch_tower_core::series::Window;

#[cfg(test)]
mod shared_storage_tests;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    occurred_at: DateTime<Utc>,
    sample_key: String,
    value: Value,
}

#[derive(Debug)]
pub(crate) struct InvalidSampleValue(String);

impl std::fmt::Display for InvalidSampleValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for InvalidSampleValue {}

pub async fn register(pool: &Pool, args: &Value) -> Result<Value> {
    let domain = identifier(args, "domain_id")?;
    let kind = identifier(args, "kind")?;
    let unit = identifier(args, "unit")?;
    let retention = args["retention_seconds"]
        .as_i64()
        .filter(|value| (1..=31_536_000_000).contains(value))
        .context("retention_seconds is out of range")?;
    let schema = args.get("schema").context("missing sample JSON Schema")?;
    ensure!(
        schema.is_object() && !crate::ingest::contains_ref(schema),
        "sample JSON Schema must be a self-contained object without $ref"
    );
    jsonschema::validator_for(schema).context("invalid sample JSON Schema")?;
    let requires_record = args.get("requires_record").map(|value| {
        value.as_bool().context("requires_record must be a boolean")
    }).transpose()?.unwrap_or(false);
    let saved = pool.get().await?.query_opt(
        "INSERT INTO watch_tower.series_profile AS existing (domain_id,kind,unit,retention,sample_schema,requires_record)
         VALUES ($1,$2,$3,$4::bigint*interval '1 second',$5,$6)
         ON CONFLICT (domain_id,kind) DO UPDATE SET kind=excluded.kind
         WHERE (existing.unit,existing.retention,existing.sample_schema,existing.requires_record)
            = (excluded.unit,excluded.retention,excluded.sample_schema,excluded.requires_record)
         RETURNING contract_version",
        &[&domain,&kind,&unit,&retention,schema,&requires_record],
    ).await?;
    let version: i64 = saved.context("use checked activation or register a new kind to change a series profile")?.get(0);
    Ok(json!({"domain_id":domain,"kind":kind,"unit":unit,"retention_seconds":retention,
        "requires_record":requires_record,"contract_version":version}))
}

pub enum WriteOrigin {
    Mcp,
    RegisteredSource,
}

async fn parent_record(
    tx: &Transaction<'_>, subject: &str, domain: &str, args: &Value,
) -> Result<Option<(String, i64)>> {
    let id = args.get("parent_record_id").map(|_| identifier(args,"parent_record_id")).transpose()?;
    let lineage = args.get("parent_source_identity")
        .map(crate::timetable::domain_records::source_lineage).transpose()?;
    if id.is_none() && lineage.is_none() {
        return Ok(None);
    }
    ensure!(id.is_none() || lineage.is_none(), "supply one parent record reference");
    let row = tx.query_opt(
        "SELECT p.id,p.revision FROM watch_tower.lock_retained_series_parent(
            $1,$2,coalesce($3::text,(SELECT i.record_id FROM watch_tower.record_source_bindings i
                WHERE (i.subject_id,i.domain_id)=($1,$2) AND i.client_submitted
                  AND i.identity_hash=watch_tower.record_source_scope_hash($1,$2,$4)))) p",
        &[&subject,&domain,&id,&lineage],
    ).await?.context("parent record is unavailable")?;
    Ok(Some((row.get(0), row.get(1))))
}

pub async fn ingest(
    tx: &Transaction<'_>,
    subject: &str,
    actor: &str,
    domain: &str,
    kind: &str,
    args: &Value,
    origin: WriteOrigin,
) -> Result<Value> {
    ensure!(
        crate::store::lock_active_subject(tx, subject).await?,
        "subject is unavailable"
    );
    let source = identifier(args, "source_id")?;
    let request = identifier(args, "request_key")?;
    let snapshot_revision = args.get("snapshot_revision").map(|value| {
        value.as_i64().filter(|value| *value > 0).context("snapshot_revision must be positive")
    }).transpose()?;
    let entries = args["samples"]
        .as_array()
        .context("samples must be an array")?;
    if snapshot_revision.is_some() {
        ensure!(entries.len() <= 10_000, "send up to 10000 samples in a snapshot");
    } else {
        ensure!((1..=1000).contains(&entries.len()), "send 1 to 1000 samples");
    }
    let mut samples: Vec<Sample> = serde_json::from_value(args["samples"].clone())?;
    for sample in &samples {
        ensure!(
            valid_identifier(&sample.sample_key)
                && sample.occurred_at.timestamp_subsec_nanos() % 1000 == 0,
            "invalid sample key or timestamp precision"
        );
    }
    samples.sort_unstable_by(|a, b| {
        (a.occurred_at, &a.sample_key).cmp(&(b.occurred_at, &b.sample_key))
    });
    ensure!(
        samples
            .windows(2)
            .all(|pair| (pair[0].occurred_at, &pair[0].sample_key)
                != (pair[1].occurred_at, &pair[1].sample_key)),
        "duplicate sample key and timestamp in batch"
    );
    let count = i32::try_from(samples.len())?;
    let body = Value::Array(samples.iter().map(|sample| json!({
        "occurred_at":sample.occurred_at, "sample_key":sample.sample_key, "value":sample.value
    })).collect());
    let provenance = match origin {
        WriteOrigin::Mcp => None,
        WriteOrigin::RegisteredSource => Some(json!({"authority":"registered_source"})),
    };
    // A concurrent erasure must either wait for this batch or make it fail.
    let parent_record = parent_record(tx,subject,domain,args).await?;
    let parent = parent_record.as_ref().map(|(id, _)| id.as_str());
    if let Some(revision) = snapshot_revision {
        ensure!(parent_record.as_ref().is_some_and(|(_, current)| *current == revision),
            "snapshot_revision must match the active parent record revision");
    }
    let encoded = if let Some(revision) = snapshot_revision {
        serde_json::to_vec(&(&body, &provenance, &parent, revision))?
    } else {
        serde_json::to_vec(&(&body, &provenance, &parent))?
    };
    let fingerprint = base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        ring::digest::digest(&ring::digest::SHA256, &encoded).as_ref(),
    );
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(
            jsonb_build_array('sample-series',$1::text,$2::text,$3::text,$4::text)::text,0))",
        &[&subject, &domain, &kind, &source],
    )
    .await?;
    let previous = tx
        .query_opt(
            "SELECT fingerprint,sample_count FROM watch_tower.series_batch
         WHERE (subject_id,domain_id,kind,source_id,request_key)=($1,$2,$3,$4,$5)",
            &[&subject, &domain, &kind, &source, &request],
        )
        .await?;
    if let Some(previous) = previous {
        ensure!(
            previous.get::<_, &str>(0) == fingerprint,
            "request key already used for a different batch"
        );
        return Ok(json!({"status":"replayed","sample_count":previous.get::<_,i32>(1)}));
    }
    let earliest = samples.first().map(|sample| sample.occurred_at);
    let latest = samples.last().map(|sample| sample.occurred_at);
    let profile = tx
        .query_opt(
            "SELECT coalesce(watch_tower.ingestion_time_allows($3,$4,retention),true),sample_schema,write_adapter,requires_record
         FROM watch_tower.series_profile WHERE domain_id=$1 AND kind=$2",
            &[&domain, &kind, &earliest, &latest],
        )
        .await?
        .context("unregistered series profile")?;
    ensure!(
        profile.get::<_, bool>(0),
        "sample timestamps are outside the ingestion window"
    );
    ensure!(
        profile.get::<_, Option<String>>(2).is_none(),
        "use the connector that owns this series"
    );
    ensure!(!profile.get::<_,bool>(3) || parent.is_some(),"series requires a parent record");
    let schema: Value = profile.get(1);
    watch_tower_core::series::validate_values(&schema, samples.iter().map(|sample| &sample.value))
        .map_err(InvalidSampleValue)?;
    if parent.is_some() {
        prepare_snapshot(tx, subject, domain, kind, source, parent, &provenance, snapshot_revision).await?;
    }
    let inserted: i64 = tx.query_one(
        "SELECT watch_tower.write_series_samples($1,$2,$3,$4,$5,$6,$7)",
        &[&subject,&domain,&kind,&source,&body,&provenance,&parent],
    ).await?.get(0);
    if inserted != i64::from(count) {
        let matches: i64 = tx.query_one(
            "SELECT count(*) FROM jsonb_array_elements($5) s
             JOIN watch_tower.series_sample p ON (p.subject_id,p.domain_id,p.kind,p.source_id)=($1,$2,$3,$4)
              AND p.occurred_at=(s->>'occurred_at')::timestamptz AND p.sample_key=s->>'sample_key'
              AND p.value=s->'value' AND p.provenance IS NOT DISTINCT FROM $6::jsonb
              AND p.parent_record_id IS NOT DISTINCT FROM $7::text",
            &[&subject,&domain,&kind,&source,&body,&provenance,&parent],
        ).await?.get(0);
        ensure!(
            matches == i64::from(count),
            "sample key and timestamp already used with different contents"
        );
    }
    tx.execute(
        "INSERT INTO watch_tower.series_batch
         (subject_id,domain_id,kind,source_id,request_key,actor_id,fingerprint,sample_count,parent_record_id,snapshot_revision)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        &[
            &subject,
            &domain,
            &kind,
            &source,
            &request,
            &actor,
            &fingerprint,
            &count,
            &parent,
            &snapshot_revision,
        ],
    )
    .await?;
    Ok(json!({"status":"accepted","sample_count":count,"inserted_count":inserted}))
}

async fn prepare_snapshot(
    tx: &Transaction<'_>, subject: &str, domain: &str, kind: &str, source: &str,
    parent: Option<&str>, provenance: &Option<Value>, revision: Option<i64>,
) -> Result<()> {
    let last: Option<i64> = tx.query_one(
        "SELECT max(snapshot_revision) FROM watch_tower.series_batch
         WHERE (subject_id,domain_id,kind,source_id,parent_record_id)=($1,$2,$3,$4,$5)",
        &[&subject,&domain,&kind,&source,&parent],
    ).await?.get(0);
    let Some(revision) = revision else {
        ensure!(last.is_none(), "series uses complete snapshots for this parent record");
        return Ok(());
    };
    ensure!(last.is_none_or(|last| last < revision), "a snapshot already exists for this revision");
    let allowed: bool = tx.query_one(
        "SELECT watch_tower.series_source_write_allowed($1,$2,$3,$4,$5)",
        &[&subject,&domain,&kind,&source,provenance],
    ).await?.get(0);
    ensure!(allowed, "series source is unavailable");
    tx.execute(
        "DELETE FROM watch_tower.series_sample
         WHERE (subject_id,domain_id,kind,source_id,parent_record_id)=($1,$2,$3,$4,$5)
           AND provenance IS NOT DISTINCT FROM $6::jsonb",
        &[&subject,&domain,&kind,&source,&parent,provenance],
    ).await?;
    Ok(())
}

pub async fn query(
    pool: &Pool,
    subject: &str,
    domain: &str,
    kind: &str,
    args: &Value,
) -> Result<Value> {
    let source = args
        .get("source_id")
        .map(|_| identifier(args, "source_id"))
        .transpose()?;
    let date = |name: &str| -> Result<DateTime<Utc>> {
        Ok(args[name]
            .as_str()
            .with_context(|| format!("missing {name}"))?
            .parse()?)
    };
    let window = Window::new(
        date("start")?,
        date("end")?,
        args["offset"].as_i64().unwrap_or(0),
        args["limit"].as_i64(),
        Duration::days(7),
    )
    .context("invalid series query range or offset")?;
    let client = pool.get().await?;
    let fetch = window.limit + 1;
    let rows = client
        .query(
            "SELECT s.occurred_at,s.sample_key,s.value,s.source_id,s.provenance,s.parent_record_id
         FROM watch_tower.series_read s
         WHERE (s.subject_id,s.domain_id,s.kind)=($1,$2,$3) AND ($4::text IS NULL OR s.source_id=$4)
           AND s.occurred_at>=$5 AND s.occurred_at<$6
         ORDER BY s.occurred_at,s.source_id,s.sample_key LIMIT $7 OFFSET $8",
            &[
                &subject,
                &domain,
                &kind,
                &source,
                &window.start,
                &window.end,
                &fetch,
                &window.offset,
            ],
        )
        .await?;
    let samples: Vec<Value> = rows.iter().take(window.limit as usize).map(|row| json!({
        "occurred_at":row.get::<_,DateTime<Utc>>(0),"sample_key":row.get::<_,&str>(1),"value":row.get::<_,Value>(2),
        "source_id":row.get::<_,&str>(3),"provenance":row.get::<_,Option<Value>>(4),
        "parent_record_id":row.get::<_,Option<&str>>(5)
    })).collect();
    Ok(json!({"kind":kind,"source_id":source,"samples":samples,
        "next_offset":(rows.len() as i64==fetch).then(||window.offset.saturating_add(window.limit))}))
}

pub async fn purge_expired(pool: &Pool) -> Result<()> {
    let client = pool.get().await?;
    watch_tower_core::database::purge_expired_series(&**client).await
}

fn valid_identifier(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 160 && !value.chars().any(char::is_control)
}

fn identifier<'a>(args: &'a Value, field: &str) -> Result<&'a str> {
    args[field]
        .as_str()
        .filter(|value| valid_identifier(value))
        .with_context(|| format!("invalid {field}"))
}
