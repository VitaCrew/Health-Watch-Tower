use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use tokio_postgres::Transaction;

const FORMAT: &str = "watch-tower-portable-v1";
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Export {
    subject_id: String,
    domain_id: String,
    client_id: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Import {
    subject_id: String,
    domain_id: String,
    client_id: String,
    actor: String,
    dry_run: bool,
    package: Value,
}

fn hash(value: &Value) -> Result<String> {
    let bytes = serde_json::to_vec(value)?;
    ensure!(bytes.len() <= MAX_BYTES, "portable package exceeds 4 MiB");
    Ok(ring::digest::digest(&ring::digest::SHA256, &bytes)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

async fn check_scope(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    client: &str,
    write: bool,
) -> Result<()> {
    let allowed:bool=tx.query_one("SELECT EXISTS(SELECT FROM watch_tower.subject WHERE id=$1 AND lifecycle_state='active')
        AND NOT EXISTS(SELECT FROM watch_tower.data_sharing_policy WHERE (subject_id,domain_id,client_id)=($1,$2,$3))
        AND EXISTS(SELECT FROM watch_tower.domain_grant($1,$3,$2,'records.read') WHERE active)
        AND (NOT $4::boolean OR EXISTS(SELECT FROM watch_tower.domain_grant($1,$3,$2,'records.write') WHERE active))",
        &[&subject,&domain,&client,&write]).await?.get(0);
    ensure!(
        allowed,
        "portable package requires an active unprojected consent"
    );
    Ok(())
}

pub(crate) async fn export(database: &str, input: &[u8]) -> Result<Value> {
    let r: Export = serde_json::from_slice(input)?;
    ensure!(
        r.start < r.end && r.end - r.start <= chrono::Duration::days(31),
        "invalid export window"
    );
    let pool = crate::store::connect(database).await?;
    let mut db = pool.get().await?;
    let tx = db
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    check_scope(&tx, &r.subject_id, &r.domain_id, &r.client_id, false).await?;
    let rows=tx.query("SELECT jsonb_build_object('export_id',r.id,'type',r.record_type,
         'occurred_at',r.occurred_at,'started_at',r.started_at,'ended_at',r.ended_at,'payload',r.payload,
         'revision',r.revision,'contract_version',v.contract_version),t.record_schema,
         r.timetable_plan_id IS NULL AND t.write_adapter IS NULL AND t.record_schema IS NOT NULL
          AND NOT(t.record_change_policy ? 'owner_field')
          AND NOT EXISTS(SELECT FROM watch_tower.timetable_record_item i
            WHERE (i.subject_id,i.domain_id,i.record_id)=(r.subject_id,r.domain_id,r.id) AND i.deleted_at IS NULL)
      FROM watch_tower.retained_record r JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
      JOIN watch_tower.record_revision v ON (v.subject_id,v.domain_id,v.record_id,v.revision)=(r.subject_id,r.domain_id,r.id,r.revision)
      WHERE (r.subject_id,r.domain_id)=($1,$2) AND r.occurred_at>=$3 AND r.occurred_at<$4
      ORDER BY r.occurred_at,r.id LIMIT 501",&[&r.subject_id,&r.domain_id,&r.start,&r.end]).await?;
    ensure!(
        rows.len() <= 500,
        "export exceeds 500 records; shorten the window"
    );
    let mut records = Vec::new();
    let mut record_types = BTreeMap::new();
    let mut ids = Vec::new();
    for row in rows {
        ensure!(
            row.get::<_, bool>(2),
            "window contains a record with a plan, item, owner, or connector dependency"
        );
        let record: Value = row.get(0);
        ids.push(string(&record, "export_id")?.to_owned());
        record_types.insert(string(&record, "type")?.to_owned(), row.get::<_, Value>(1));
        records.push(record);
    }
    let samples=tx.query("SELECT s.kind,s.source_id,s.parent_record_id,
         jsonb_build_object('occurred_at',s.occurred_at,'sample_key',s.sample_key,'value',s.value),
         p.sample_schema,p.contract_version,p.write_adapter IS NULL
      FROM watch_tower.series_read s JOIN watch_tower.series_profile p USING(domain_id,kind)
      WHERE (s.subject_id,s.domain_id)=($1,$2) AND
        (s.parent_record_id=ANY($3) OR (s.parent_record_id IS NULL AND s.occurred_at>=$4 AND s.occurred_at<$5))
      ORDER BY s.kind,s.source_id,s.parent_record_id,s.occurred_at,s.sample_key LIMIT 2001",
      &[&r.subject_id,&r.domain_id,&ids,&r.start,&r.end]).await?;
    ensure!(
        samples.len() <= 2000,
        "export exceeds 2000 series samples; shorten the window"
    );
    let mut series_types = BTreeMap::new();
    let mut batches: BTreeMap<_, Vec<Value>> = BTreeMap::new();
    for row in samples {
        ensure!(
            row.get::<_, bool>(6),
            "window contains connector-managed series"
        );
        let kind: String = row.get(0);
        series_types.insert(
            kind.clone(),
            json!({"schema":row.get::<_,Value>(4),"contract_version":row.get::<_,i64>(5)}),
        );
        batches
            .entry((
                kind,
                row.get::<_, String>(1),
                row.get::<_, Option<String>>(2),
            ))
            .or_default()
            .push(row.get(3));
    }
    let batches=batches.into_iter().map(|((kind,source,parent),samples)|
        json!({"kind":kind,"source":source,"parent":parent,"samples":samples})).collect::<Vec<_>>();
    let resources = json!({"format":FORMAT,"record_types":record_types,"series_types":series_types,
        "records":records,"series":batches});
    let sha256 = hash(&resources)?;
    tx.commit().await?;
    Ok(json!({"sha256":sha256,"resources":resources}))
}

fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 160 && !s.chars().any(char::is_control))
        .with_context(|| format!("invalid {key}"))
}

pub(crate) async fn import(database: &str, input: &[u8]) -> Result<Value> {
    ensure!(
        input.len() <= MAX_BYTES + 4096,
        "portable import input exceeds 4 MiB"
    );
    let r: Import = serde_json::from_slice(input)?;
    let body = &r.package["resources"];
    let checksum = hash(body)?;
    ensure!(
        body["format"] == FORMAT && r.package["sha256"] == checksum,
        "portable package format or checksum mismatch"
    );
    let records = body["records"].as_array().context("missing records")?;
    let batches = body["series"].as_array().context("missing series")?;
    ensure!(
        records.len() <= 500 && batches.len() <= 2000,
        "portable package exceeds record or batch limit"
    );
    let pool = crate::store::connect(database).await?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(
        crate::store::lock_active_subject(&*tx, &r.subject_id).await?,
        "target subject unavailable"
    );
    crate::timetable::goal_followups::lock_domain(&tx, &r.subject_id, &r.domain_id).await?;
    check_scope(&tx, &r.subject_id, &r.domain_id, &r.client_id, true).await?;
    let mut ids = BTreeMap::new();
    let mut kinds = BTreeSet::new();
    for (index, record) in records.iter().enumerate() {
        let kind = string(record, "type")?;
        if kinds.insert(kind) {
            let row=tx.query_opt("SELECT record_schema FROM watch_tower.timetable_record_type
                 WHERE (domain_id,id)=($1,$2) AND write_adapter IS NULL AND NOT(record_change_policy ? 'owner_field') FOR SHARE",
                &[&r.domain_id,&kind]).await?.context("target record type unavailable")?;
            ensure!(
                row.get::<_, Option<Value>>(0).as_ref() == body["record_types"].get(kind),
                "target record type schema differs"
            );
        }
        let export_id = string(record, "export_id")?;
        ensure!(!ids.contains_key(export_id), "duplicate export record ID");
        let mut args = json!({"domain_id":r.domain_id,"record_type":kind,"operation":"create_record",
            "request_key":format!("portable-{checksum}-{index}"),"occurred_at":record["occurred_at"],"payload":record["payload"]});
        for key in ["started_at", "ended_at"] {
            if !record[key].is_null() {
                args[key] = record[key].clone();
            }
        }
        let saved = crate::timetable::domain_records::write_in(
            &tx,
            &r.subject_id,
            &r.actor,
            &args,
            &Default::default(),
            None,
            crate::timetable::domain_records::WritePurpose::Direct,
        )
        .await?;
        ids.insert(export_id, string(&saved, "id")?.to_owned());
    }
    let mut samples = 0;
    for (index, batch) in batches.iter().enumerate() {
        let kind = string(batch, "kind")?;
        let profile=tx.query_opt("SELECT sample_schema FROM watch_tower.series_profile WHERE (domain_id,kind)=($1,$2)
            AND write_adapter IS NULL FOR SHARE",&[&r.domain_id,&kind]).await?.context("target series type unavailable")?;
        ensure!(
            profile.get::<_, Value>(0) == body["series_types"][kind]["schema"],
            "target series schema differs"
        );
        let entries = batch["samples"].as_array().context("missing samples")?;
        samples += entries.len();
        ensure!(samples <= 2000, "portable package exceeds sample limit");
        let source = hash(&json!([&checksum, string(batch, "source")?]))?;
        let mut args = json!({"source_id":format!("portable-{source}"),"request_key":format!("portable-{checksum}-{index}"),
            "samples":entries});
        if let Some(parent) = batch["parent"].as_str() {
            args["parent_record_id"] = json!(ids
                .get(parent)
                .context("missing parent record in package")?);
        }
        for offset in (0..entries.len()).step_by(1000) {
            args["samples"] = json!(&entries[offset..(offset + 1000).min(entries.len())]);
            args["request_key"] = json!(format!("portable-{checksum}-{index}-{offset}"));
            crate::series::ingest(
                &tx,
                &r.subject_id,
                &r.actor,
                &r.domain_id,
                kind,
                &args,
                crate::series::WriteOrigin::Mcp,
            )
            .await?;
        }
    }
    if r.dry_run {
        tx.rollback().await?;
    } else {
        tx.commit().await?;
    }
    Ok(
        json!({"status":if r.dry_run {"ready"} else {"imported"},"records":records.len(),"samples":samples,"checksum":checksum}),
    )
}
