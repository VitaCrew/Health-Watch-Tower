use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Period {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

pub(super) async fn run(
    pool: &Pool,
    subject: &str,
    bindings: &crate::store::AccountBindings,
    args: &Value,
    write: bool,
) -> Result<Value> {
    let domain = super::field(args, "domain_id")?;
    let kind = super::field(args, "record_type")?;
    let id = super::field(args, "record_id")?;
    let mut db = pool.get().await?;
    let tx = db.build_transaction().read_only(!write).start().await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    if write {
        ensure!(
            crate::store::lock_active_subject(&*tx, subject).await?,
            "subject unavailable"
        );
        crate::timetable::goal_followups::lock_domain(&tx, subject, domain).await?;
    }
    let record=tx.query_opt("SELECT r.revision FROM watch_tower.retained_record r
        JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
        WHERE (r.subject_id,r.domain_id,r.id,r.record_type)=($1,$2,$3,$4)
          AND r.deleted_at IS NULL AND r.erasure_requested_at IS NULL
          AND watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,r.payload)
          AND (t.record_change_policy->>'owner_field' IS NULL OR
             coalesce(r.payload->>(t.record_change_policy->>'owner_field'),r.subject_id)
              = coalesce($5::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id))",
        &[&subject,&domain,&id,&kind,&json!(bindings)]).await?.context("record unavailable")?;
    if !write {
        let valid: DateTime<Utc> = super::field(args, "valid_at")?.parse()?;
        let known: Option<DateTime<Utc>> = args
            .get("known_at")
            .map(|_| {
                super::field(args, "known_at")?
                    .parse()
                    .map_err(anyhow::Error::from)
            })
            .transpose()?;
        let row=tx.query_opt("SELECT v.record_revision,v.valid_from,v.valid_until,v.known_from,v.version
           FROM watch_tower.record_validity v
           JOIN watch_tower.retained_record_revision h ON
             (h.subject_id,h.domain_id,h.record_id,h.revision)=(v.subject_id,v.domain_id,v.record_id,v.record_revision)
           JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(h.domain_id,h.record_type)
           WHERE (v.subject_id,v.domain_id,v.record_id)=($1,$2,$3)
             AND v.valid_from<=$4 AND v.valid_until>$4
             AND v.known_from<=coalesce($5,statement_timestamp()) AND (v.known_until IS NULL OR v.known_until>coalesce($5,statement_timestamp()))
             AND coalesce($5,statement_timestamp())<=statement_timestamp()
             AND watch_tower.record_source_access_allowed(h.subject_id,h.domain_id,h.record_id,h.snapshot->'payload')
             AND (t.record_change_policy->>'owner_field' IS NULL OR
               coalesce((h.snapshot->'payload')->>(t.record_change_policy->>'owner_field'),h.subject_id)
                =coalesce($6::jsonb->>(t.record_change_policy->>'owner_binding_type'),h.subject_id))",
            &[&subject,&domain,&id,&valid,&known,&json!(bindings)]).await?;
        return Ok(row.map_or(json!({"status":"no_effective_version"}),|row|json!({
            "status":"effective","record_id":id,"record_revision":row.get::<_,i64>(0),
            "valid_from":row.get::<_,DateTime<Utc>>(1),"valid_until":row.get::<_,DateTime<Utc>>(2),
            "known_from":row.get::<_,DateTime<Utc>>(3),"version":row.get::<_,i64>(4)
        })));
    }
    let revision: i64 = record.get(0);
    ensure!(
        args["revision"].as_i64() == Some(revision),
        "record revision changed"
    );
    let expected = args["expected_version"]
        .as_i64()
        .filter(|version| *version >= 0)
        .context("invalid expected_version")?;
    let latest: i64 = tx
        .query_one(
            "SELECT coalesce(max(version),0) FROM watch_tower.record_validity
        WHERE (subject_id,domain_id,record_id)=($1,$2,$3)",
            &[&subject, &domain, &id],
        )
        .await?
        .get(0);
    ensure!(latest == expected, "effective-period version changed");
    let mut periods: Vec<Period> = serde_json::from_value(args["periods"].clone())?;
    ensure!(
        (1..=32).contains(&periods.len()),
        "select 1 to 32 effective periods"
    );
    periods.sort_by_key(|period| period.start);
    ensure!(
        periods.iter().all(|period| period.start < period.end
            && period.start.timestamp_subsec_nanos() % 1000 == 0
            && period.end.timestamp_subsec_nanos() % 1000 == 0)
            && periods.windows(2).all(|pair| pair[0].end <= pair[1].start),
        "invalid or overlapping effective periods"
    );
    let instant:DateTime<Utc>=tx.query_one("SELECT greatest(clock_timestamp(),coalesce(max(known_from)+interval '1 microsecond',clock_timestamp()))
        FROM watch_tower.record_validity WHERE (subject_id,domain_id,record_id)=($1,$2,$3)",
        &[&subject,&domain,&id]).await?.get(0);
    let starts: Vec<_> = periods.iter().map(|period| period.start).collect();
    let ends: Vec<_> = periods.iter().map(|period| period.end).collect();
    tx.execute(
        "UPDATE watch_tower.record_validity SET known_until=$4
        WHERE (subject_id,domain_id,record_id)=($1,$2,$3) AND known_until IS NULL",
        &[&subject, &domain, &id, &instant],
    )
    .await?;
    tx.execute("INSERT INTO watch_tower.record_validity
       (subject_id,domain_id,record_id,record_revision,version,valid_from,valid_until,known_from)
       SELECT $1,$2,$3,$4,$5,p.start_at,p.end_at,$6 FROM unnest($7::timestamptz[],$8::timestamptz[]) p(start_at,end_at)",
       &[&subject,&domain,&id,&revision,&(latest+1),&instant,&starts,&ends]).await?;
    tx.commit().await?;
    Ok(json!({"status":"set","version":latest+1,"known_from":instant,"record_revision":revision}))
}
