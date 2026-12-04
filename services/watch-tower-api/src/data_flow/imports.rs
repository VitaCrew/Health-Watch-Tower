use anyhow::{ensure, Context, Result};
use deadpool_postgres::Pool;
use serde_json::{json, Value};
use tokio_postgres::Transaction;

pub(super) async fn run(
    pool: &Pool,
    subject: &str,
    client: &str,
    actor: &str,
    bindings: &crate::store::AccountBindings,
    args: &Value,
) -> Result<Value> {
    let domain = super::field(args, "domain_id")?;
    let id = super::field(args, "batch_id")?;
    let operation = super::field(args, "operation")?;
    let mut db = pool.get().await?;
    let mut tx = db.transaction().await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    ensure!(
        crate::store::lock_active_subject(&*tx, subject).await?,
        "subject unavailable"
    );
    crate::timetable::goal_followups::lock_domain(&tx, subject, domain).await?;
    if operation == "stage" {
        let changes = args["changes"]
            .as_array()
            .filter(|changes| (1..=25).contains(&changes.len()))
            .context("stage requires 1 to 25 changes")?;
        ensure!(
            serde_json::to_vec(changes)?.len() <= 256 * 1024,
            "import exceeds 256 KiB"
        );
        for change in changes {
            ensure!(
                change["domain_id"] == domain
                    && matches!(
                        change["operation"].as_str(),
                        Some("create_record" | "update_record" | "delete_record")
                    ),
                "import changes must target the same domain"
            );
            ensure!(
                [
                    "source_identity",
                    "source_order",
                    "source_change_id",
                    "source_mapping",
                    "workload"
                ]
                .iter()
                .all(|field| change.get(field).is_none()),
                "managed source operations need their collector credential"
            );
        }
        let row=tx.query_opt("INSERT INTO watch_tower.record_import_batch AS b
            (subject_id,domain_id,actor_id,client_id,id,changes,fingerprint)
            VALUES($1,$2,$3,$4,$5,$6,encode(sha256(convert_to($6::jsonb::text,'UTF8')),'hex'))
            ON CONFLICT(subject_id,domain_id,actor_id,client_id,id) DO UPDATE SET fingerprint=b.fingerprint
            WHERE b.fingerprint=excluded.fingerprint AND b.expires_at>now() RETURNING status",
            &[&subject,&domain,&actor,&client,&id,&args["changes"]]).await?.context("batch key conflict or expired")?;
        let status: &str = row.get(0);
        tx.commit().await?;
        return Ok(json!({"status":status,"batch_id":id,"changes":changes.len()}));
    }
    let row=tx.query_opt("SELECT changes,fingerprint,status,result FROM watch_tower.record_import_batch
        WHERE (subject_id,domain_id,actor_id,client_id,id)=($1,$2,$3,$4,$5) AND expires_at>now() FOR UPDATE",
        &[&subject,&domain,&actor,&client,&id]).await?.context("import batch unavailable")?;
    let status: &str = row.get(2);
    if operation == "publish" && status == "published" {
        let result: Value = row.get(3);
        ensure!(
            args["preview_digest"] == result["preview_digest"],
            "preview digest differs from the publication"
        );
        tx.commit().await?;
        return Ok(result);
    }
    if operation == "cancel" && status == "cancelled" {
        return Ok(json!({"status":"cancelled","batch_id":id}));
    }
    ensure!(status == "staged", "import batch has already closed");
    if operation == "cancel" {
        tx.execute(
            "UPDATE watch_tower.record_import_batch SET status='cancelled',changes='[]'
            WHERE (subject_id,domain_id,actor_id,client_id,id)=($1,$2,$3,$4,$5)",
            &[&subject, &domain, &actor, &client, &id],
        )
        .await?;
        tx.commit().await?;
        return Ok(json!({"status":"cancelled","batch_id":id}));
    }
    ensure!(
        matches!(operation, "preview" | "publish"),
        "unsupported import operation"
    );
    let changes: Vec<Value> = serde_json::from_value(row.get(0))?;
    let fingerprint: &str = row.get(1);
    let fence: Value = tx
        .query_one(
            "SELECT coalesce(jsonb_object_agg(record_type,position),'{}')
        FROM watch_tower.record_feed_head WHERE (subject_id,domain_id)=($1,$2)",
            &[&subject, &domain],
        )
        .await?
        .get(0);
    let before = effect_counts(&tx, subject, domain).await?;
    let simulation = tx.transaction().await?;
    let results = apply(&simulation, subject, actor, bindings, &changes).await?;
    let after = effect_counts(&simulation, subject, domain).await?;
    simulation.rollback().await?;
    let mut counts = std::collections::BTreeMap::new();
    for result in &results {
        *counts
            .entry(result["status"].as_str().unwrap_or("unknown"))
            .or_insert(0_u32) += 1;
    }
    let impact = json!({"record_changes":counts,"followup_delta":after.0-before.0,
        "queued_rule_delta":after.1-before.1,
        "plan_completion":{"before":{"eligible":before.2,"completed":before.3},
            "after":{"eligible":after.2,"completed":after.3}}});
    let digest:String=tx.query_one("SELECT encode(sha256(convert_to(jsonb_build_array($1::text,$2::jsonb,$3::jsonb)::text,'UTF8')),'hex')",
        &[&fingerprint,&fence,&impact]).await?.get(0);
    if operation == "preview" {
        tx.commit().await?;
        return Ok(
            json!({"status":"preview","batch_id":id,"preview_digest":digest,"impact":impact}),
        );
    }
    ensure!(
        args["preview_digest"].as_str() == Some(&digest),
        "import preview changed"
    );
    apply(&tx, subject, actor, bindings, &changes).await?;
    let result =
        json!({"status":"published","batch_id":id,"preview_digest":digest,"impact":impact});
    tx.execute(
        "UPDATE watch_tower.record_import_batch SET status='published',changes='[]',result=$6
       WHERE (subject_id,domain_id,actor_id,client_id,id)=($1,$2,$3,$4,$5)",
        &[&subject, &domain, &actor, &client, &id, &result],
    )
    .await?;
    tx.commit().await?;
    Ok(result)
}

async fn apply(
    tx: &Transaction<'_>,
    subject: &str,
    actor: &str,
    bindings: &crate::store::AccountBindings,
    changes: &[Value],
) -> Result<Vec<Value>> {
    use crate::timetable::domain_records::{write_in, WritePurpose};
    let mut results = Vec::with_capacity(changes.len());
    for change in changes {
        results.push(
            write_in(
                tx,
                subject,
                actor,
                change,
                bindings,
                None,
                WritePurpose::Direct,
            )
            .await?,
        );
    }
    Ok(results)
}

async fn effect_counts(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
) -> Result<(i64, i64, i64, i64)> {
    let row=tx.query_one("SELECT (SELECT count(*) FROM watch_tower.followup_request WHERE (subject_id,domain_id)=($1,$2)),
        (SELECT count(*) FROM watch_tower.rule_evaluation_queue WHERE (subject_id,domain_id)=($1,$2)
           AND status IN ('pending','claimed')),
        (SELECT count(*) FROM watch_tower.timetable_plan_completion WHERE (subject_id,domain_id)=($1,$2)),
        (SELECT count(*) FROM watch_tower.timetable_plan_completion WHERE (subject_id,domain_id)=($1,$2) AND state='completed')",
        &[&subject,&domain]).await?;
    Ok((row.get(0), row.get(1), row.get(2), row.get(3)))
}
