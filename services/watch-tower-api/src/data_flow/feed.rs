use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use deadpool_postgres::Pool;
use ring::{digest, hmac};
use serde_json::{json, Value};

pub(super) async fn read(
    pool: &Pool,
    subject: &str,
    client: &str,
    actor: &str,
    bindings: &crate::store::AccountBindings,
    args: &Value,
) -> Result<Value> {
    let domain = super::field(args, "domain_id")?;
    let kind = super::field(args, "record_type")?;
    let limit = args["limit"].as_i64().unwrap_or(100);
    ensure!((1..=200).contains(&limit), "invalid feed limit");
    let mut db = pool.get().await?;
    let tx = db
        .build_transaction()
        .read_only(true)
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .start()
        .await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    let reader_scope = serde_json::to_vec(&(subject, client, actor, domain, kind, bindings))?;
    let scope = URL_SAFE_NO_PAD.encode(digest::digest(&digest::SHA256, &reader_scope).as_ref());
    let row=tx.query_opt("SELECT k.secret,coalesce(h.position,0),coalesce(h.floor,0),
         encode(sha256(convert_to(jsonb_build_array(t.record_change_policy,t.retention,
            (SELECT jsonb_agg(jsonb_build_array(s.source_id,s.status) ORDER BY s.source_id)
             FROM watch_tower.data_source_status s
             WHERE (s.subject_id,s.domain_id)=($1,$2) AND $3=ANY(s.records)))::text,'UTF8')),'hex'),
         watch_tower.retention_cutoff(t.retention)
        FROM watch_tower.feed_signing_key k
        JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=($2,$3)
        LEFT JOIN watch_tower.record_feed_head h ON (h.subject_id,h.domain_id,h.record_type)=($1,$2,$3)",
        &[&subject,&domain,&kind]).await?.context("record type unavailable")?;
    let signing_key = hmac::Key::new(hmac::HMAC_SHA256, row.get(0));
    let head: i64 = row.get(1);
    let floor: i64 = row.get(2);
    let policy: &str = row.get(3);
    let retained_from: chrono::DateTime<chrono::Utc> = row.get(4);
    let cursor = |position: i64| -> Result<String> {
        let body = serde_json::to_vec(&(&scope, policy, position, chrono::Utc::now().timestamp()))?;
        Ok(format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(&body),
            URL_SAFE_NO_PAD.encode(hmac::sign(&signing_key, &body).as_ref())
        ))
    };
    let Some(supplied) = args.get("cursor") else {
        return Ok(
            json!({"status":"snapshot_required","next_cursor":cursor(head)?,"changes":[],"retained_from":retained_from}),
        );
    };
    let (body, tag) = supplied
        .as_str()
        .filter(|s| s.len() <= 400)
        .and_then(|s| s.split_once('.'))
        .context("invalid cursor")?;
    let body = URL_SAFE_NO_PAD.decode(body)?;
    let tag = URL_SAFE_NO_PAD.decode(tag)?;
    hmac::verify(&signing_key, &body, &tag).map_err(|_| anyhow::anyhow!("invalid feed cursor"))?;
    let (encoded, previous_policy, position, issued): (String, String, i64, i64) =
        serde_json::from_slice(&body)?;
    ensure!(encoded == scope && position <= head, "cursor scope changed");
    if previous_policy != policy
        || position < floor
        || chrono::Utc::now().timestamp().saturating_sub(issued) > 7 * 86400
    {
        return Ok(
            json!({"status":"snapshot_required","next_cursor":cursor(head)?,"changes":[],"retained_from":retained_from}),
        );
    }
    let rows=tx.query("SELECT f.position,r.id,r.revision,r.removed
        FROM watch_tower.record_feed_entry f
        JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(f.domain_id,f.record_type)
        LEFT JOIN LATERAL (
          SELECT r.id,r.revision,r.deleted_at IS NOT NULL AS removed
          FROM watch_tower.record r
          JOIN watch_tower.subject s ON s.id=r.subject_id AND s.lifecycle_state='active'
          LEFT JOIN watch_tower.record_revision h ON r.deleted_at IS NOT NULL AND
            (h.subject_id,h.domain_id,h.record_id,h.revision)=(r.subject_id,r.domain_id,r.id,r.revision-1)
          CROSS JOIN LATERAL (SELECT CASE WHEN r.deleted_at IS NULL THEN r.payload ELSE h.snapshot->'payload' END payload) before
          WHERE (r.subject_id,r.domain_id,r.id)=(f.subject_id,f.domain_id,f.record_id)
            AND r.erasure_requested_at IS NULL AND before.payload IS NOT NULL
            AND watch_tower.retention_allows(r.occurred_at,t.retention)
            AND watch_tower.record_source_access_allowed(r.subject_id,r.domain_id,r.id,before.payload)
            AND (t.record_change_policy->>'owner_field' IS NULL OR
              coalesce(before.payload->>(t.record_change_policy->>'owner_field'),r.subject_id)
                =coalesce($6::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id))
        ) r ON true
        WHERE (f.subject_id,f.domain_id,f.record_type)=($1,$2,$3) AND f.position>$4
        ORDER BY f.position LIMIT $5",&[&subject,&domain,&kind,&position,&(limit+1),&json!(bindings)]).await?;
    let more = rows.len() > limit as usize;
    let end = if more {
        rows[limit as usize - 1].get(0)
    } else {
        head
    };
    let mut invalidated = false;
    let mut changes = std::collections::BTreeMap::new();
    for row in rows.iter().take(limit as usize) {
        if let Some(id) = row.get::<_, Option<&str>>(1) {
            let operation = if row.get::<_, bool>(3) {
                "delete"
            } else {
                "upsert"
            };
            changes.insert(
                id,
                json!({"id":id,"revision":row.get::<_,i64>(2),"operation":operation}),
            );
        } else {
            invalidated = true;
        }
    }
    Ok(
        json!({"status":if invalidated {"snapshot_required"} else {"changes"},
        "next_cursor":cursor(if invalidated {head}else{end})?,"has_more":more && !invalidated,"retained_from":retained_from,
        "changes":if invalidated {Vec::new()}else{changes.into_values().collect::<Vec<_>>()}}),
    )
}
