use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use tokio_postgres::Transaction;

pub(crate) const MAX_RECORD_ITEMS: usize = 300;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanItemPolicy {
    #[serde(default)]
    match_fields: Vec<String>,
    positive_quantity_field: Option<String>,
}

pub(crate) fn validate_plan_item_policy(value: &Value) -> Result<()> {
    let policy: PlanItemPolicy = serde_json::from_value(value.clone()).context("invalid plan item policy")?;
    let valid = |field: &str| !field.trim().is_empty() && field.len() <= 64;
    let distinct = policy.match_fields.iter().collect::<std::collections::HashSet<_>>();
    ensure!(
        policy.match_fields.len() <= 16 && distinct.len() == policy.match_fields.len()
            && policy.match_fields.iter().all(|field| valid(field))
            && policy.positive_quantity_field.as_deref().is_none_or(valid),
        "invalid plan item policy fields"
    );
    Ok(())
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NativeRecordItem {
    payload: Value,
    pub(super) plan_target: Option<PlanTarget>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PlanTarget {
    pub(super) plan_id: String,
    plan_revision: i64,
    position: i32,
}

pub(super) fn native_items(value: &Value, schema: Option<&Value>) -> Result<Vec<NativeRecordItem>> {
    let items: Vec<NativeRecordItem> = serde_json::from_value(value.clone()).context("invalid record items")?;
    let validator = schema.map(jsonschema::validator_for).transpose()?;
    ensure!(items.len() <= MAX_RECORD_ITEMS, "at most {MAX_RECORD_ITEMS} record items are allowed");
    for item in &items {
        ensure!(item.payload.is_object(), "record item payload must be an object");
        ensure!(validator.as_ref().is_none_or(|v| v.is_valid(&item.payload)),
            "record item payload does not match its registered JSON Schema");
        if let Some(target) = &item.plan_target {
            ensure!(!target.plan_id.trim().is_empty() && target.plan_id.len() <= 256
                && target.plan_revision > 0 && (1..=30).contains(&target.position),
                "invalid plan target");
        }
    }
    Ok(items)
}

pub(super) async fn write_record_items(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    id: &str,
    revision: i64,
    item_type: &str,
    input: &Value,
    items: &[NativeRecordItem],
) -> Result<()> {
    // Remove only changed target links, allowing items to swap targets in one revision.
    tx.execute(
        "DELETE FROM watch_tower.timetable_plan_item_actual a USING watch_tower.timetable_record_item i
         WHERE a.item_id=i.id AND (i.subject_id,i.domain_id,i.record_id)=($1,$2,$3) AND i.item_type=$5
           AND (($4::jsonb->(i.position-1)->'plan_target'->>'plan_id') IS DISTINCT FROM a.plan_id
             OR ($4::jsonb->(i.position-1)->'plan_target'->>'plan_revision')::bigint IS DISTINCT FROM a.plan_revision
             OR ($4::jsonb->(i.position-1)->'plan_target'->>'position')::integer IS DISTINCT FROM a.target_position)",
        &[&subject,&domain,&id,&input,&item_type],
    ).await?;
    tx.execute(
        "UPDATE watch_tower.timetable_record_item SET deleted_at=now(),revision=revision+1
         WHERE (subject_id,domain_id,record_id,item_type)=($1,$2,$3,$4)
           AND deleted_at IS NULL AND position>jsonb_array_length($5)",
        &[&subject,&domain,&id,&item_type,&input],
    ).await?;
    for (offset, item) in items.iter().enumerate() {
        let position = i32::try_from(offset)? + 1;
        let row = tx.query_opt(
            "INSERT INTO watch_tower.timetable_record_item AS i(subject_id,domain_id,record_id,position,item_type,payload)
             VALUES ($1,$2,$3,$4,$6,$5)
             ON CONFLICT (subject_id,domain_id,record_id,position) DO UPDATE
             SET payload=excluded.payload,deleted_at=NULL,
                 revision=i.revision+((i.payload IS DISTINCT FROM excluded.payload OR i.deleted_at IS NOT NULL)::int)
             WHERE i.item_type=excluded.item_type RETURNING id",
            &[&subject,&domain,&id,&position,&item.payload,&item_type],
        ).await?.context("record item position belongs to a connector")?;
        if let Some(target) = &item.plan_target {
            tx.query_one("SELECT watch_tower.link_plan_item($1,$2,$3,$4,$5,$6,$7)",
                &[&subject,&domain,&id,&row.get::<_,&str>(0),&target.plan_id,&target.plan_revision,&target.position],
            ).await?;
        }
    }
    tx.execute(
        "UPDATE watch_tower.record_revision SET snapshot=jsonb_set(snapshot,'{items}',$5)
         WHERE (subject_id,domain_id,record_id,revision)=($1,$2,$3,$4)",
        &[&subject,&domain,&id,&revision,&input],
    ).await?;
    Ok(())
}

pub(super) async fn preserve_record_items(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    id: &str,
    revision: i64,
    item_type: &str,
) -> Result<()> {
    let valid: bool = tx.query_one(
            "SELECT NOT EXISTS (
                SELECT FROM watch_tower.timetable_plan_item_actual a
                JOIN watch_tower.timetable_record_item i ON i.id=a.item_id
                WHERE (i.subject_id,i.domain_id,i.record_id,i.item_type)=($1,$2,$3,$4)
                  AND NOT EXISTS (
                      SELECT FROM watch_tower.timetable_plan_item_progress p
                      WHERE (p.subject_id,p.domain_id,p.plan_id,p.revision)=($1,$2,a.plan_id,a.plan_revision)
                        AND p.actuals @> jsonb_build_array(jsonb_build_object('record_id',a.item_id))
                  )
             )",
            &[&subject,&domain,&id,&item_type],
    ).await?.get(0);
    ensure!(valid, "corrected record no longer completes its plan targets; replace the items to change their links");
    tx.execute(
        "WITH details AS (
            SELECT jsonb_agg(jsonb_build_object('payload',i.payload) || CASE WHEN a.item_id IS NULL THEN '{}'::jsonb
                     ELSE jsonb_build_object('plan_target',jsonb_build_object(
                         'plan_id',a.plan_id,'plan_revision',a.plan_revision,'position',a.target_position))
                     END ORDER BY i.position) AS items
            FROM watch_tower.timetable_record_item i
            LEFT JOIN watch_tower.timetable_plan_item_actual a ON a.item_id=i.id
            WHERE (i.subject_id,i.domain_id,i.record_id,i.item_type)=($1,$2,$3,$5) AND i.deleted_at IS NULL
         )
         UPDATE watch_tower.record_revision r SET snapshot=jsonb_set(r.snapshot,'{items}',details.items)
         FROM details WHERE (r.subject_id,r.domain_id,r.record_id,r.revision)=($1,$2,$3,$4)
           AND details.items IS NOT NULL",
        &[&subject,&domain,&id,&revision,&item_type],
    ).await?;
    Ok(())
}

#[derive(Default,serde::Deserialize)]
#[serde(default,deny_unknown_fields)]
pub(crate) struct RecordWritePolicy {
    pub allow_multiple_plan_records: bool,
    pub require_interval: bool,
}

#[derive(Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct PlanResponsePolicy {
    record_id_from_plan: bool,
    request_namespace: Option<String>,
    payload_fields: Option<ResponseFields>,
    source: Option<String>,
}

pub(super) async fn confirm_plan(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    kind: &str,
    plan: &str,
    request: &str,
    actor: &str,
    time: DateTime<Utc>,
    payload: &Value,
    policy: &PlanResponsePolicy,
    source_adapter: Option<&str>,
    source_identity: Option<(&str, &str)>,
) -> Result<(Value, Option<DateTime<Utc>>)> {
    payload["response"].as_str().context("response is required")?;
    let id = if policy.record_id_from_plan {
        plan.to_owned()
    } else {
        format!("plan-response:{plan}")
    };
    let key = policy.request_namespace.as_ref().map_or_else(
        || request.to_owned(), |namespace| format!("{namespace}:{plan}"),
    );
    let mut body = payload.clone();
    let generated_time_field = if let Some(fields) = &policy.payload_fields {
        ensure!(
            !fields.record_id.is_empty()
                && !fields.occurred_at.is_empty()
                && fields.record_id != fields.occurred_at
                && fields.record_id != "response"
                && fields.occurred_at != "response",
            "plan response field names must be nonempty and distinct",
        );
        ensure!(payload.get(&fields.record_id).is_none() && payload.get(&fields.occurred_at).is_none(),
            "plan response provenance fields are assigned by the server");
        body[&fields.record_id] = json!(plan);
        body[&fields.occurred_at] = json!(time);
        Some(fields.occurred_at.as_str())
    } else {
        None
    };
    let (source, source_record_id) = source_identity.map_or_else(
        || (policy.source.as_deref().unwrap_or("manual"), None),
        |(source, record_id)| (source, Some(record_id)),
    );
    let record = tx
        .query_opt(
            "SELECT id,revision,occurred_at,payload,replayed
             FROM watch_tower.confirm_plan_response($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
            &[&subject, &domain, &kind, &plan, &id, &key, &time, &body, &source, &actor, &generated_time_field,
              &source_record_id, &policy.request_namespace.is_some()],
        )
        .await
        .map_err(|error| super::domain_records::response_policy_error(error.into()))?
        .context("plan response conflicts with a different confirmed fact")?;
    let accepted = record.get(2);
    let replayed: bool = record.get(4);
    if !replayed {
        super::journal::publish_confirmation(tx, super::journal::Change {
            subject, domain, record_id:record.get(0), record_type:kind, revision:1,
            occurred_at:accepted, payload:record.get(3),
        }, source_adapter).await?;
    }
    let status = if replayed { "replayed" } else { "created" };
    Ok((super::domain_records::result(&record, status), (!replayed).then_some(accepted)))
}

#[derive(Default,serde::Deserialize)]
#[serde(default,deny_unknown_fields)]
pub(super) struct RecordChangePolicy {
    pub owner_field: Option<String>,
    pub owner_binding_type: Option<String>,
    pub preserve_payload: bool,
    pub align_interval: bool,
    pub item_type: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResponseFields {
    pub record_id: String,
    pub occurred_at: String,
}
