use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio_postgres::{Client, Transaction};

use super::writes;

pub(super) async fn lock_for_account(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    id: &str,
    bindings: &crate::store::AccountBindings,
) -> Result<()> {
    let account_bindings = serde_json::to_value(bindings)?;
    tx.query_opt(
        "SELECT p.id FROM watch_tower.timetable_plan p
         LEFT JOIN watch_tower.plan_source_adapter a ON a.id=p.source_adapter
         LEFT JOIN watch_tower.plan_source_identity b
           ON (b.subject_id,b.domain_id,b.plan_id)=(p.subject_id,p.domain_id,p.id)
         WHERE (p.subject_id,p.domain_id,p.id)=($1,$2,$3)
           AND p.deleted_at IS NULL
           AND watch_tower.plan_owner_allowed(a.read_policy->>'owner_binding_type',b.source_owner,$4)
         FOR UPDATE OF p",
        &[&subject,&domain,&id,&account_bindings],
    ).await?.context("plan is not available to this account")?;
    Ok(())
}

pub async fn write<F>(
    tx: &Transaction<'_>,
    subject: &str,
    actor: &str,
    domain: &str,
    kind: Option<&str>,
    args: &Value,
    bindings: &crate::store::AccountBindings,
    validate: F,
) -> Result<Value>
where
    F: Fn(&Value) -> Result<Value>,
{
    let operation = super::domain_records::field(args, "operation")?;
    ensure!(
        matches!(operation, "create_plan" | "update_plan" | "delete_plan"),
        "unsupported plan operation"
    );
    ensure!(
        crate::store::lock_active_subject(tx, subject).await?,
        "subject is unavailable"
    );
    super::goal_followups::lock_domain(tx, subject, domain).await?;
    let delete = operation == "delete_plan";
    let scheduled = if delete {
        None
    } else {
        let time: DateTime<Utc> = super::domain_records::field(args, "planned_at")?.parse()?;
        ensure!(
            time.timestamp_subsec_nanos() % 1000 == 0,
            "timestamp precision exceeds microseconds"
        );
        let payload = validate(&args["payload"])?;
        Some((time, payload))
    };
    let (plan, action) =
        if operation == "create_plan" {
            let key = super::domain_records::field(args, "request_key")?;
            writes::check_request_key(key)?;
            let kind = kind.context("record_type is required")?;
            let (time, payload) = scheduled.context("plan date is required")?;
            writes::response_window(&payload)?;
            let row = tx.query_opt(
            "SELECT id,revision,status FROM watch_tower.create_plan($1,$2,$3,$4,$5,$6,$7)",
            &[&subject,&domain,&kind,&key,&time,&payload,&actor],
        ).await?.context("request key already used for another plan")?;
            if row.get::<_, &str>(2) == "replayed" {
                return Ok(super::domain_records::result(&row, "replayed"));
            }
            (row, "created")
        } else {
            let id = super::domain_records::field(args, "id")?;
            let revision = args["expected_revision"]
                .as_i64()
                .filter(|value| *value > 0)
                .context("expected_revision must be positive")?;
            lock_for_account(tx, subject, domain, id, bindings).await?;
            let (time, payload) = if let Some((time, payload)) = scheduled {
                let payload =
                    normalize_update(tx, subject, domain, kind, id, revision, payload)
                        .await?;
                (Some(time), Some(payload))
            } else {
                (None, None)
            };
            (
                tx.query_opt(
                    "SELECT id,revision FROM watch_tower.change_plan(
                $1,$2,$3,$4,$5,$6,$7,$8,$9)",
                    &[
                        &subject,
                        &domain,
                        &kind,
                        &id,
                        &revision,
                        &time,
                        &payload,
                        &delete,
                        &actor,
                    ],
                )
                .await?
                .context("plan is unavailable, changed or has an active actual record")?,
                if delete { "deleted" } else { "corrected" },
            )
        };
    let resolved_kind;
    let kind = if let Some(kind) = kind {
        kind
    } else {
        resolved_kind = tx
            .query_one(
                "SELECT record_type FROM watch_tower.timetable_plan
             WHERE (subject_id,domain_id,id)=($1,$2,$3)",
                &[&subject, &domain, &plan.get::<_, &str>(0)],
            )
            .await?
            .get::<_, String>(0);
        &resolved_kind
    };
    super::goal_followups::reconcile(
        tx,
        subject,
        domain,
        super::goal_followups::Change::Plan(kind),
    )
    .await?;
    Ok(super::domain_records::result(&plan, action))
}

async fn normalize_update(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    kind: Option<&str>,
    id: &str,
    revision: i64,
    mut payload: Value,
) -> Result<Value> {
    let previous = tx
        .query_opt(
            "SELECT a.definition_policy
         FROM watch_tower.timetable_plan p
         LEFT JOIN watch_tower.plan_source_adapter a ON a.id=p.source_adapter
         WHERE p.subject_id=$1 AND p.domain_id=$4
           AND p.id=$2 AND p.revision=$3 AND p.deleted_at IS NULL
           AND ($5::text IS NULL OR p.record_type=$5) FOR UPDATE OF p",
            &[&subject, &id, &revision, &domain, &kind],
        )
        .await?
        .context("plan is missing or its revision changed")?;
    writes::response_window(&payload)?;
    let definition_policy: Option<Value> = previous.get(0);
    if let Some(policy) = definition_policy {
        payload = super::plan_formats::normalize_definition(policy, payload)?;
    }
    Ok(payload)
}

pub async fn timeline(
    db: &Client,
    subject: &str,
    domain: &str,
    bindings: &crate::store::AccountBindings,
    args: &Value,
) -> Result<(Vec<Value>, bool)> {
    let account_bindings = serde_json::to_value(bindings)?;
    let rows=db.query(
        "SELECT jsonb_build_object('id',p.id,'record_type',p.record_type,'planned_at',p.planned_at,
            'revision',p.revision,'payload',p.payload,'recurring_action_id',p.recurring_action_id,
            'occurrence_date',p.occurrence_date,'actual_id',completion.actual_id,
            'actual_revision',completion.actual_revision,'actual_kind',completion.actual_kind,
            'actual_source_id',completion.actual_source_id,'actual_event_key',completion.actual_event_key,
            'state',completion.state)
            || CASE WHEN completion.required_count>0
                    THEN jsonb_build_object('source',completion.projection_source,'actuals',completion.actuals,
                         'required_count',completion.required_count,'completed_count',completion.completed_count)
                    ELSE '{}'::jsonb END
         FROM watch_tower.timetable_plan p
         JOIN watch_tower.active_data_subject u ON u.id=p.subject_id
         JOIN watch_tower.timetable_plan_completion completion
           ON (completion.subject_id,completion.domain_id,completion.plan_id)=(p.subject_id,p.domain_id,p.id)
         LEFT JOIN watch_tower.plan_source_adapter source ON source.id=p.source_adapter
         LEFT JOIN watch_tower.plan_source_identity owner
           ON (owner.subject_id,owner.domain_id,owner.plan_id)=(p.subject_id,p.domain_id,p.id)
         WHERE p.subject_id=$1 AND p.domain_id=$2
           AND (source.read_policy->>'domain' IS NULL OR source.read_policy->>'domain'=p.domain_id)
           AND (NOT coalesce((source.read_policy->>'requires_binding')::boolean,false)
                OR EXISTS (SELECT FROM watch_tower.plan_source_binding b
                           WHERE (b.subject_id,b.domain_id,b.plan_id,b.source_adapter)=
                                 (p.subject_id,p.domain_id,p.id,p.source_adapter)
                             AND b.source_key IS NOT DISTINCT FROM p.source_key))
           AND watch_tower.plan_owner_allowed(source.read_policy->>'owner_binding_type',owner.source_owner,$5)
           AND ((p.occurrence_date IS NOT NULL
                 AND p.occurrence_date BETWEEN $3::text::date AND $4::text::date)
             OR (p.occurrence_date IS NULL
                 AND p.planned_at>=($3::text::date::timestamp AT TIME ZONE 'UTC')
                 AND p.planned_at<(($4::text::date+1)::timestamp AT TIME ZONE 'UTC')))
         ORDER BY p.planned_at,p.id LIMIT 501",
        &[&subject,&domain,&args["start"].as_str(),&args["end"].as_str(),&account_bindings],
    ).await?;
    let entries = rows.iter().take(500).map(|row| row.get(0)).collect();
    Ok((entries, rows.len() > 500))
}
