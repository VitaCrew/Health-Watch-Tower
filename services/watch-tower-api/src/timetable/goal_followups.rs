use anyhow::{ensure, Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{json, Value};
use tokio_postgres::Transaction;
use watch_tower_core::followups::FollowupRequest;

use super::habit_filter::{Filter, Period};

pub struct Evaluation<'a> {
    pub subject: &'a str,
    pub domain: &'a str,
    pub consent_client: &'a str,
    pub consent_version: i64,
    pub read_grant: Option<&'a str>,
    pub write_grant: Option<&'a str>,
}

pub async fn lock_domain(tx: &Transaction<'_>, subject: &str, domain: &str) -> Result<()> {
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended(
             jsonb_build_array('goal-evaluation',$1::text,$2::text)::text,0))",
        &[&subject, &domain],
    )
    .await?;
    Ok(())
}

impl Evaluation<'_> {
    pub async fn run(
        &self,
        tx: &Transaction<'_>,
        args: &Value,
    ) -> Result<Value> {
        let habit = args["recurring_action_id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 160)
            .context("invalid recurring_action_id")?;
        let period: NaiveDate = args["period_start"]
            .as_str()
            .context("missing period_start")?
            .parse()?;
        lock_domain(tx, self.subject, self.domain).await?;
        let (actual, target, role) =
            progress_for_habit(tx, self.subject, self.domain, habit, period).await?;
        let missed = actual < i64::from(target);
        let previous = tx
            .query_opt(
                "SELECT id,revision,missed,consent_client_id,consent_version,
                        consent_read_grant,consent_write_grant
             FROM watch_tower.goal_period_evaluation
             WHERE (subject_id,domain_id,habit_id,period_start)=($1,$2,$3,$4) FOR UPDATE",
                &[&self.subject, &self.domain, &habit, &period],
            )
            .await?;
        let mut consent_client = self.consent_client;
        let mut consent_version = self.consent_version;
        let mut read_grant = self.read_grant;
        let mut write_grant = self.write_grant;
        if let Some(row) = previous.as_ref().filter(|row| row.get::<_, bool>(2)) {
            let id: &str = row.get(0);
            let revision: i64 = row.get(1);
            if !missed {
                cancel(
                    &tx,
                    self.subject,
                    self.domain,
                    id,
                    revision,
                    "record_corrected",
                )
                .await?;
            } else {
                let still_authorized: bool = tx
                    .query_one(
                        "SELECT watch_tower.goal_followup_consent_active($1,$2,$3,$4)",
                        &[&self.subject, &self.domain, &id, &revision],
                    )
                    .await?
                    .get(0);
                if still_authorized {
                    consent_client = row.get(3);
                    consent_version = row.get(4);
                    read_grant = row.get(5);
                    write_grant = row.get(6);
                } else {
                    cancel(
                        &tx,
                        self.subject,
                        self.domain,
                        id,
                        revision,
                        "consent_revoked",
                    )
                    .await?;
                }
            }
        }
        let evaluated = tx.query_one(
            "INSERT INTO watch_tower.goal_period_evaluation AS e
                (subject_id,domain_id,habit_id,period_start,missed,consent_client_id,consent_version,
                 consent_read_grant,consent_write_grant)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
             ON CONFLICT (subject_id,domain_id,habit_id,period_start) DO UPDATE SET
               revision=e.revision+CASE WHEN (e.missed,e.consent_client_id,e.consent_version,
                      e.consent_read_grant,e.consent_write_grant)
                    IS DISTINCT FROM (excluded.missed,excluded.consent_client_id,excluded.consent_version,
                      excluded.consent_read_grant,excluded.consent_write_grant) THEN 1 ELSE 0 END,
               missed=excluded.missed, consent_client_id=excluded.consent_client_id,
               consent_version=excluded.consent_version,
               consent_read_grant=excluded.consent_read_grant,consent_write_grant=excluded.consent_write_grant
             RETURNING id,revision",
            &[&self.subject,&self.domain,&habit,&period,&missed,&consent_client,&consent_version,
              &read_grant,&write_grant],
        ).await?;
        let id: String = evaluated.get(0);
        let revision: i64 = evaluated.get(1);
        let followup = if let Some(role) = role.filter(|_| missed) {
            let authorized: bool = tx
                .query_one(
                    "SELECT watch_tower.goal_followup_consent_active($1,$2,$3,$4)",
                    &[&self.subject, &self.domain, &id, &revision],
                )
                .await?
                .get(0);
            ensure!(authorized, "goal evaluation consent is no longer active");
            let request = FollowupRequest {
                idempotency_key: format!("goal:{id}:{revision}"),
                subject_id: self.subject.to_owned(),
                adapter_id: self.domain.to_owned(),
                record_id: id,
                record_revision: revision,
                reason_code: "goal_missed".into(),
                role,
                urgency: "routine".into(),
            };
            ensure!(request.is_valid(), "invalid goal follow-up request");
            crate::store::create_followup_in(tx, &request, self.domain, None).await?
        } else {
            Value::Null
        };
        Ok(
            json!({"recurring_action_id":habit,"period_start":period,"actual":actual,"target":target,
            "met":!missed,"evaluation_revision":revision,"follow_up":followup}),
        )
    }
}

pub enum Change<'a> {
    Record(&'a str, Option<DateTime<Utc>>),
    Event(&'a str, DateTime<Utc>),
    Plan(&'a str),
    Checkin(&'a str, NaiveDate),
}

// Callers hold the domain lock through the input write and this reconciliation.
pub async fn reconcile(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    change: Change<'_>,
) -> Result<()> {
    let (input, key, occurrence, day) = match change {
        Change::Record(kind, at) => ("record", kind, at, None),
        Change::Event(kind, at) => ("event", kind, Some(at), None),
        Change::Plan(kind) => ("plan", kind, None, None),
        Change::Checkin(habit, day) => ("checkin", habit, None, Some(day)),
    };
    let candidates = tx.query(
        "SELECT e.id,e.habit_id,e.period_start,e.revision
           FROM watch_tower.goal_period_evaluation e
           JOIN watch_tower.recurring_action h ON (h.subject_id,h.domain_id,h.id)=(e.subject_id,e.domain_id,e.habit_id)
           JOIN watch_tower.timetable_goal_rule rule ON (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
          CROSS JOIN LATERAL (
              SELECT greatest(e.period_start,h.starts_on) AS period_start,
                     e.period_start+CASE WHEN h.cadence='weekly' THEN 7 ELSE 1 END AS period_end
          ) period
          WHERE (e.subject_id,e.domain_id)=($1,$2) AND e.missed AND h.deleted_at IS NULL
            AND CASE $3::text
                WHEN 'record' THEN rule.record_type=$4 AND rule.aggregation IN ('count','sum','plan_completion')
                WHEN 'event' THEN rule.ingest_kind=$4 AND rule.aggregation IN ('event_count','event_sum')
                WHEN 'plan' THEN rule.record_type=$4 AND rule.aggregation='plan_completion'
                WHEN 'checkin' THEN h.id=$4 AND rule.aggregation='checkin'
                ELSE false END
            AND (rule.aggregation='plan_completion' OR $5::timestamptz IS NULL OR
                 ($5::timestamptz AT TIME ZONE h.timezone)::date >= period.period_start AND
                 ($5::timestamptz AT TIME ZONE h.timezone)::date < period.period_end)
            AND ($6::date IS NULL OR ($6>=period.period_start AND $6<period.period_end))",
        &[&subject,&domain,&input,&key,&occurrence,&day],
    ).await?;
    for row in candidates {
        let (actual, target, _) =
            progress_for_habit(tx, subject, domain, row.get(1), row.get(2)).await?;
        if actual >= i64::from(target) {
            let id: &str = row.get(0);
            tx.execute(
                "UPDATE watch_tower.goal_period_evaluation SET missed=false,revision=revision+1
                  WHERE subject_id=$1 AND domain_id=$2 AND id=$3",
                &[&subject, &domain, &id],
            )
            .await?;
            cancel(tx, subject, domain, id, row.get(3), "record_corrected").await?;
        }
    }
    Ok(())
}

async fn progress_for_habit(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    habit: &str,
    period: NaiveDate,
) -> Result<(i64, i32, Option<String>)> {
    let row = tx
        .query_opt(
            "SELECT rule.aggregation,coalesce(rule.ingest_kind,rule.record_type,''),
                kind.quantity_field,kind.completion_filter,h.target_value,h.timezone,
                greatest($4::date,h.starts_on),bounds.period_end,
                (bounds.period_end::timestamp AT TIME ZONE h.timezone)<=now(),h.cel_filter,h.followup_role,
                h.schedule IS NOT NULL
           FROM watch_tower.recurring_action h
           JOIN watch_tower.timetable_goal_rule rule ON (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
           LEFT JOIN watch_tower.timetable_record_type kind
             ON (kind.domain_id,kind.id)=(rule.domain_id,rule.record_type)
          CROSS JOIN LATERAL (
              SELECT $4::date+CASE WHEN h.cadence='weekly' THEN 7 ELSE 1 END AS period_end
          ) bounds
          WHERE h.subject_id=$1 AND rule.domain_id=$2 AND h.id=$3 AND h.deleted_at IS NULL
            AND (h.cadence='daily' OR extract(isodow FROM $4::date)=1)
            AND bounds.period_end>h.starts_on",
            &[&subject, &domain, &habit, &period],
        )
        .await?
        .context("habit is unavailable for this domain and period")?;
    ensure!(row.get::<_, bool>(8), "the goal period is still open");
    let aggregation: String = row.get(0);
    let kind: String = row.get(1);
    let quantity_field: Option<String> = row.get(2);
    let completion_filter: Option<Value> = row.get(3);
    let target: i32 = row.get(4);
    let timezone: String = row.get(5);
    let start: NaiveDate = row.get(6);
    let end: NaiveDate = row.get(7);
    let occurrence_plans_only: bool = row.get(11);
    if aggregation == "plan_completion" {
        let last_day = end.pred_opt().context("invalid goal period")?;
        let action = occurrence_plans_only.then_some(habit);
        super::goals::materialize_occurrences(tx, subject, domain, start, last_day, Some(&kind), action).await?;
    }
    let expression: Option<String> = row.get(9);
    let filter = expression.as_deref().map(Filter::compile).transpose()?;
    let scope = Period {
        subject,
        domain,
        aggregation: &aggregation,
        occurrence_plans_only,
        kind: &kind,
        quantity_field: quantity_field.as_deref(),
        completion_filter: completion_filter.as_ref(),
        start,
        end,
        timezone: &timezone,
    };
    Ok((
        scope.progress(tx, habit, filter.as_ref()).await?.actual,
        target,
        row.get(10),
    ))
}

async fn cancel(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    id: &str,
    revision: i64,
    reason: &str,
) -> Result<()> {
    tx.query_one(
        "SELECT watch_tower.cancel_goal_followup($1,$2,$3,$4,$5)",
        &[&subject, &domain, &id, &revision, &reason],
    )
    .await?;
    Ok(())
}
