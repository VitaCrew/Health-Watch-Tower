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
        let (actual, target, role, covered) =
            progress_for_habit(tx, self.subject, self.domain, habit, period).await?;
        let missed = covered && actual < i64::from(target);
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
                    if covered { "record_corrected" } else { "insufficient_data" },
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
                 consent_read_grant,consent_write_grant,data_complete)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
             ON CONFLICT (subject_id,domain_id,habit_id,period_start) DO UPDATE SET
               revision=e.revision+CASE WHEN (e.missed,e.consent_client_id,e.consent_version,
                      e.consent_read_grant,e.consent_write_grant,e.data_complete)
                    IS DISTINCT FROM (excluded.missed,excluded.consent_client_id,excluded.consent_version,
                      excluded.consent_read_grant,excluded.consent_write_grant,excluded.data_complete) THEN 1 ELSE 0 END,
               missed=excluded.missed, consent_client_id=excluded.consent_client_id,
               consent_version=excluded.consent_version,
               consent_read_grant=excluded.consent_read_grant,consent_write_grant=excluded.consent_write_grant,
               data_complete=excluded.data_complete
             RETURNING id,revision",
            &[&self.subject,&self.domain,&habit,&period,&missed,&consent_client,&consent_version,
              &read_grant,&write_grant,&covered],
        ).await?;
        let id: String = evaluated.get(0);
        let revision: i64 = evaluated.get(1);
        let followup = if let Some(role) = role.filter(|_| missed) {
            queue_missed_followup(tx,self.subject,self.domain,&id,revision,role).await?
                .context("goal evaluation consent is no longer active")?
        } else {
            Value::Null
        };
        Ok(
            json!({"recurring_action_id":habit,"period_start":period,"actual":actual,"target":target,
            "met":covered.then_some(!missed),
            "status":if !covered {"insufficient_data"} else if missed {"missed"} else {"met"},
            "evaluation_revision":revision,"follow_up":followup}),
        )
    }
}

pub enum Change<'a> {
    Record(&'a str, Option<DateTime<Utc>>, Option<DateTime<Utc>>),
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
    let (input, key, before, after, day) = match change {
        Change::Record(kind, before, after) => ("record", kind, before, after, None),
        Change::Event(kind, at) => ("event", kind, None, Some(at), None),
        Change::Plan(kind) => ("plan", kind, None, None, None),
        Change::Checkin(habit, day) => ("checkin", habit, None, None, Some(day)),
    };
    let candidates = tx.query(
        "SELECT e.id,e.habit_id,e.period_start,e.revision,e.missed,e.data_complete
           FROM watch_tower.goal_period_evaluation e
           JOIN watch_tower.recurring_action h ON (h.subject_id,h.domain_id,h.id)=(e.subject_id,e.domain_id,e.habit_id)
           JOIN watch_tower.timetable_goal_rule rule ON (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
          CROSS JOIN LATERAL watch_tower.goal_period_bounds(
              e.period_start,h.starts_on,h.cadence,h.timezone
          ) period
          WHERE (e.subject_id,e.domain_id)=($1,$2) AND h.deleted_at IS NULL
            AND period.closed AND period.anchor=e.period_start
            AND CASE $3::text
                WHEN 'record' THEN rule.record_type=$4 AND rule.aggregation IN ('count','sum','plan_completion')
                WHEN 'event' THEN rule.ingest_kind=$4 AND rule.aggregation IN ('event_count','event_sum')
                WHEN 'plan' THEN rule.record_type=$4 AND rule.aggregation='plan_completion'
                WHEN 'checkin' THEN h.id=$4 AND rule.aggregation='checkin'
                ELSE false END
            AND (rule.aggregation='plan_completion' OR ($5::timestamptz IS NULL AND $6::timestamptz IS NULL)
                OR EXISTS (
                    SELECT FROM unnest(ARRAY[$5,$6]::timestamptz[]) AS input_time(at)
                    WHERE (at AT TIME ZONE h.timezone)::date >= period.start_date
                      AND (at AT TIME ZONE h.timezone)::date < period.end_date))
            AND ($7::date IS NULL OR ($7>=period.start_date AND $7<period.end_date))",
        &[&subject,&domain,&input,&key,&before,&after,&day],
    ).await?;
    for row in candidates {
        let (actual, target, role, covered) =
            progress_for_habit(tx, subject, domain, row.get(1), row.get(2)).await?;
        let missed = covered && actual < i64::from(target);
        if (missed,covered) == (row.get::<_,bool>(4),row.get::<_,bool>(5)) {
            continue;
        }
        let id: &str = row.get(0);
        let revision: i64 = tx.query_one(
            "UPDATE watch_tower.goal_period_evaluation SET missed=$4,data_complete=$5,revision=revision+1
              WHERE subject_id=$1 AND domain_id=$2 AND id=$3 RETURNING revision",
            &[&subject,&domain,&id,&missed,&covered],
        ).await?.get(0);
        if !missed {
            cancel(tx, subject, domain, id, row.get(3),
                if covered {"record_corrected"} else {"insufficient_data"}).await?;
        } else if let Some(role) = role {
            queue_missed_followup(tx,subject,domain,id,revision,role).await?;
        }
    }
    Ok(())
}

async fn queue_missed_followup(
    tx: &Transaction<'_>, subject: &str, domain: &str, id: &str, revision: i64, role: String,
) -> Result<Option<Value>> {
    let authorized: bool = tx.query_one(
        "SELECT watch_tower.goal_followup_consent_active($1,$2,$3,$4)",
        &[&subject,&domain,&id,&revision],
    ).await?.get(0);
    if !authorized {
        return Ok(None);
    }
    let request = FollowupRequest {
        idempotency_key: format!("goal:{id}:{revision}"),
        subject_id: subject.to_owned(),
        adapter_id: domain.to_owned(),
        record_id: id.to_owned(),
        record_revision: revision,
        reason_code: "goal_missed".into(),
        role,
        urgency: "routine".into(),
    };
    ensure!(request.is_valid(), "invalid goal follow-up request");
    Ok(Some(crate::store::create_followup_in(tx,&request,domain,None).await?))
}

async fn progress_for_habit(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    habit: &str,
    period: NaiveDate,
) -> Result<(i64, i32, Option<String>, bool)> {
    let row = tx
        .query_opt(
            "SELECT rule.aggregation,coalesce(rule.ingest_kind,rule.record_type,''),
                kind.quantity_field,kind.completion_filter,h.target_value,h.timezone,
                bounds.start_date,bounds.end_date,bounds.closed,h.cel_filter,h.followup_role,
                h.schedule IS NOT NULL,h.coverage_source_id
           FROM watch_tower.recurring_action h
           JOIN watch_tower.timetable_goal_rule rule ON (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
           LEFT JOIN watch_tower.timetable_record_type kind
             ON (kind.domain_id,kind.id)=(rule.domain_id,rule.record_type)
          CROSS JOIN LATERAL watch_tower.goal_period_bounds($4,h.starts_on,h.cadence,h.timezone) bounds
          WHERE h.subject_id=$1 AND rule.domain_id=$2 AND h.id=$3 AND h.deleted_at IS NULL
            AND bounds.anchor=$4",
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
    let source: Option<&str> = row.get(12);
    let covered = if let Some(source) = source {
        crate::ingest::coverage::complete(tx,subject,domain,source,&kind,start,end,&timezone).await?
    } else {
        true
    };
    let scope = Period {
        subject,
        domain,
        aggregation: &aggregation,
        occurrence_plans_only,
        source_id: source,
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
        covered,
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
