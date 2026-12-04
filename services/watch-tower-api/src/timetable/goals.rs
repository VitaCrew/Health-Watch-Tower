use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
#[cfg(test)]
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{json, Value};

use super::habit_filter::{Filter, Period};

pub async fn create_for_domain(
    client: &impl tokio_postgres::GenericClient,
    subject: &str,
    domain: &str,
    goal_rule_id: &str,
    args: &Value,
) -> Result<Value> {
    let title = args["title"].as_str().unwrap_or_default().trim();
    let cadence = args["cadence"].as_str().unwrap_or_default();
    let target = args["target_value"].as_i64().unwrap_or_default();
    let timezone = args["timezone"].as_str().unwrap_or_default();
    let starts_on = parse_date(args["starts_on"].as_str(), "starts_on")?;
    ensure!(
        (1..=120).contains(&title.chars().count()),
        "title must be 1 to 120 characters"
    );
    ensure!(
        matches!(cadence, "daily" | "weekly"),
        "unsupported habit cadence"
    );
    ensure!(
        target > 0 && target <= 1_000_000,
        "target_value is out of range"
    );
    let target = i32::try_from(target)?;
    ensure!(
        (1..=64).contains(&timezone.len()),
        "timezone must be 1 to 64 characters"
    );
    let id = new_id()?;
    let rule = client
        .query_opt(
            "SELECT aggregation,record_type FROM watch_tower.timetable_goal_rule WHERE id=$1 AND domain_id=$2",
            &[&goal_rule_id, &domain],
        )
        .await?
        .context("unknown Timetable goal rule")?;
    let aggregation: &str = rule.get(0);
    let record_type: Option<String> = rule.get(1);
    ensure!(
        aggregation != "plan_completion" || target <= 100,
        "plan completion target must be a percentage from 1 to 100"
    );
    let filter = if let Some(filter) = args.get("filter") {
        ensure!(
            matches!(aggregation, "count" | "sum" | "event_count" | "event_sum"),
            "CEL filters are supported only for count and sum habits"
        );
        let expression = filter
            .as_str()
            .context("habit filter must be a CEL string")?;
        Filter::compile(expression)?;
        Some(expression)
    } else {
        None
    };
    let followup_role = args.get("followup_role")
        .map(|role| role.as_str().context("followup_role must be a role name"))
        .transpose()?;
    if let Some(role) = followup_role {
        ensure!(
            crate::store::followup_role_registered(client, domain, role).await?,
            "follow-up role is not registered for this domain"
        );
    }
    let schedule = args.get("schedule").filter(|value| !value.is_null());
    if let Some(schedule) = schedule {
        ensure!(
            record_type.is_some(),
            "scheduled recurring actions require a registered record type"
        );
        validate_schedule(schedule)?;
        let schema: Option<Value> = client.query_one(
            "SELECT coalesce(plan_schema,record_schema) FROM watch_tower.timetable_record_type
             WHERE (domain_id,id)=($1,$2) FOR SHARE",
            &[&domain,&record_type],
        ).await?.get(0);
        let validator = super::plan_formats::payload_validator(schema.as_ref())?;
        let empty = json!({});
        super::plan_formats::validate_payload(
            validator.as_ref(), schedule.get("payload").unwrap_or(&empty),
        )?;
    }
    ensure!(
        client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM pg_timezone_names WHERE name=$1)",
                &[&timezone],
            )
            .await?
            .get::<_, bool>(0),
        "unknown timezone"
    );
    let schedule = schedule.cloned();
    client.query_one(
        "INSERT INTO watch_tower.recurring_action
            (subject_id,id,domain_id,title,goal_rule_id,cadence,target_value,timezone,starts_on,cel_filter,schedule,followup_role)
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING id",
        &[&subject, &id, &domain, &title, &goal_rule_id, &cadence, &target, &timezone, &starts_on, &filter, &schedule, &followup_role],
    ).await?;
    Ok(json!({"recurring_action_id":id,"status":"created"}))
}

fn validate_schedule(schedule: &Value) -> Result<()> {
    ensure!(schedule.is_object(), "schedule must be an object");
    let keys = schedule.as_object().context("schedule must be an object")?;
    if let Some(exceptions) = keys.get("exceptions") {
        let exceptions = exceptions.as_object().context("exceptions must map occurrence dates to skip or move")?;
        ensure!(exceptions.len() <= 366, "at most 366 occurrence exceptions are supported");
        for (date, exception) in exceptions {
            let day = parse_date(Some(date), "occurrence date")?;
            ensure!(day.to_string() == *date, "occurrence dates must use YYYY-MM-DD");
            let exception = exception.as_object().context("exception must be an object")?;
            match exception.get("action").and_then(Value::as_str) {
                Some("skip") if exception.len() == 1 => {},
                Some("move") if exception.len() == 2 => {
                    let target: chrono::DateTime<chrono::FixedOffset> =
                        exception.get("planned_at").and_then(Value::as_str)
                            .context("move requires planned_at with an offset")?.parse()?;
                    ensure!(target.timestamp_subsec_nanos() % 1000 == 0,
                        "timestamp precision exceeds microseconds");
                    ensure!((target.date_naive() - day).num_days().abs() <= 31,
                        "an occurrence can move at most 31 days");
                }
                _ => anyhow::bail!("invalid occurrence exception"),
            }
        }
    }
    ensure!(
        keys.keys()
            .all(|key| matches!(key.as_str(), "local_time" | "weekdays" | "payload" | "exceptions")),
        "schedule contains an unsupported field"
    );
    let local_time = schedule["local_time"]
        .as_str()
        .context("schedule.local_time must be HH:MM")?;
    chrono::NaiveTime::parse_from_str(local_time, "%H:%M")
        .context("schedule.local_time must be HH:MM")?;
    if let Some(weekdays) = schedule.get("weekdays") {
        let days = weekdays
            .as_array()
            .context("schedule.weekdays must be an array")?;
        ensure!(
            !days.is_empty() && days.len() <= 7,
            "schedule.weekdays must contain 1 to 7 days"
        );
        let mut seen = std::collections::HashSet::new();
        for day in days {
            let day = day
                .as_i64()
                .filter(|day| (1..=7).contains(day))
                .context("schedule weekdays use ISO values 1 through 7")?;
            ensure!(
                seen.insert(day),
                "schedule.weekdays cannot contain duplicates"
            );
        }
    }
    if let Some(payload) = schedule.get("payload") {
        ensure!(payload.is_object(), "schedule.payload must be an object");
    }
    Ok(())
}

async fn checkin(tx: &tokio_postgres::Transaction<'_>, subject: &str, domain: &str, args: &Value) -> Result<Value> {
    let habit_id = super::domain_records::field(args, "recurring_action_id")?;
    let day = parse_date(args["local_date"].as_str(), "local_date")?;
    let status = args["status"].as_str().unwrap_or_default();
    ensure!(
        matches!(status, "completed" | "skipped"),
        "unsupported check-in status"
    );
    let changed = tx.execute(
        "INSERT INTO watch_tower.habit_checkin(subject_id,domain_id,habit_id,local_date,status)
         SELECT h.subject_id,h.domain_id,h.id,$3,$4 FROM watch_tower.recurring_action h
         JOIN watch_tower.timetable_goal_rule rule ON (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
         WHERE (h.subject_id,h.id,h.domain_id)=($1,$2,$5) AND rule.aggregation='checkin'
           AND h.deleted_at IS NULL AND h.starts_on<=$3
         ON CONFLICT(subject_id,domain_id,habit_id,local_date) DO UPDATE SET status=excluded.status,created_at=now()",
        &[&subject, &habit_id, &day, &status, &domain],
    ).await?;
    ensure!(changed == 1, "active manual habit was not found");
    super::goal_followups::reconcile(
        tx, subject, domain, super::goal_followups::Change::Checkin(habit_id, day),
    ).await?;
    Ok(json!({"recurring_action_id":habit_id,"local_date":day,"status":status}))
}

pub async fn change(pool: &Pool, subject: &str, domain: &str, actor: &str, args: &Value) -> Result<Value> {
    let operation = super::domain_records::field(args, "operation")?;
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(crate::store::lock_active_subject(&*tx, subject).await?, "subject is unavailable");
    super::goal_followups::lock_domain(&tx,subject,domain).await?;
    if operation == "set_occurrence_exception" {
        let result = occurrence_exception(&tx,subject,domain,actor,args).await?;
        tx.commit().await?;
        return Ok(result);
    }
    if operation == "check_in" {
        let result = checkin(&tx,subject,domain,args).await?;
        tx.commit().await?;
        return Ok(result);
    }
    ensure!(matches!(operation,"update_habit" | "delete_habit"), "unknown habit operation");
    let deleted = operation == "delete_habit";
    let habit_id = super::domain_records::field(args, "recurring_action_id")?;
    let expected = args["expected_revision"].as_i64().filter(|version| *version>0)
        .context("expected_revision must be positive")?;
    let title = args["title"].as_str().map(str::trim);
    let target = args["target_value"].as_i64().map(i32::try_from).transpose()?;
    ensure!(deleted || title.is_some() || target.is_some(), "supply a new habit title or target");
    ensure!(title.is_none_or(|value| (1..=120).contains(&value.chars().count())), "invalid title");
    ensure!(target.is_none_or(|value| (1..=1_000_000).contains(&value)), "target_value is out of range");
    let row = tx.query_opt(
        "UPDATE watch_tower.recurring_action h SET title=coalesce($5,h.title),
             target_value=coalesce($6,h.target_value),deleted_at=CASE WHEN $7 THEN now() END,
             updated_at=now(),revision=h.revision+1
          FROM watch_tower.timetable_goal_rule rule
         WHERE (h.subject_id,h.domain_id,h.id,h.revision)=($1,$2,$3,$4)
           AND h.deleted_at IS NULL AND (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
           AND (rule.aggregation<>'plan_completion' OR coalesce($6,h.target_value)<=100)
        RETURNING h.revision",
        &[&subject,&domain,&habit_id,&expected,&title,&target,&deleted],
    ).await?.context("habit does not match the domain or current revision, or target is invalid")?;
    let revision: i64 = row.get(0);
    tx.execute(
        "WITH stale AS (
            UPDATE watch_tower.goal_period_evaluation SET missed=false,revision=revision+1
            WHERE (subject_id,domain_id,habit_id)=($1,$2,$3) AND missed
            RETURNING id,revision-1 AS old_revision
         ) SELECT watch_tower.cancel_goal_followup($1,$2,id,old_revision,'rule_version_superseded')
             FROM stale",
        &[&subject,&domain,&habit_id],
    ).await?;
    tx.commit().await?;
    Ok(json!({"recurring_action_id":habit_id,"revision":revision,"status":if deleted {"deleted"} else {"corrected"}}))
}

async fn occurrence_exception(
    tx: &tokio_postgres::Transaction<'_>, subject: &str, domain: &str, actor: &str, args: &Value,
) -> Result<Value> {
    let action = super::domain_records::field(args,"recurring_action_id")?;
    let day = parse_date(args["occurrence_date"].as_str(),"occurrence_date")?;
    let revision = args["expected_revision"].as_i64().filter(|n| *n > 0)
        .context("expected_revision must be positive")?;
    let exception = args.get("exception").context("exception is required; use null to restore")?;
    let row = tx.query_opt(
        "SELECT h.schedule,h.timezone,rule.record_type
           FROM watch_tower.recurring_action h
           JOIN watch_tower.timetable_goal_rule rule ON (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
          WHERE (h.subject_id,h.domain_id,h.id,h.revision)=($1,$2,$3,$4)
            AND h.schedule IS NOT NULL AND h.deleted_at IS NULL AND h.starts_on<=$5::date
            AND (NOT h.schedule ? 'weekdays' OR h.schedule->'weekdays' @> jsonb_build_array(extract(isodow FROM $5::date)::integer))
          FOR UPDATE OF h",
        &[&subject,&domain,&action,&revision,&day],
    ).await?.context("occurrence is unavailable or habit revision changed")?;
    let mut schedule: Value = row.get(0);
    let kind: &str = row.get(2);
    if schedule.get("exceptions").is_none() {
        schedule["exceptions"] = json!({});
    }
    let exceptions = schedule["exceptions"].as_object_mut().context("invalid stored exceptions")?;
    if exception.is_null() {
        exceptions.remove(&day.to_string());
    } else {
        exceptions.insert(day.to_string(),exception.clone());
    }
    validate_schedule(&schedule)?;
    let persisted = tx.query_opt(
        "SELECT p.id,p.revision,p.payload,p.occurrence_skipped,p.deleted_at IS NOT NULL,
                EXISTS (SELECT FROM watch_tower.timetable_plan_actual_occupancy o
                    WHERE (o.subject_id,o.domain_id,o.plan_id)=(p.subject_id,p.domain_id,p.id)
                      AND o.record_count+o.event_count+o.detail_count>0)
           FROM watch_tower.timetable_plan p
          WHERE (p.subject_id,p.domain_id,p.recurring_action_id,p.occurrence_date)=($1,$2,$3,$4)
          FOR UPDATE OF p",
        &[&subject,&domain,&action,&day],
    ).await?;
    let skip = exception["action"] == "skip";
    if let Some(plan) = persisted {
        let id: &str = plan.get(0);
        let rev: i64 = plan.get(1);
        let previously_skipped: bool = plan.get(3);
        ensure!(!plan.get::<_,bool>(5),"occurrence has an active actual record");
        ensure!(!plan.get::<_,bool>(4) || previously_skipped,"occurrence was deleted independently");
        let target: Option<chrono::DateTime<chrono::Utc>> = exception["planned_at"].as_str().map(str::parse).transpose()?;
        let timezone: &str = row.get(1);
        let local_time = schedule["local_time"].as_str().context("missing local time")?;
        tx.query_one(
            "SELECT set_config('watch_tower.plan_actor',$1,true)",&[&actor],
        ).await?;
        let changed = tx.query_one(
            "UPDATE watch_tower.timetable_plan p SET
                planned_at=coalesce($6,($5::date + $7::text::time) AT TIME ZONE $8),
                deleted_at=CASE WHEN $9 THEN clock_timestamp() END,occurrence_skipped=$9,revision=p.revision+1
              WHERE (p.subject_id,p.domain_id,p.id,p.revision)=($1,$2,$3,$4)
              RETURNING p.*",
            &[&subject,&domain,&id,&rev,&day,&target,&local_time,&timezone,&skip],
        ).await?;
        let new_revision: i64 = changed.get("revision");
        let journal_operation = if skip { "deleted" } else { "corrected" };
        tx.query_one("SELECT watch_tower.journal_plan_creation(p,$4,$5)
            FROM watch_tower.timetable_plan p WHERE (p.subject_id,p.domain_id,p.id,p.revision)=($1,$2,$3,$6)",
            &[&subject,&domain,&id,&actor,&journal_operation,&new_revision],
        ).await?;
    }
    let next: i64 = tx.query_one(
        "UPDATE watch_tower.recurring_action SET schedule=$4,revision=revision+1,updated_at=now()
         WHERE (subject_id,domain_id,id)=($1,$2,$3) RETURNING revision",
        &[&subject,&domain,&action,&schedule],
    ).await?.get(0);
    materialize_occurrences(tx,subject,domain,day,day,Some(kind),Some(action)).await?;
    super::goal_followups::reconcile(tx,subject,domain,super::goal_followups::Change::Plan(kind)).await?;
    Ok(json!({"recurring_action_id":action,"occurrence_date":day,"revision":next,"exception":exception}))
}

pub async fn timetable_for_domain(
    pool: &Pool,
    subject: &str,
    domain: &str,
    args: &Value,
) -> Result<Value> {
    let start = parse_date(args["start"].as_str(), "start")?;
    let end = parse_date(args["end"].as_str(), "end")?;
    ensure!(
        start <= end && (end - start).num_days() < 92,
        "select a date range of at most 92 days"
    );
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    ensure!(crate::store::lock_active_subject(&*tx, subject).await?, "subject is unavailable");
    super::goal_followups::lock_domain(&tx, subject, domain).await?;
    let result = query_timetable(&tx, subject, domain, start, end).await?;
    tx.commit().await?;
    Ok(result)
}

async fn query_timetable(
    client: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<Value> {
    materialize_occurrences(client, subject, domain, start, end, None, None).await?;
    let habits = client.query(
        "SELECT h.id,h.title,h.cadence,h.target_value,coalesce(zone.name,'UTC'),h.starts_on,h.revision,
                rule.aggregation, rule.record_type, kind.quantity_field, kind.unit, kind.completion_filter,
                rule.ingest_kind, h.cel_filter, h.schedule, h.followup_role,
                periods.anchors,periods.starts,periods.ends,h.coverage_source_id
           FROM watch_tower.recurring_action h
           JOIN watch_tower.timetable_goal_rule rule ON (rule.id,rule.domain_id)=(h.goal_rule_id,h.domain_id)
           LEFT JOIN watch_tower.timetable_record_type kind
             ON (kind.domain_id,kind.id)=(rule.domain_id,rule.record_type)
           LEFT JOIN pg_timezone_names zone ON zone.name=h.timezone
           CROSS JOIN LATERAL (
               SELECT array_agg(b.anchor ORDER BY b.anchor) AS anchors,
                      array_agg(b.start_date ORDER BY b.anchor) AS starts,
                      array_agg(b.end_date ORDER BY b.anchor) AS ends
               FROM (
                   SELECT DISTINCT bounds.anchor,bounds.start_date,bounds.end_date
                   FROM generate_series(0,$4::date-greatest($3::date,h.starts_on)) day(offset_days)
                   CROSS JOIN LATERAL watch_tower.goal_period_bounds(
                       greatest($3::date,h.starts_on)+day.offset_days,h.starts_on,h.cadence,coalesce(zone.name,'UTC')
                   ) bounds
               ) b
           ) periods
          WHERE (h.subject_id,h.domain_id)=($1,$2) AND h.deleted_at IS NULL ORDER BY h.created_at,h.id",
        &[&subject, &domain, &start, &end],
    ).await?;
    let mut items = Vec::with_capacity(habits.len());
    for habit in habits {
        let id: String = habit.get(0);
        let title: String = habit.get(1);
        let cadence: String = habit.get(2);
        let target: i32 = habit.get(3);
        let timezone: String = habit.get(4);
        let begins: NaiveDate = habit.get(5);
        let revision: i64 = habit.get(6);
        let aggregation: String = habit.get(7);
        let record_type: Option<String> = habit.get(8);
        let quantity_field: Option<String> = habit.get(9);
        let unit: Option<String> = habit.get(10);
        let completion_filter: Option<Value> = habit.get(11);
        let ingest_kind: Option<String> = habit.get(12);
        if begins > end || start > end {
            continue;
        }
        let expression: Option<&str> = habit.get(13);
        let schedule: Option<Value> = habit.get(14);
        let followup_role: Option<&str> = habit.get(15);
        let filter = expression.map(Filter::compile).transpose()?;
        let action = schedule.is_some().then_some(id.as_str());
        let anchors: Vec<NaiveDate> = habit.get(16);
        let starts: Vec<NaiveDate> = habit.get(17);
        let ends: Vec<NaiveDate> = habit.get(18);
        let source: Option<&str> = habit.get(19);
        if aggregation == "plan_completion" {
            let last_day = ends.last().and_then(|end| end.pred_opt()).context("invalid goal periods")?;
            materialize_occurrences(
                client, subject, domain, anchors[0], last_day, record_type.as_deref(), action,
            ).await?;
        }
        let mut periods = Vec::new();
        for ((period, interval_start), period_end) in anchors.into_iter().zip(starts).zip(ends) {
            let scope = Period {
                subject,
                domain,
                kind: ingest_kind.as_deref().or(record_type.as_deref()).unwrap_or_default(),
                aggregation: &aggregation,
                occurrence_plans_only: action.is_some(),
                source_id: source,
                quantity_field: quantity_field.as_deref(),
                completion_filter: completion_filter.as_ref(),
                start: interval_start,
                end: period_end,
                timezone: &timezone,
            };
            let coverage = if let Some(source) = source {
                Some(crate::ingest::coverage::complete(client,subject,domain,source,scope.kind,
                    interval_start,period_end,&timezone).await?)
            } else {
                None
            };
            let progress = scope.progress(client, &id, filter.as_ref()).await?;
            let actual = progress.actual;
            periods.push(json!({"period_start":period,"period_end_exclusive":period_end,"actual":actual,"target":target,
                "complete":(coverage != Some(false)).then_some(actual >= i64::from(target)),
                "coverage_complete":coverage,"manual_status":progress.manual_status,
                "completed_count":progress.completed_count,"planned_count":progress.planned_count}));
        }
        let mut item = json!({"recurring_action_id":id,"title":title,"record_type":record_type,"event_kind":ingest_kind,"aggregation":aggregation,"unit":if aggregation == "plan_completion" { Some("%") } else if aggregation=="event_count" {Some("events")} else {unit.as_deref()},"cadence":cadence,"target":target,"timezone":timezone,"revision":revision,"schedule":schedule,"periods":periods});
        if let Some(expression) = expression {
            item["filter"] = json!(expression);
        }
        if let Some(role) = followup_role {
            item["followup_role"] = json!(role);
        }
        if let Some(source) = source {
            item["coverage_source_id"] = json!(source);
        }
        items.push(item);
    }
    Ok(json!({"start":start,"end":end,"items":items}))
}

pub(super) async fn materialize_occurrences(
    client: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    start: NaiveDate,
    end: NaiveDate,
    record_type: Option<&str>,
    action: Option<&str>,
) -> Result<()> {
    client.execute(
        "WITH candidates AS (
            SELECT a.subject_id,a.domain_id,a.id AS action_id,rule.record_type,
                   dates.day AS occurrence_date,
                   coalesce((exception.value->>'planned_at')::timestamptz,
                     (dates.day + (a.schedule->>'local_time')::time) AT TIME ZONE a.timezone) AS planned_at,
                   coalesce(a.schedule->'payload','{}'::jsonb) AS payload
              FROM watch_tower.recurring_action a
              JOIN watch_tower.timetable_goal_rule rule
                ON (rule.id,rule.domain_id)=(a.goal_rule_id,a.domain_id)
              CROSS JOIN LATERAL (
                  SELECT generated.day::date
                  FROM generate_series(greatest(a.starts_on,$3::date)::timestamp,
                                       $4::date::timestamp,interval '1 day') generated(day)
                  UNION
                  SELECT e.day::date FROM jsonb_each(coalesce(a.schedule->'exceptions','{}'::jsonb)) e(day,value)
                  WHERE e.value->>'action'='move' AND e.day::date>=a.starts_on
                    AND ((e.value->>'planned_at')::timestamptz AT TIME ZONE a.timezone)::date
                          BETWEEN $3::date AND $4::date
              ) AS dates(day)
              CROSS JOIN LATERAL (SELECT a.schedule->'exceptions'->(dates.day::text) AS value) exception
             WHERE coalesce(exception.value->>'action','') <> 'skip'
               AND (a.subject_id,a.domain_id)=($1,$2) AND a.schedule IS NOT NULL
               AND a.deleted_at IS NULL AND rule.record_type IS NOT NULL
               AND ($5::text IS NULL OR rule.record_type=$5)
               AND ($6::text IS NULL OR a.id=$6)
               AND (NOT (a.schedule ? 'weekdays') OR EXISTS (
                   SELECT 1 FROM jsonb_array_elements_text(a.schedule->'weekdays') AS weekday(value)
                    WHERE value=(extract(isodow FROM dates.day)::int)::text
               ))
        )
        INSERT INTO watch_tower.timetable_plan
            (subject_id,domain_id,record_type,request_key,planned_at,payload,recurring_action_id,occurrence_date)
        SELECT subject_id,domain_id,record_type,'recurring:'||action_id||':'||occurrence_date::text,
               planned_at,payload,action_id,occurrence_date FROM candidates
        ON CONFLICT DO NOTHING",
        &[&subject, &domain, &start, &end, &record_type, &action],
    ).await?;
    Ok(())
}

fn parse_date(value: Option<&str>, field: &str) -> Result<NaiveDate> {
    value
        .context("missing date")?
        .parse()
        .with_context(|| format!("invalid {field} date"))
}

fn new_id() -> Result<String> {
    let mut bytes = [0_u8; 16];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| anyhow::anyhow!("could not generate habit ID"))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[cfg(test)]
mod recurring_action_tests {
    use super::*;

    #[test]
    fn schedule_requires_a_valid_local_time_and_distinct_iso_weekdays() {
        assert!(validate_schedule(&json!({
            "local_time":"07:30",
            "weekdays":[1,3,5],
            "payload":{"minutes":30}
        }))
        .is_ok());
        assert!(validate_schedule(&json!({"local_time":"25:00"})).is_err());
        assert!(validate_schedule(&json!({"local_time":"07:30","weekdays":[1,1]})).is_err());
        assert!(validate_schedule(&json!({"local_time":"07:30","unexpected":true})).is_err());
    }

    #[test]
    fn data_tools_advertise_recurring_action_links() {
        let data_tools = crate::ingest::mcp_tools();
        let write_event = data_tools
            .iter()
            .find(|tool| tool["name"] == "write_data_event")
            .unwrap();
        assert!(write_event["inputSchema"]["properties"]
            .get("plan_id")
            .is_some());
        assert!(data_tools
            .iter()
            .any(|tool| tool["name"] == "get_data_timetable"));
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn scheduled_action_generates_idempotent_plans_and_links_an_actual_record() -> Result<()>
    {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let domain = "garden";
        let kind = "watering";
        crate::ingest::register_record_type(&pool, &json!({
            "domain_id":domain,"kind":kind,"unit":"entry",
            "retention_seconds":315360000,"schema":{"type":"object"}
        })).await?;
        let subject = format!("recurring-{}", new_id()?);
        let db = pool.get().await?;
        db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES($1,'Asia/Seoul')",&[&subject]).await?;
        let created = crate::ingest::create_habit(
            &pool,
            &subject,
            &json!({
                "title":"Water the garden",
                "domain_id":domain,"record_type":kind,"aggregation":"count",
                "cadence":"weekly",
                "target_value":2,
                "timezone":"Asia/Seoul",
                "starts_on":"2026-11-30",
                "schedule":{"local_time":"07:30","weekdays":[1,3],"payload":{}}
            }),
        )
        .await?;
        assert!(created.get("habit_id").is_none());

        let range = json!({"start":"2026-11-30","end":"2026-12-02"});
        timetable_for_domain(&pool, &subject, domain, &range).await?;
        timetable_for_domain(&pool, &subject, domain, &range).await?;
        let recurring_id = created["recurring_action_id"].as_str().unwrap();
        let action_schedule: Option<Value> = db
            .query_one(
                "SELECT schedule FROM watch_tower.recurring_action WHERE subject_id=$1 AND id=$2",
                &[&subject, &recurring_id],
            )
            .await?
            .get(0);
        assert_eq!(
            action_schedule,
            Some(json!({"local_time":"07:30","weekdays":[1,3],"payload":{}}))
        );
        let plans = db
            .query(
                "SELECT id,occurrence_date FROM watch_tower.timetable_plan
                 WHERE subject_id=$1 AND recurring_action_id=$2 AND deleted_at IS NULL
                 ORDER BY occurrence_date",
                &[&subject, &recurring_id],
            )
            .await?;
        assert_eq!(plans.len(), 2, "re-reading dates must not duplicate plans");
        assert_eq!(
            plans[0].get::<_, chrono::NaiveDate>(1).to_string(),
            "2026-11-30"
        );
        let plan_id: String = plans[0].get(0);
        let actual = crate::ingest::write_record(
            &pool,
            &subject,
            "integration-test",
            &json!({"domain_id":domain,"record_type":kind,
                "operation":"create_record","request_key":"scheduled-actual",
                "occurred_at":"2026-11-30T00:00:00Z","payload":{},"plan_id":plan_id}),
        )
        .await?;
        let (linked, _) =
            crate::timetable::domain_plans::timeline(&db, &subject, domain, &Default::default(), &range).await?;
        let linked = linked
            .iter()
            .find(|plan| plan["id"] == plan_id)
            .context("generated plan missing from Timetable")?;
        assert_eq!(linked["actual_id"], actual["id"]);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database in TIMETABLE_TEST_DATABASE_URL"]
    async fn scheduled_event_action_links_mcp_events_and_replays_idempotently() -> Result<()> {
        let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let url = fixture.url().to_owned();
        let pool = crate::store::connect(&url).await?;
        let subject = format!("event-recurring-{}", new_id()?);
        let domain = format!("event-{}", new_id()?);
        let kind = "focus.session";
        crate::ingest::register_type_mcp(
            &pool,
            &json!({
                "domain_id":domain,
                "kind":kind,
                "unit":"events",
                "retention_seconds":86400,
                "schema":{"type":"object","properties":{"done":{"type":"boolean"}},"required":["done"]}
            }),
            "integration-test",
        )
        .await?;
        let date = Utc::now().date_naive();
        let db = pool.get().await?;
        db.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES($1,'UTC')",&[&subject]).await?;
        let created = crate::ingest::create_habit(
            &pool,
            &subject,
            &json!({
                "title":"Complete a focus session",
                "domain_id":domain,"kind":kind,"aggregation":"event_count",
                "cadence":"daily",
                "target_value":1,
                "timezone":"UTC",
                "starts_on":date.to_string(),
                "schedule":{"local_time":"00:00"}
            }),
        )
        .await?;
        let date_range = json!({"start":date.to_string(),"end":date.to_string()});
        timetable_for_domain(&pool, &subject, &domain, &date_range).await?;
        let recurring_id = created["recurring_action_id"].as_str().unwrap();
        let plan_id: String = db
            .query_one(
                "SELECT id FROM watch_tower.timetable_plan WHERE subject_id=$1 AND domain_id=$2
                   AND recurring_action_id=$3 AND occurrence_date=$4",
                &[&subject, &domain, &recurring_id, &date],
            )
            .await?
            .get(0);
        let event = crate::jetstream::Event {
            subject_id: subject.clone(),
            domain_id: domain.clone(),
            kind: kind.into(),
            schema_version: 1,
            source_id: "agent".into(),
            event_key: "focus-1".into(),
            occurred_at: DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
                .context("invalid fixture timestamp")?,
            payload: json!({"done":true}),
            plan_id: Some(plan_id.clone()),
        };
        timetable_for_domain(&pool, &subject, &domain, &date_range).await?;
        let generated = db.query_one(
            "SELECT actor_id,operation,snapshot->>'domain_id'
             FROM watch_tower.timetable_plan_revision
             WHERE (subject_id,domain_id,plan_id,revision)=($1,$2,$3,1)",
            &[&subject,&domain,&plan_id],
        ).await?;
        assert_eq!(generated.get::<_, &str>(0), "watch_tower:recurrence");
        assert_eq!(generated.get::<_, &str>(1), "generated");
        assert_eq!(generated.get::<_, &str>(2), domain);
        let closes = event.occurred_at + chrono::Duration::seconds(30);
        db.execute(
            "UPDATE watch_tower.timetable_plan SET payload=payload||$4 WHERE (subject_id,domain_id,id)=($1,$2,$3)",
            &[&subject,&domain,&plan_id,&json!({"response_window":{"opens_at":event.occurred_at,"closes_at":closes}})],
        ).await?;
        let mut late = event.clone();
        late.occurred_at = closes;
        let rejected = crate::jetstream::persist(&pool, &late).await
            .expect_err("event plan window excludes its closing instant");
        assert!(format!("{rejected:?}").contains("outside the plan response window"));
        crate::ingest::validate_event_plan(&**db,&event,&plan_id).await?;
        db.execute(
            "UPDATE watch_tower.timetable_plan SET payload=payload||$4 WHERE (subject_id,domain_id,id)=($1,$2,$3)",
            &[&subject,&domain,&plan_id,&json!({"response_window":{
                "opens_at":event.occurred_at+chrono::Duration::seconds(1),"closes_at":closes
            }})],
        ).await?;
        let rejected = crate::jetstream::persist(&pool,&event).await
            .expect_err("persistence must check the latest plan after admission");
        assert!(format!("{rejected:?}").contains("outside the plan response window"));
        db.execute(
            "UPDATE watch_tower.timetable_plan SET payload=payload||$4 WHERE (subject_id,domain_id,id)=($1,$2,$3)",
            &[&subject,&domain,&plan_id,&json!({"response_window":{"opens_at":event.occurred_at,"closes_at":closes}})],
        ).await?;
        crate::jetstream::persist(&pool, &event).await?;
        crate::jetstream::persist(&pool, &event).await?;
        let (plans, _) =
            crate::timetable::domain_plans::timeline(&db, &subject, &domain, &Default::default(), &date_range).await?;
        let plan = plans
            .iter()
            .find(|plan| plan["id"] == plan_id)
            .context("event plan missing")?;
        assert_eq!(plan["actual_id"], "focus-1");
        let start = Utc::now() - chrono::Duration::minutes(1);
        let end = Utc::now() + chrono::Duration::minutes(1);
        let events = crate::ingest::read_events(
            &pool,
            &subject,
            &json!({"domain_id":domain,"kind":kind,"start":start,"end":end}),
        )
        .await?;
        assert_eq!(events["events"][0]["plan_id"], plan_id);
        let attach_record = "INSERT INTO watch_tower.record
             (subject_id,domain_id,record_type,occurred_at,timetable_plan_id)
             SELECT subject_id,domain_id,record_type,$4,id FROM watch_tower.timetable_plan
             WHERE (subject_id,domain_id,id)=($1,$2,$3)";
        let competing = db.execute(attach_record, &[&subject,&domain,&plan_id,&event.occurred_at])
            .await.expect_err("a plan cannot gain a record and an event actual");
        assert!(competing.as_db_error().is_some_and(|e| e.message().contains("different kind of actual")));
        db.execute(
            "DELETE FROM watch_tower.ingest_event_key
             WHERE (subject_id,domain_id,kind,source_id,event_key)=($1,$2,$3,$4,$5)",
            &[&subject,&domain,&kind,&event.source_id,&event.event_key],
        ).await?;
        assert_eq!(db.execute(attach_record, &[&subject,&domain,&plan_id,&event.occurred_at]).await?,1);
        let concurrent_plan = "concurrent-actual-fixture";
        db.execute(
            "INSERT INTO watch_tower.timetable_plan(subject_id,domain_id,id,request_key,record_type,planned_at,payload)
             SELECT subject_id,domain_id,$4,$4,record_type,planned_at,payload FROM watch_tower.timetable_plan
             WHERE (subject_id,domain_id,id)=($1,$2,$3)",
            &[&subject,&domain,&plan_id,&concurrent_plan],
        ).await?;
        let mut concurrent_event = event.clone();
        concurrent_event.plan_id = Some(concurrent_plan.into());
        concurrent_event.event_key = "concurrent-event".into();
        let record_args: &[&(dyn tokio_postgres::types::ToSql + Sync)] =
            &[&subject,&domain,&concurrent_plan,&event.occurred_at];
        let (event_result,record_result) = tokio::join!(
            crate::jetstream::persist(&pool,&concurrent_event), db.execute(attach_record,record_args),
        );
        assert_ne!(event_result.is_ok(),record_result.is_ok(),"{event_result:?} {record_result:?}");
        let claims: i32 = db.query_one(
            "SELECT record_count+event_count FROM watch_tower.timetable_plan_actual_occupancy
             WHERE (subject_id,domain_id,plan_id)=($1,$2,$3)",
            &[&subject,&domain,&concurrent_plan],
        ).await?.get(0);
        assert_eq!(claims,1);
        Ok(())
    }
}
