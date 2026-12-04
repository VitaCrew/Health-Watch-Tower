use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use futures_util::{pin_mut, TryStreamExt};
use serde_json::Value;
use tokio_postgres::{types::ToSql, GenericClient};

use watch_tower_core::state_machine::{expression_context, CelValue, Expression};

const MAX_CANDIDATES: i64 = 10_000;

pub(super) struct Filter(Expression);

impl Filter {
    pub fn compile(expression: &str) -> Result<Self> {
        Ok(Self(Expression::data_filter(expression)?))
    }

    fn matches(&self, data: &Value) -> Result<bool> {
        let Some(context) = expression_context(data, &Value::Null, &Value::Null) else {
            return Ok(false);
        };
        Ok(matches!(
            self.0.evaluate(&context)?,
            Some(CelValue::Bool(true))
        ))
    }
}

pub(super) struct Period<'a> {
    pub subject: &'a str,
    pub domain: &'a str,
    pub kind: &'a str,
    pub aggregation: &'a str,
    pub occurrence_plans_only: bool,
    pub source_id: Option<&'a str>,
    pub quantity_field: Option<&'a str>,
    pub completion_filter: Option<&'a Value>,
    pub start: NaiveDate,
    pub end: NaiveDate,
    pub timezone: &'a str,
}

#[derive(Default)]
pub(super) struct Progress {
    pub actual: i64,
    pub manual_status: Option<String>,
    pub completed_count: Option<i64>,
    pub planned_count: Option<i64>,
}

impl Period<'_> {
    pub async fn progress(
        &self,
        client: &impl GenericClient,
        habit: &str,
        filter: Option<&Filter>,
    ) -> Result<Progress> {
        let mut progress = Progress::default();
        match self.aggregation {
            "checkin" => {
                let row = client
                    .query_one(
                        "SELECT count(*) FILTER (WHERE status='completed'),
                            (array_agg(status ORDER BY local_date DESC))[1]
                       FROM watch_tower.habit_checkin
                      WHERE (subject_id,domain_id,habit_id)=($1,$2,$3)
                        AND local_date >= $4 AND local_date < $5",
                        &[&self.subject, &self.domain, &habit, &self.start, &self.end],
                    )
                    .await?;
                progress.actual = row.get(0);
                progress.manual_status = row.get(1);
            }
            "plan_completion" => {
                let action = self.occurrence_plans_only.then_some(habit);
                let row = client
                    .query_one(
                        "SELECT count(*) FILTER (WHERE completion.state='completed'),count(*)
                       FROM watch_tower.timetable_plan p
                       JOIN watch_tower.timetable_plan_completion completion
                         ON (completion.subject_id,completion.domain_id,completion.plan_id)=
                            (p.subject_id,p.domain_id,p.id)
                      WHERE (p.subject_id,p.domain_id,p.record_type)=($1,$2,$3)
                        AND ($7::text IS NULL OR p.recurring_action_id=$7)
                        AND p.planned_at >= ($4::date::timestamp AT TIME ZONE $6)
                        AND p.planned_at < ($5::date::timestamp AT TIME ZONE $6)",
                        &[
                            &self.subject,
                            &self.domain,
                            &self.kind,
                            &self.start,
                            &self.end,
                            &self.timezone,
                            &action,
                        ],
                    )
                    .await?;
                let completed: i64 = row.get(0);
                let planned: i64 = row.get(1);
                progress.actual = (completed * 100).checked_div(planned).unwrap_or_default();
                progress.completed_count = Some(completed);
                progress.planned_count = Some(planned);
            }
            "event_count" | "event_sum" | "count" | "sum" => {
                progress.actual = self.total(client, filter).await?;
            }
            _ => anyhow::bail!("unsupported habit aggregation"),
        }
        Ok(progress)
    }

    async fn total(&self, client: &impl GenericClient, filter: Option<&Filter>) -> Result<i64> {
        let event = matches!(self.aggregation, "event_count" | "event_sum");
        let field = if matches!(self.aggregation, "sum" | "event_sum") {
            Some(
                self.quantity_field
                    .context("missing registered quantity field")?,
            )
        } else {
            None
        };
        let (input, integer_pattern) = if event {
            (
                "SELECT e.payload FROM watch_tower.retained_ingest_event e
                   WHERE (e.subject_id,e.domain_id,e.kind)=($1,$2,$3)
                     AND e.occurred_at>=($4::date::timestamp AT TIME ZONE $6)
                     AND e.occurred_at<($5::date::timestamp AT TIME ZONE $6)
                     AND ($10::text IS NULL OR (e.source_id=$10 AND EXISTS (
                        SELECT FROM watch_tower.ingest_event_key k
                        WHERE (k.subject_id,k.domain_id,k.kind,k.source_id,k.event_key)=
                              (e.subject_id,e.domain_id,e.kind,e.source_id,e.event_key)
                          AND k.authenticated_source)))",
                "^-?[0-9]{1,12}$",
            )
        } else {
            (
                "SELECT (v.record_row).payload FROM watch_tower.timeline_records($1,$2,
                      $4::date::timestamp AT TIME ZONE $6,$5::date::timestamp AT TIME ZONE $6,
                      true,NULL,$3,NULL,false) v WHERE $10::text IS NULL",
                "^[0-9]{1,12}$",
            )
        };
        let completion_filter = self.completion_filter.filter(|_| !event);
        let candidates = format!(
            "SELECT source.payload,CASE
                WHEN $7::text IS NULL THEN 1::bigint
                WHEN (source.payload->>$7) ~ $8::text THEN (source.payload->>$7)::bigint
                ELSE 0::bigint END AS contribution
             FROM ({input}) source
             WHERE $9::jsonb IS NULL OR source.payload @> $9"
        );
        let limit = MAX_CANDIDATES + 1;
        let params: [&(dyn ToSql + Sync); 11] = [
            &self.subject,
            &self.domain,
            &self.kind,
            &self.start,
            &self.end,
            &self.timezone,
            &field,
            &integer_pattern,
            &completion_filter,
            &self.source_id,
            &limit,
        ];
        let Some(filter) = filter else {
            let sql = format!(
                "SELECT coalesce(sum(contribution),0)::bigint FROM ({candidates}) eligible"
            );
            return Ok(client.query_one(&sql, &params[..10]).await?.get(0));
        };
        let sql = format!("{candidates} LIMIT $11");
        let rows = client.query_raw(&sql, params).await?;
        pin_mut!(rows);
        let mut total = 0_i64;
        let mut candidates = 0;
        while let Some(row) = rows.try_next().await? {
            candidates += 1;
            ensure!(
                candidates <= MAX_CANDIDATES,
                "habit CEL candidate limit exceeded for a period"
            );
            let data: Value = row.try_get(0)?;
            if filter.matches(&data)? {
                total += row.get::<_, i64>(1);
            }
        }
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
    async fn filtered_and_unfiltered_goal_totals_use_the_same_retained_inputs() -> Result<()> {
        let fixture =
            crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
        let pool = crate::store::connect(fixture.url()).await?;
        let db = pool.get().await?;
        db.batch_execute(r#"
            INSERT INTO watch_tower.subject(id,timezone) VALUES ('aggregation-review','UTC');
            INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema,retention)
            VALUES ('reading','aggregation','{"type":"object"}','1 hour');
            INSERT INTO watch_tower.ingest_type(domain_id,kind,schema_version,schema,unit,retention)
            VALUES ('aggregation','reading',1,'{"type":"object"}','page','1 hour');
            INSERT INTO watch_tower.record(id,subject_id,domain_id,record_type,occurred_at,payload,source)
            SELECT 'record-'||n,'aggregation-review','aggregation','reading',now()-age,payload,'fixture'
            FROM (VALUES (1,'5 minutes'::interval,'{"quantity":6,"valid":true}'::jsonb),
                         (2,'5 minutes','{"quantity":-2,"valid":true}'),
                         (3,'5 minutes','{"valid":true}'),
                         (4,'2 hours','{"quantity":100,"valid":true}')) AS data(n,age,payload);
            INSERT INTO watch_tower.ingest_event(subject_id,domain_id,kind,schema_version,source_id,event_key,occurred_at,payload)
            SELECT 'aggregation-review','aggregation','reading',1,'fixture',id,occurred_at,payload
            FROM watch_tower.record WHERE subject_id='aggregation-review';
        "#).await?;
        let date = chrono::Utc::now().date_naive();
        let filter = Filter::compile("has(data.valid)")?;
        let completion = json!({});
        for (aggregation, expected) in [
            ("count", 3),
            ("sum", 6),
            ("event_count", 3),
            ("event_sum", 4),
        ] {
            let period = Period {
                source_id: None,
                subject: "aggregation-review",
                domain: "aggregation",
                kind: "reading",
                aggregation,
                occurrence_plans_only: false,
                quantity_field: Some("quantity"),
                completion_filter: Some(&completion),
                start: date.pred_opt().unwrap(),
                end: date.succ_opt().unwrap(),
                timezone: "UTC",
            };
            assert_eq!(
                period.progress(&**db, "fixture", None).await?.actual,
                expected
            );
            assert_eq!(
                period
                    .progress(&**db, "fixture", Some(&filter))
                    .await?
                    .actual,
                expected
            );
        }
        Ok(())
    }

    #[test]
    fn evaluates_a_compound_predicate_over_json() -> Result<()> {
        let filter = Filter::compile(
            "has(data.seconds) && data.seconds >= 600 && data.tags.exists(x, x in ['book', 'paper'])",
        )?;
        assert!(filter.matches(&json!({"seconds": 600, "tags": ["book"]}))?);
        assert!(!filter.matches(&json!({"seconds": 599, "tags": ["paper"]}))?);
        assert!(!filter.matches(&json!({"tags": ["book"]}))?);
        assert!(!filter.matches(&json!({"seconds": "600", "tags": ["book"]}))?);
        Ok(())
    }

    #[test]
    fn rejects_invalid_expressions_and_limits_comprehensions() -> Result<()> {
        for invalid in ["", "data[", "1 + 2", "unknown.value", "bad_fn(data)"] {
            assert!(Filter::compile(invalid).is_err(), "{invalid}");
        }
        let nested = format!("{}true{}", "[".repeat(100), "]".repeat(100));
        assert!(Filter::compile(&nested).is_err());
        let filter = Filter::compile("data.samples.all(x, x > 0)")?;
        assert!(filter.matches(&json!({"samples": vec![1; 1001]})).is_err());
        let data: Value = serde_json::from_str(r#"{"samples":[1e1000]}"#)?;
        assert!(!filter.matches(&data)?);
        Ok(())
    }
}
