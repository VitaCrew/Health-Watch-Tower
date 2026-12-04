#[cfg(test)]
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
use anyhow::{ensure, Context, Result};
#[cfg(test)]
use chrono::{DateTime, Utc};
#[cfg(test)]
use chrono_tz::Tz;
#[cfg(test)]
use deadpool_postgres::Pool;
#[cfg(test)]
use futures_util::{pin_mut, TryStreamExt};
#[cfg(test)]
use serde::{Deserialize, Serialize};
#[cfg(test)]
use serde_json::{json, Value};
#[cfg(test)]
use tokio_postgres::types::ToSql;
#[cfg(test)]
use watch_tower_core::state_machine::{expression_context, CelValue, Expression};

#[cfg(test)]
use crate::store::AccountBindings;

#[cfg(test)]
const MAX_ROWS: i64 = 10_000;

#[cfg(test)]
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Input {
    Record,
    Item,
}

#[cfg(test)]
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Sum,
    Max,
}

#[cfg(test)]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Metric {
    operation: Operation,
    expression: String,
}

#[cfg(test)]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    domain_id: String,
    record_types: Vec<String>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    input: Input,
    filter: Option<String>,
    daily_timezone: Option<String>,
    #[serde(default)]
    include_evidence: bool,
    #[serde(default)]
    metrics: BTreeMap<String, Metric>,
}

#[cfg(test)]
#[derive(Clone, Default, Serialize)]
struct MetricResult {
    value: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    record_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    item_id: Option<String>,
}

#[cfg(test)]
#[derive(Clone, Serialize)]
struct Summary<'a> {
    matched_count: usize,
    metrics: BTreeMap<&'a str, MetricResult>,
}

#[cfg(test)]
impl Summary<'_> {
    fn add(
        &mut self,
        values: &[(&str, &Operation, f64)],
        record_id: &str,
        item_id: Option<&str>,
    ) -> Result<()> {
        self.matched_count += 1;
        for &(name, operation, value) in values {
            let result = self.metrics.get_mut(name).context("unregistered metric")?;
            match operation {
                Operation::Sum => {
                    let sum = result.value.unwrap_or_default() + value;
                    ensure!(sum.is_finite(), "metric sum is out of range");
                    result.value = Some(sum);
                }
                Operation::Max if result.value.is_none_or(|maximum| value > maximum) => {
                    result.value = Some(value);
                    result.record_id = Some(record_id.to_owned());
                    result.item_id = item_id.map(str::to_owned);
                }
                Operation::Max => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) async fn summarize(
    pool: &Pool,
    subject: &str,
    bindings: &AccountBindings,
    args: Value,
) -> Result<Value> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    tokio::time::timeout_at(deadline, summarize_with_budget(pool, subject, bindings, args, deadline))
        .await.map_err(|_| BudgetExceeded)?
        .map_err(classify_budget_error)
}

pub(crate) fn classify_budget_error(error: anyhow::Error) -> anyhow::Error {
    if watch_tower_core::state_machine::is_evaluation_limit(&error)
        || crate::storage_failure::postgres_error(&error).and_then(|error| error.code())
            == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED) {
        BudgetExceeded.into()
    } else {
        error
    }
}

#[derive(Debug)]
pub(crate) struct BudgetExceeded;

impl std::fmt::Display for BudgetExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Query exceeded its execution budget; narrow the time range or expressions")
    }
}

impl std::error::Error for BudgetExceeded {}

#[cfg(test)]
async fn summarize_with_budget(
    pool: &Pool,
    subject: &str,
    bindings: &AccountBindings,
    args: Value,
    deadline: tokio::time::Instant,
) -> Result<Value> {
    static SHORT_SUMMARIES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
    static EXTENDED_SUMMARIES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
    let query: Query = serde_json::from_value(args)?;
    ensure!(query.start < query.end, "start must precede end");
    let short = query.end - query.start <= chrono::Duration::days(1)
        && query.record_types.len() == 1 && query.metrics.len() <= 2
        && query.daily_timezone.is_none() && matches!(query.input, Input::Record);
    let lane = if short { &SHORT_SUMMARIES } else { &EXTENDED_SUMMARIES };
    let _permit = lane.try_acquire().map_err(|_| crate::workload::Busy)?;
    ensure!(
        (1..=16).contains(&query.record_types.len())
            && query
                .record_types
                .iter()
                .all(|kind| !kind.is_empty() && kind.len() <= 160)
            && query.record_types.iter().collect::<BTreeSet<_>>().len() == query.record_types.len(),
        "select one to sixteen distinct record types"
    );
    let daily_timezone = query
        .daily_timezone
        .as_deref()
        .map(str::parse::<Tz>)
        .transpose()
        .context("invalid IANA time zone")?;
    ensure!(
        query.daily_timezone.is_none() || query.end - query.start <= chrono::Duration::days(366),
        "daily summaries support ranges up to 366 days"
    );
    ensure!(
        query.metrics.len() <= 8,
        "at most eight metrics are supported"
    );
    let filter = query
        .filter
        .as_deref()
        .map(Expression::data_filter)
        .transpose()?;
    let metrics = query
        .metrics
        .iter()
        .map(|(name, metric)| {
            ensure!(
                (1..=64).contains(&name.len())
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'),
                "metric names must contain only letters, numbers or underscores"
            );
            Ok((
                name.as_str(),
                &metric.operation,
                Expression::data_value(&metric.expression)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let use_items = matches!(query.input, Input::Item);
    let bindings = serde_json::to_value(bindings)?;
    let mut db = pool.get().await?;
    let tx = db.build_transaction().read_only(true).start().await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    let limit = MAX_ROWS + 1;
    let params: [&(dyn ToSql + Sync); 9] = [
        &subject,
        &query.domain_id,
        &query.start,
        &query.end,
        &query.record_types,
        &use_items,
        &bindings,
        &limit,
        &query.include_evidence,
    ];
    let rows = tx.query_raw(
        "SELECT r.id,i.id,r.occurred_at,CASE WHEN $6 THEN i.payload ELSE r.payload END,
                r.revision,h.contract_version,
                CASE WHEN $9 THEN v.reviewed_duplicates END
         FROM unnest($5::text[]) AS selected(kind)
         CROSS JOIN LATERAL watch_tower.timeline_records(
             $1,$2,$3,$4,true,NULL,selected.kind,NULL,$9) v
         CROSS JOIN LATERAL (SELECT (v.record_row).*) r
         JOIN watch_tower.timetable_record_type t ON (t.domain_id,t.id)=(r.domain_id,r.record_type)
         LEFT JOIN watch_tower.record_revision h
            ON (h.subject_id,h.domain_id,h.record_id,h.revision)=(r.subject_id,r.domain_id,r.id,r.revision)
         LEFT JOIN watch_tower.timetable_record_item i ON $6 AND
              (i.subject_id,i.domain_id,i.record_id)=(r.subject_id,r.domain_id,r.id)
              AND i.deleted_at IS NULL
         WHERE NOT $6 OR (i.id IS NOT NULL AND (
               t.record_change_policy->>'owner_field' IS NULL
               OR coalesce(r.payload->>(t.record_change_policy->>'owner_field'),r.subject_id)
                  =coalesce($7::jsonb->>(t.record_change_policy->>'owner_binding_type'),r.subject_id)))
         ORDER BY r.occurred_at,r.id,i.position LIMIT $8",
        params,
    ).await?;
    pin_mut!(rows);
    let empty = Summary {
        matched_count: 0,
        metrics: metrics
            .iter()
            .map(|(name, _, _)| (*name, MetricResult::default()))
            .collect(),
    };
    let mut total = empty.clone();
    let mut days = BTreeMap::new();
    let mut values = Vec::with_capacity(metrics.len());
    let mut scanned = 0;
    let mut evidence = Vec::new();
    while let Some(row) = rows.try_next().await? {
        if tokio::time::Instant::now() >= deadline {
            return Err(BudgetExceeded.into());
        }
        tokio::task::consume_budget().await;
        scanned += 1;
        ensure!(scanned <= MAX_ROWS, "too many rows; select a shorter range");
        let payload: Value = row.get(3);
        let Some(context) = expression_context(&payload, &Value::Null, &Value::Null) else {
            continue;
        };
        if let Some(filter) = &filter {
            if !matches!(filter.evaluate(&context)?, Some(CelValue::Bool(true))) {
                continue;
            }
        }
        values.clear();
        for (name, operation, expression) in &metrics {
            let value = match expression.evaluate(&context)? {
                Some(CelValue::Int(value)) => value as f64,
                Some(CelValue::UInt(value)) => value as f64,
                Some(CelValue::Float(value)) if value.is_finite() => value,
                _ => continue,
            };
            values.push((*name, *operation, value));
        }
        let record_id: &str = row.get(0);
        let item_id: Option<&str> = row.get(1);
        total.add(&values, record_id, item_id)?;
        if query.include_evidence && evidence.len()<100 {
            evidence.push(json!({"record_id":record_id,"item_id":item_id,
                "revision":row.get::<_,i64>(4),"contract_version":row.get::<_,Option<i64>>(5),
                "reviewed_duplicates":row.get::<_,Option<Value>>(6)}));
        }
        if let Some(zone) = daily_timezone {
            let occurred: DateTime<Utc> = row.get(2);
            let date = occurred.with_timezone(&zone).date_naive();
            days.entry(date)
                .or_insert_with(|| empty.clone())
                .add(&values, record_id, item_id)?;
        }
    }
    if tokio::time::Instant::now() >= deadline {
        return Err(BudgetExceeded.into());
    }
    let mut result = json!({"total":total,"days":days});
    if query.include_evidence {
        result["evidence"] = json!({"start":query.start,"end":query.end,"evaluated_at":Utc::now(),
            "daily_timezone":query.daily_timezone,"filter":query.filter,
            "truncated":total.matched_count>evidence.len(),"inputs":evidence});
    }
    Ok(result)
}
