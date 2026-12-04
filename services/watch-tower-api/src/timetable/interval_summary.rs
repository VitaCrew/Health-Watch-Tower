use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{ensure, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use futures_util::{pin_mut, TryStreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::Instant;
use tokio_postgres::types::ToSql;
use watch_tower_core::state_machine::{expression_context, CelValue, Expression};

use super::summary::{classify_budget_error, BudgetExceeded};

const MAX_ROWS: i64 = 10_000;
const MAX_SOURCES: usize = 32;
const MAX_EVIDENCE: usize = 100;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    domain_id: String,
    record_types: Vec<String>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    sources: Option<Vec<String>>,
    filter: Option<String>,
    target_seconds: Option<u32>,
    #[serde(default)]
    include_evidence: bool,
}

pub(crate) async fn summarize(pool: &Pool, subject: &str, args: Value) -> Result<Value> {
    let deadline = Instant::now() + Duration::from_secs(5);
    tokio::time::timeout_at(deadline, query(pool, subject, args, deadline))
        .await
        .map_err(|_| BudgetExceeded)?
        .map_err(classify_budget_error)
}

async fn query(pool: &Pool, subject: &str, args: Value, deadline: Instant) -> Result<Value> {
    static QUERIES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
    let query: Query = serde_json::from_value(args)?;
    ensure!(
        query.start < query.end && query.end - query.start <= chrono::Duration::days(366),
        "select a positive time range of up to 366 days"
    );
    ensure!(
        query.start.timestamp_subsec_nanos() % 1000 == 0
            && query.end.timestamp_subsec_nanos() % 1000 == 0,
        "interval timestamp precision exceeds microseconds"
    );
    ensure!(
        valid_selection(&query.record_types, 16),
        "select one to sixteen distinct record types"
    );
    ensure!(
        query
            .sources
            .as_ref()
            .is_none_or(|sources| valid_selection(sources, MAX_SOURCES)),
        "select one to thirty-two distinct sources"
    );
    let filter = query
        .filter
        .as_deref()
        .map(Expression::data_filter)
        .transpose()?;
    let _permit = QUERIES.try_acquire().map_err(|_| crate::workload::Busy)?;
    let mut db = pool.get().await?;
    let tx = db.build_transaction().read_only(true).start().await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    let limit = MAX_ROWS + 1;
    let params: [&(dyn ToSql + Sync); 8] = [
        &subject,
        &query.domain_id,
        &query.record_types,
        &query.start,
        &query.end,
        &query.sources,
        &filter.is_some(),
        &limit,
    ];
    let rows = tx
        .query_raw(
            "SELECT id,revision,source,started_at,ended_at,CASE WHEN $7 THEN payload END
         FROM watch_tower.retained_record
         WHERE (subject_id,domain_id)=($1,$2) AND record_type=ANY($3)
           AND started_at < $5 AND ended_at > $4
           AND ($6::text[] IS NULL OR source=ANY($6))
         ORDER BY started_at,id LIMIT $8",
            params,
        )
        .await?;
    pin_mut!(rows);

    let mut by_source = BTreeMap::<String, Vec<Interval>>::new();
    let mut scanned = 0;
    let mut input_count = 0;
    let mut evidence = Vec::new();
    while let Some(row) = rows.try_next().await? {
        if Instant::now() >= deadline {
            return Err(BudgetExceeded.into());
        }
        tokio::task::consume_budget().await;
        scanned += 1;
        ensure!(
            scanned <= MAX_ROWS,
            "too many intervals; select a shorter range"
        );
        if let Some(filter) = &filter {
            let payload: Value = row.get(5);
            let Some(context) = expression_context(&payload, &Value::Null, &Value::Null) else {
                continue;
            };
            if !matches!(filter.evaluate(&context)?, Some(CelValue::Bool(true))) {
                continue;
            }
        }
        let start: DateTime<Utc> = row.get(3);
        let end: DateTime<Utc> = row.get(4);
        let start = start.max(query.start).timestamp_micros();
        let end = end.min(query.end).timestamp_micros();
        if start >= end {
            continue;
        }
        let source: String = row.get(2);
        if query.include_evidence && evidence.len() < MAX_EVIDENCE {
            evidence.push(json!({"record_id":row.get::<_, &str>(0),
                "revision":row.get::<_, i64>(1),"source":source}));
        }
        by_source.entry(source).or_default().push((start, end));
        ensure!(
            by_source.len() <= MAX_SOURCES,
            "too many sources; select sources explicitly"
        );
        input_count += 1;
    }
    let (source_seconds, total, overlap) = totals(by_source);
    if Instant::now() >= deadline {
        return Err(BudgetExceeded.into());
    }
    let mut output = json!({
        "source_seconds": source_seconds,
        "total_seconds": seconds(total),
        "overlap_seconds": seconds(overlap),
        "interval_count": input_count,
    });
    if let Some(target) = query.target_seconds {
        let target = i64::from(target) * 1_000_000;
        output["remaining_seconds"] = json!(seconds((target - total).max(0)));
    }
    if query.include_evidence {
        output["evidence"] = json!({"start": query.start,"end": query.end,
            "inputs":evidence,"truncated":input_count > evidence.len()});
    }
    Ok(output)
}

fn valid_selection(values: &[String], limit: usize) -> bool {
    (1..=limit).contains(&values.len())
        && values
            .iter()
            .all(|value| !value.is_empty() && value.len() <= 160)
        && values.iter().collect::<BTreeSet<_>>().len() == values.len()
}

type Interval = (i64, i64);

fn seconds(microseconds: i64) -> f64 {
    microseconds as f64 / 1_000_000.0
}

fn totals(by_source: BTreeMap<String, Vec<Interval>>) -> (BTreeMap<String, f64>, i64, i64) {
    let mut boundaries = Vec::new();
    let mut source_seconds = BTreeMap::new();
    for (source, mut ranges) in by_source {
        ranges.sort_unstable();
        let mut merged: Vec<Interval> = Vec::new();
        for (start, end) in ranges {
            if let Some(previous) = merged.last_mut().filter(|previous| start <= previous.1) {
                previous.1 = previous.1.max(end);
            } else {
                merged.push((start, end));
            }
        }
        let mut source_duration = 0;
        for (start, end) in merged {
            source_duration += end - start;
            boundaries.push((start, 1));
            boundaries.push((end, -1));
        }
        source_seconds.insert(source, seconds(source_duration));
    }

    boundaries.sort_unstable();
    let (mut total, mut overlap, mut active) = (0, 0, 0);
    let mut previous = boundaries.first().map_or(0, |(time, _)| *time);
    for (time, delta) in boundaries {
        if active > 0 {
            total += time - previous;
        }
        if active > 1 {
            overlap += time - previous;
        }
        active += delta;
        previous = time;
    }
    (source_seconds, total, overlap)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlap_counts_distinct_sources_and_each_instant_once() {
        let by_source = BTreeMap::from([
            (
                "a".into(),
                vec![
                    (6_000_000, 10_000_000),
                    (0, 8_000_000),
                    (10_000_000, 12_000_000),
                ],
            ),
            (
                "b".into(),
                vec![(4_000_000, 7_000_000), (6_000_000, 8_000_000)],
            ),
            (
                "c".into(),
                vec![(6_000_000, 10_500_000), (13_000_000, 14_000_000)],
            ),
        ]);
        let (sources, total, overlap) = totals(by_source);
        assert_eq!(
            sources,
            BTreeMap::from([("a".into(), 12.0), ("b".into(), 4.0), ("c".into(), 5.5)])
        );
        assert_eq!(total, 13_000_000);
        assert_eq!(overlap, 6_500_000);
        assert_eq!(totals(BTreeMap::new()), (BTreeMap::new(), 0, 0));
    }
}
