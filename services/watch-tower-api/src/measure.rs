use anyhow::{ensure, Result};
#[cfg(test)]
use anyhow::Context;
#[cfg(test)]
use chrono::{DateTime, Utc};
#[cfg(test)]
use deadpool_postgres::Pool;
use serde::Deserialize;
use serde_json::Value;
#[cfg(test)]
use serde_json::json;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Delta,
    Counter,
    Gauge,
    Interval,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    kind: Kind,
    unit: String,
    max_gap_seconds: Option<i64>,
    #[serde(default)]
    reset_to_zero: bool,
}

fn policy(value: &Value, unit: &str) -> Result<Policy> {
    let policy: Policy = serde_json::from_value(value.clone())?;
    ensure!(
        policy.unit == unit,
        "measure unit must match the registered series unit"
    );
    ensure!(
        !matches!(policy.kind, Kind::Interval) || unit == "second",
        "interval series use the second unit"
    );
    ensure!(
        matches!(policy.kind, Kind::Counter | Kind::Gauge) == policy.max_gap_seconds.is_some()
            && policy
                .max_gap_seconds
                .is_none_or(|gap| (1..=604800).contains(&gap)),
        "counter and gauge require a valid gap limit"
    );
    ensure!(
        !policy.reset_to_zero || matches!(policy.kind, Kind::Counter),
        "reset policy applies to counters"
    );
    Ok(policy)
}

pub(crate) fn validate(value: &Value, unit: &str) -> Result<()> {
    policy(value, unit).map(|_| ())
}

#[cfg(test)]
pub(crate) async fn summarize(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        summarize_with_budget(pool, subject, args),
    )
    .await
    .map_err(|_| crate::timetable::summary::BudgetExceeded)?
    .map_err(crate::timetable::summary::classify_budget_error)
}

#[cfg(test)]
async fn summarize_with_budget(pool: &Pool, subject: &str, args: &Value) -> Result<Value> {
    let field = |name: &str| {
        args[name]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 160)
            .with_context(|| format!("missing {name}"))
    };
    let domain = field("domain_id")?;
    let kind = field("kind")?;
    let source = args
        .get("source_id")
        .map(|_| field("source_id"))
        .transpose()?;
    let priority = args
        .get("source_priority")
        .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
        .transpose()?;
    ensure!(
        source.is_some() != priority.is_some(),
        "select source_id or source_priority"
    );
    let start: DateTime<Utc> = field("start")?.parse()?;
    let end: DateTime<Utc> = field("end")?.parse()?;
    ensure!(
        end > start && end - start <= chrono::Duration::days(7),
        "invalid measure interval"
    );
    let mut db = pool.get().await?;
    let tx = db
        .build_transaction()
        .read_only(true)
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .start()
        .await?;
    tx.batch_execute("SET LOCAL statement_timeout='3s'").await?;
    let row=tx.query_opt("SELECT unit,measure_policy FROM watch_tower.series_profile WHERE (domain_id,kind)=($1,$2)",&[&domain,&kind]).await?.context("unknown measure series")?;
    let options: Option<Value> = row.get(1);
    let raw = options.context("series has no registered measure policy")?;
    let policy = policy(&raw, row.get(0))?;
    if let Some(priority) = priority {
        return summarize_priority(
            &tx, subject, domain, kind, priority, start, end, &raw, &policy, args,
        )
        .await;
    }
    ensure!(
        args.get("interval_seconds").is_none(),
        "interval_seconds requires source_priority"
    );
    let source = source.context("missing source_id")?;
    let rows=tx.query(
        "SELECT occurred_at,value FROM watch_tower.series_read
         WHERE (subject_id,domain_id,kind,source_id)=($1,$2,$3,$4) AND occurred_at >= $5 AND occurred_at < $6
         ORDER BY occurred_at,sample_key LIMIT 10001",&[&subject,&domain,&kind,&source,&start,&end],
    ).await?;
    ensure!(
        rows.len() <= 10000,
        "too many samples; shorten the measure interval"
    );
    let rollup = calculate(rows.iter().map(|row| (row.get(0), row.get(1))), &policy)?;
    Ok(
        json!({"kind":kind,"source_id":source,"start":start,"end":end,"value":rollup.value(&policy),
        "policy":raw,"samples":rollup.samples,"invalid_samples":rollup.skipped,"covered_seconds":rollup.covered}),
    )
}

#[derive(Default)]
#[cfg(test)]
struct Rollup {
    sum: f64,
    covered: f64,
    samples: usize,
    skipped: usize,
}

#[cfg(test)]
impl Rollup {
    fn value(&self, policy: &Policy) -> Option<f64> {
        match policy.kind {
            Kind::Gauge => (self.covered > 0.0).then(|| self.sum / self.covered),
            Kind::Counter => (self.covered > 0.0).then_some(self.sum),
            _ => (self.samples > 0).then_some(self.sum),
        }
    }
}

#[cfg(test)]
fn calculate(
    observations: impl IntoIterator<Item = (DateTime<Utc>, Value)>,
    policy: &Policy,
) -> Result<Rollup> {
    let mut rollup = Rollup::default();
    let mut previous: Option<(DateTime<Utc>, f64)> = None;
    for (time, value) in observations {
        let number = if matches!(policy.kind, Kind::Interval) {
            value["duration_seconds"].as_f64()
        } else {
            value.as_f64()
        };
        let Some(number) =
            number.filter(|n| n.is_finite() && (matches!(policy.kind, Kind::Gauge) || *n >= 0.0))
        else {
            previous = None;
            rollup.skipped += 1;
            continue;
        };
        rollup.samples += 1;
        if matches!(policy.kind, Kind::Delta | Kind::Interval) {
            rollup.sum += number;
            continue;
        }
        if let Some((last_time, last_value)) = previous {
            let elapsed =
                (time - last_time).num_microseconds().unwrap_or_default() as f64 / 1_000_000.0;
            ensure!(
                elapsed > 0.0,
                "counter and gauge require unique observation times per source"
            );
            if elapsed <= policy.max_gap_seconds.unwrap_or_default() as f64 {
                if matches!(policy.kind, Kind::Gauge) {
                    rollup.sum += last_value * elapsed;
                    rollup.covered += elapsed;
                } else if number >= last_value {
                    rollup.sum += number - last_value;
                    rollup.covered += elapsed;
                } else if policy.reset_to_zero {
                    rollup.sum += number;
                    rollup.covered += elapsed;
                }
            }
        }
        previous = Some((time, number));
    }
    ensure!(rollup.sum.is_finite(), "measure rollup overflow");
    Ok(rollup)
}

#[cfg(test)]
async fn summarize_priority(
    tx: &tokio_postgres::Transaction<'_>,
    subject: &str,
    domain: &str,
    kind: &str,
    sources: Vec<String>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    raw: &Value,
    policy: &Policy,
    args: &Value,
) -> Result<Value> {
    use std::collections::{BTreeMap, BTreeSet};
    ensure!(
        (2..=8).contains(&sources.len())
            && sources.iter().collect::<BTreeSet<_>>().len() == sources.len()
            && sources.iter().all(|s| !s.is_empty() && s.len() <= 160),
        "source_priority must contain two to eight distinct registered sources"
    );
    let seconds = args
        .get("interval_seconds")
        .map(|value| {
            value
                .as_i64()
                .context("interval_seconds must be an integer")
        })
        .transpose()?
        .unwrap_or(3600);
    ensure!(
        (3600..=86400).contains(&seconds),
        "interval_seconds must be between 3600 and 86400"
    );
    let active: i64 = tx
        .query_one(
            "SELECT count(*) FROM watch_tower.ingest_source s
         WHERE (s.subject_id,s.domain_id)=($1,$2) AND s.source_id=ANY($3::text[])
           AND $4=ANY(s.allowed_series_kinds) AND watch_tower.ingest_source_active(s)",
            &[&subject, &domain, &sources, &kind],
        )
        .await?
        .get(0);
    ensure!(
        active == sources.len() as i64,
        "priority sources must be active for the same registered series"
    );
    let rows = tx
        .query(
            "SELECT occurred_at,value,source_id FROM watch_tower.series_read
          WHERE (subject_id,domain_id,kind)=($1,$2,$3) AND source_id=ANY($4::text[])
            AND occurred_at >= $5 AND occurred_at < $6
          ORDER BY occurred_at,sample_key LIMIT 10001",
            &[&subject, &domain, &kind, &sources, &start, &end],
        )
        .await?;
    ensure!(
        rows.len() <= 10000,
        "too many samples; shorten the measure interval"
    );
    let intervals: Vec<_> = (0..)
        .map(|index| start + chrono::Duration::seconds(index * seconds))
        .take_while(|time| *time < end)
        .collect();
    let mut bins: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for row in rows {
        let time: DateTime<Utc> = row.get(0);
        let source: String = row.get(2);
        let index = (time - start).num_seconds() / seconds;
        bins.entry((index, source))
            .or_default()
            .push((time, row.get::<_, Value>(1)));
    }
    let certified = tx.query(
        "SELECT b.n::bigint,s.id FROM unnest($5::timestamptz[]) WITH ORDINALITY b(at,n)
           CROSS JOIN unnest($4::text[]) s(id)
          WHERE EXISTS(SELECT FROM watch_tower.series_empty_window w
            WHERE (w.subject_id,w.domain_id,w.kind,w.source_id)=($1,$2,$3,s.id)
              AND w.window_start<=b.at AND w.window_end>=least($6,b.at+make_interval(secs=>$7::int)))",
        &[&subject,&domain,&kind,&sources,&intervals,&end,&(seconds as i32)],
    ).await?.into_iter().map(|row| (row.get::<_,i64>(0)-1,row.get::<_,String>(1))).collect::<BTreeSet<_>>();
    let mut windows = Vec::new();
    let mut selected_runs: Vec<(String, Vec<(DateTime<Utc>, Value)>, bool)> = Vec::new();
    for (index, at) in intervals.into_iter().enumerate() {
        let index = index as i64;
        let mut selected = None;
        let mut missing = false;
        let mut observed = false;
        for source in &sources {
            let key = (index, source.clone());
            if let Some(values) = bins.remove(&key) {
                observed = true;
                if let Some((_, entries, true)) =
                    selected_runs.last_mut().filter(|(id, _, _)| id == source)
                {
                    entries.extend(values);
                } else {
                    selected_runs.push((source.clone(), values, true));
                }
                selected = Some(source);
                break;
            }
            if !certified.contains(&key) {
                missing = true;
                break;
            }
        }
        if !observed {
            if let Some(last) = selected_runs.last_mut() {
                last.2 = false;
            }
        }
        windows.push(json!({"start":at,"end":std::cmp::min(end,at+chrono::Duration::seconds(seconds)),
            "source_id":selected,"coverage":if observed {"observed"} else if missing {"unconfirmed"} else {"complete_empty"}}));
    }
    let mut total = Rollup::default();
    for (_, values, _) in selected_runs {
        let rollup = calculate(values, policy)?;
        total.sum += rollup.sum;
        total.covered += rollup.covered;
        total.samples += rollup.samples;
        total.skipped += rollup.skipped;
    }
    ensure!(total.sum.is_finite(), "measure rollup overflow");
    Ok(
        json!({"kind":kind,"source_priority":sources,"start":start,"end":end,"value":total.value(policy),
        "policy":raw,"samples":total.samples,"invalid_samples":total.skipped,"covered_seconds":total.covered,
        "windows":windows}),
    )
}
