use std::collections::VecDeque;

use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use ring::{
    digest,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const MAX_SNAPSHOT_ROWS: i64 = 2000;
const MAX_OPEN_SNAPSHOTS: i64 = 64;

type Key = (DateTime<Utc>, String, String);
type Fingerprint = [u8; 32];

#[derive(Serialize, Deserialize)]
struct Cursor {
    scope: Fingerprint,
    position: Position,
}

#[derive(Serialize, Deserialize)]
enum Position {
    Key(Key),
    Snapshot(String, usize),
}

fn fingerprint(value: &impl Serialize) -> Result<Fingerprint> {
    let value = serde_json::to_vec(value)?;
    Ok(digest::digest(&digest::SHA256, &value)
        .as_ref()
        .try_into()?)
}

fn encode(scope: Fingerprint, position: Option<Position>) -> Result<Option<String>> {
    position
        .map(
            |position| Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&Cursor { scope, position })?)),
        )
        .transpose()
}

struct Row {
    key: Key,
    value: Value,
}

pub(crate) async fn read(
    pool: &Pool,
    subject: &str,
    reader: &str,
    args: &Value,
    series: bool,
) -> Result<Value> {
    crate::workload::bounded_query(|_| read_page(pool, subject, reader, args, series)).await
}

async fn read_page(
    pool: &Pool,
    subject: &str,
    reader: &str,
    args: &Value,
    series: bool,
) -> Result<Value> {
    ensure!(
        args.get("pagination").is_none_or(Value::is_string)
            && args.get("cursor").is_none_or(Value::is_string),
        "invalid pagination field"
    );
    let mode = args["pagination"].as_str().unwrap_or("cursor");
    ensure!(
        matches!(mode, "cursor" | "snapshot") && args.get("offset").is_none(),
        "choose cursor or snapshot without offset"
    );
    let domain = args["domain_id"].as_str().context("missing domain_id")?;
    let kind = args["kind"].as_str().context("missing kind")?;
    let source = if series {
        args["source_id"].as_str()
    } else {
        None
    };
    let range_limit = if series { 7 } else { 31 };
    let start: DateTime<Utc> = args["start"].as_str().context("missing start")?.parse()?;
    let end: DateTime<Utc> = args["end"].as_str().context("missing end")?.parse()?;
    ensure!(
        start < end && end - start <= chrono::Duration::days(range_limit),
        "invalid query interval"
    );
    let limit = args["limit"].as_i64().unwrap_or(100).clamp(1, 1000);
    let scope = fingerprint(&(
        subject, reader, series, domain, kind, source, start, end, mode,
    ))?;
    let position = if let Some(cursor) = args["cursor"].as_str() {
        ensure!(cursor.len() <= 4096, "invalid cursor");
        let cursor: Cursor = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(cursor)?)?;
        ensure!(cursor.scope == scope, "cursor does not match this query");
        Some(cursor.position)
    } else {
        None
    };
    let mut db = pool.get().await?;
    let allocate = mode == "snapshot" && position.is_none();
    let tx = db.build_transaction().read_only(!allocate).start().await?;
    tx.batch_execute(crate::workload::QUERY_STATEMENT_TIMEOUT).await?;
    let (items, next) = if mode == "snapshot" {
        if let Some(Position::Snapshot(id, index)) = position {
            let row = tx.query_opt(
                "SELECT row_keys FROM watch_tower.read_snapshot
                 WHERE (id,subject_id,scope)=($1,$2,$3) AND expires_at>clock_timestamp()",
                &[&id, &subject, &scope.as_slice()],
            ).await?.context("snapshot expired; start a new export")?;
            let keys: Vec<(Key, Fingerprint)> = serde_json::from_value(row.get(0))?;
            ensure!(index < keys.len(), "invalid export cursor");
            let page_end = (index + limit as usize).min(keys.len());
            let next_index = (page_end < keys.len()).then_some(page_end);
            let keys = &keys[index..page_end];
            let mut items = VecDeque::from(
                fetch(
                    &*tx,
                    subject,
                    domain,
                    Some(kind),
                    source,
                    start,
                    end,
                    series,
                    None,
                    MAX_SNAPSHOT_ROWS + 1,
                    0,
                    Some(keys),
                )
                .await?,
            );
            let mut output = Vec::with_capacity(keys.len());
            for (key, hash) in keys {
                let row = items
                    .pop_front()
                    .context("snapshot data changed; start a new export")?;
                ensure!(
                    row.key == *key && fingerprint(&row.value)? == *hash,
                    "snapshot data changed; start a new export"
                );
                output.push(row.value);
            }
            (
                output,
                next_index.map(|index| Position::Snapshot(id, index)),
            )
        } else {
            ensure!(position.is_none(), "invalid export cursor");
            let rows = fetch(
                &*tx,
                subject,
                domain,
                Some(kind),
                source,
                start,
                end,
                series,
                None,
                MAX_SNAPSHOT_ROWS + 1,
                0,
                None,
            )
            .await?;
            ensure!(
                rows.len() <= MAX_SNAPSHOT_ROWS as usize,
                "export interval is too large; choose a shorter interval"
            );
            let mut next = None;
            if rows.len() > limit as usize {
                let mut id = [0; 24];
                SystemRandom::new()
                    .fill(&mut id)
                    .map_err(|_| anyhow::anyhow!("snapshot ID unavailable"))?;
                let id = URL_SAFE_NO_PAD.encode(id);
                let keys = rows
                    .iter()
                    .map(|row| Ok((row.key.clone(), fingerprint(&row.value)?)))
                    .collect::<Result<Vec<_>>>()?;
                ensure!(
                    crate::store::lock_active_subject(&*tx, subject).await?,
                    "subject is unavailable"
                );
                tx.query_one(
                    "SELECT pg_advisory_xact_lock(hashtextextended('watch-tower-read-snapshot',0))",
                    &[],
                ).await?;
                tx.execute("DELETE FROM watch_tower.read_snapshot WHERE expires_at<=clock_timestamp()", &[])
                    .await?;
                let created = tx.execute(
                    "INSERT INTO watch_tower.read_snapshot(id,subject_id,scope,row_keys)
                     SELECT $1,$2,$3,$4
                     WHERE (SELECT count(*) FROM watch_tower.read_snapshot WHERE expires_at>clock_timestamp())<$5",
                    &[&id, &subject, &scope.as_slice(), &json!(keys), &MAX_OPEN_SNAPSHOTS],
                ).await?;
                ensure!(created == 1, "too many open exports; retry after existing exports expire");
                next = Some(Position::Snapshot(id, limit as usize));
            }
            (
                rows.into_iter()
                    .take(limit as usize)
                    .map(|row| row.value)
                    .collect(),
                next,
            )
        }
    } else {
        ensure!(
            !matches!(position, Some(Position::Snapshot(..))),
            "invalid query cursor"
        );
        let position = match position {
            Some(Position::Key(key)) => Some(key),
            _ => None,
        };
        let mut rows = fetch(
            &*tx,
            subject,
            domain,
            Some(kind),
            source,
            start,
            end,
            series,
            position.as_ref(),
            limit + 1,
            0,
            None,
        )
        .await?;
        let more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let next = if more {
            rows.last().map(|row| Position::Key(row.key.clone()))
        } else {
            None
        };
        (rows.into_iter().map(|row| row.value).collect(), next)
    };
    tx.commit().await?;
    let cursor = encode(scope, next)?;
    Ok(if series {
        json!({"kind":kind,"source_id":source,"samples":items,"next_cursor":cursor})
    } else {
        json!({"events":items,"next_cursor":cursor})
    })
}

pub(crate) async fn offset_page(
    db: &impl tokio_postgres::GenericClient,
    subject: &str,
    domain: &str,
    kind: Option<&str>,
    source: Option<&str>,
    window: watch_tower_core::series::Window,
    series: bool,
) -> Result<(Vec<Value>, bool)> {
    let rows = fetch(db,subject,domain,kind,source,window.start,window.end,series,None,
        window.limit + 1,window.offset,None).await?;
    let more = rows.len() as i64 > window.limit;
    let items = rows.into_iter().take(window.limit as usize).map(|mut row| {
        row.value["occurred_at"] = json!(row.key.0);
        row.value
    }).collect();
    Ok((items,more))
}

#[allow(clippy::too_many_arguments)]
async fn fetch(
    db: &impl tokio_postgres::GenericClient,
    subject: &str,
    domain: &str,
    kind: Option<&str>,
    source: Option<&str>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    series: bool,
    after: Option<&Key>,
    count: i64,
    offset: i64,
    selected: Option<&[(Key, Fingerprint)]>,
) -> Result<Vec<Row>> {
    let (time, origin, key) = after.map_or((None, None, None), |(time, source, key)| {
        (Some(time), Some(source), Some(key))
    });
    let (times, sources, keys) = selected.map_or((None, None, None), |selected| {
        (
            Some(selected.iter().map(|((t, _, _), _)| *t).collect::<Vec<_>>()),
            Some(selected.iter().map(|((_, s, _), _)| s).collect::<Vec<_>>()),
            Some(selected.iter().map(|((_, _, k), _)| k).collect::<Vec<_>>()),
        )
    });
    let query = if series {
        "SELECT r.occurred_at,r.source_id,r.sample_key,
             jsonb_build_object('occurred_at', r.occurred_at,'sample_key',r.sample_key,'value',r.value,
               'source_id',r.source_id,'provenance',r.provenance,'parent_record_id',r.parent_record_id)
         FROM watch_tower.series_read r
         WHERE (r.subject_id,r.domain_id)=($1,$2) AND ($3::text IS NULL OR r.kind=$3)
           AND ($4::text IS NULL OR r.source_id=$4)
           AND r.occurred_at >= $5 AND r.occurred_at < $6
           AND ($7::timestamptz IS NULL OR (r.occurred_at,r.source_id,r.sample_key)>($7,$8,$9))
           AND ($11::timestamptz[] IS NULL OR (r.occurred_at,r.source_id,r.sample_key) IN
                (SELECT * FROM unnest($11,$12::text[],$13::text[])))
         ORDER BY r.occurred_at,r.source_id,r.sample_key LIMIT $10 OFFSET $14"
    } else {
        "SELECT r.occurred_at,r.source_id,r.event_key,
             jsonb_build_object('occurred_at',r.occurred_at,'event_key',r.event_key,'payload',r.payload,'kind',r.kind,
               'schema_version',r.schema_version,'source_id',r.source_id,'plan_id',p.plan_id)
         FROM watch_tower.retained_ingest_event r LEFT JOIN watch_tower.timetable_plan_event_actual p
           ON (p.subject_id,p.domain_id,p.kind,p.source_id,p.event_key)=(r.subject_id,r.domain_id,r.kind,r.source_id,r.event_key)
         WHERE (r.subject_id,r.domain_id)=($1,$2) AND ($3::text IS NULL OR r.kind=$3)
           AND ($4::text IS NULL OR r.source_id=$4)
           AND r.occurred_at >= $5 AND r.occurred_at < $6
           AND ($7::timestamptz IS NULL OR (r.occurred_at,r.source_id,r.event_key)>($7,$8,$9))
           AND ($11::timestamptz[] IS NULL OR (r.occurred_at,r.source_id,r.event_key) IN
                (SELECT * FROM unnest($11,$12::text[],$13::text[])))
         ORDER BY r.occurred_at,r.kind,r.source_id,r.event_key LIMIT $10 OFFSET $14"
    };
    let rows = db
        .query(
            query,
            &[
                &subject, &domain, &kind, &source, &start, &end, &time, &origin, &key, &count,
                &times, &sources, &keys, &offset,
            ],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| Row {
            key: (row.get(0), row.get(1), row.get(2)),
            value: row.get(3),
        })
        .collect())
}
