use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::Transaction;

use super::{ensure_identifier, internal, source_token_hash, StateData};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Window {
    kind: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    event_keys: Vec<String>,
}

pub(super) async fn report(
    State(state): State<StateData>,
    headers: HeaderMap,
    Json(window): Json<Window>,
) -> Result<Json<Value>, (StatusCode, String)> {
    ensure_identifier(&window.kind, "kind")?;
    if window.end <= window.start
        || window.end > Utc::now()
        || window.end - window.start > Duration::days(31)
        || window.event_keys.len() > 500
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid completed source window".into(),
        ));
    }
    for key in &window.event_keys {
        ensure_identifier(key, "event_key")?;
    }
    let hash = source_token_hash(&headers)?;
    let mut db = state.pool.get().await.map_err(internal)?;
    let tx = db.transaction().await.map_err(internal)?;
    let scope = tx
        .query_opt(
            "SELECT subject_id,domain_id,source_id,$2=ANY(allowed_kinds)
         FROM watch_tower.lock_ingest_source($1)",
            &[&hash, &window.kind],
        )
        .await
        .map_err(internal)?
        .ok_or((StatusCode::UNAUTHORIZED, "invalid source token".into()))?;
    if !scope.get::<_, bool>(3) {
        return Err((
            StatusCode::FORBIDDEN,
            "source cannot report this event type".into(),
        ));
    }
    let subject: &str = scope.get(0);
    let domain: &str = scope.get(1);
    let source: &str = scope.get(2);
    let ready: bool = tx.query_one(
        "SELECT NOT EXISTS (
            SELECT FROM unnest($7::text[]) AS expected(event_key)
            WHERE NOT EXISTS (
                SELECT FROM watch_tower.ingest_event_key k
                WHERE (k.subject_id,k.domain_id,k.source_id,k.kind,k.event_key)=($1,$2,$3,$4,expected.event_key)
                  AND k.occurred_at >= $5 AND k.occurred_at < $6 AND k.authenticated_source AND k.persisted))
          AND NOT EXISTS (
            SELECT FROM watch_tower.ingest_event_key k
            WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=($1,$2,$3,$4)
              AND k.occurred_at >= $5 AND k.occurred_at < $6 AND k.authenticated_source AND NOT k.persisted)",
        &[&subject,&domain,&source,&window.kind,&window.start,&window.end,&window.event_keys],
    ).await.map_err(internal)?.get(0);
    if !ready {
        return Err((
            StatusCode::CONFLICT,
            "event storage has not completed for this window".into(),
        ));
    }
    tx.execute(
        "INSERT INTO watch_tower.source_sync_window
           (subject_id,domain_id,source_id,kind,window_start,window_end)
         VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
        &[
            &subject,
            &domain,
            &source,
            &window.kind,
            &window.start,
            &window.end,
        ],
    )
    .await
    .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(Json(
        json!({"status":"complete","start":window.start,"end":window.end}),
    ))
}

#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum SyncRun {
    Start {
        run_id: String,
        kind: String,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    },
    Page {
        run_id: String,
        page: i32,
        event_keys: Vec<String>,
    },
    Finalize {
        run_id: String,
        page_count: i32,
        upstream_exhausted: bool,
    },
    Status {
        run_id: String,
    },
}

type HttpError = (StatusCode, String);

fn bad_sync(message: &str) -> HttpError {
    (StatusCode::BAD_REQUEST, message.into())
}

fn sync_conflict(message: &str) -> HttpError {
    (StatusCode::CONFLICT, message.into())
}

pub(super) async fn sync_run(
    State(state): State<StateData>,
    headers: HeaderMap,
    Json(request): Json<SyncRun>,
) -> Result<Json<Value>, HttpError> {
    let run_id = match &request {
        SyncRun::Start { run_id, .. }
        | SyncRun::Page { run_id, .. }
        | SyncRun::Finalize { run_id, .. }
        | SyncRun::Status { run_id } => run_id,
    };
    ensure_identifier(run_id, "run_id")?;
    let hash = source_token_hash(&headers)?;
    let mut db = state.pool.get().await.map_err(internal)?;
    let tx = db.transaction().await.map_err(internal)?;
    let scope = tx.query_opt(
        "SELECT subject_id,domain_id,source_id,allowed_kinds FROM watch_tower.lock_ingest_source($1)", &[&hash],
    ).await.map_err(internal)?.ok_or((StatusCode::UNAUTHORIZED, "invalid source token".into()))?;
    let (subject, domain, source): (&str, &str, &str) = (scope.get(0), scope.get(1), scope.get(2));
    let allowed: Vec<String> = scope.get(3);
    let key: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[&subject, &domain, &source, run_id];
    if let SyncRun::Start {
        kind, start, end, ..
    } = &request
    {
        ensure_identifier(kind, "kind")?;
        if end <= start || *end > Utc::now() || *end - *start > Duration::days(31) {
            return Err(bad_sync("invalid source window"));
        }
        if !allowed.contains(kind) {
            return Err((
                StatusCode::FORBIDDEN,
                "source cannot report this event type".into(),
            ));
        }
        tx.execute("DELETE FROM watch_tower.source_sync_run WHERE (subject_id,domain_id,source_id)=($1,$2,$3) AND expires_at<=now()", &[&subject,&domain,&source]).await.map_err(internal)?;
        let count: i64 = tx.query_one(
            "SELECT count(*) FROM watch_tower.source_sync_run WHERE (subject_id,domain_id,source_id)=($1,$2,$3) AND run_id<>$4",
            key,
        ).await.map_err(internal)?.get(0);
        if count >= 1000 {
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                "source sync run limit reached".into(),
            ));
        }
        tx.execute(
            "INSERT INTO watch_tower.source_sync_run(subject_id,domain_id,source_id,run_id,kind,window_start,window_end,expires_at)
             VALUES($1,$2,$3,$4,$5,$6,$7,now()+interval '24 hours') ON CONFLICT DO NOTHING",
            &[&subject,&domain,&source,run_id,kind,start,end],
        ).await.map_err(internal)?;
    }
    let run = tx.query_opt(
        "SELECT kind,window_start,window_end,completed_pages FROM watch_tower.source_sync_run
         WHERE (subject_id,domain_id,source_id,run_id)=($1,$2,$3,$4) AND expires_at>now() FOR UPDATE",
        key,
    ).await.map_err(internal)?.ok_or((StatusCode::NOT_FOUND,"source sync run not found or expired".into()))?;
    let kind: &str = run.get(0);
    let start: DateTime<Utc> = run.get(1);
    let end: DateTime<Utc> = run.get(2);
    let completed: Option<i32> = run.get(3);
    if !allowed.iter().any(|value| value == kind) {
        return Err((
            StatusCode::FORBIDDEN,
            "source cannot report this event type".into(),
        ));
    }
    let output = match &request {
        SyncRun::Start {
            kind: requested_kind,
            start: requested_start,
            end: requested_end,
            ..
        } => {
            if (
                requested_kind.as_str(),
                requested_start.timestamp_micros(),
                requested_end.timestamp_micros(),
            ) != (kind, start.timestamp_micros(), end.timestamp_micros())
            {
                return Err(sync_conflict(
                    "source sync run already has a different scope",
                ));
            }
            json!({"status":if completed.is_some() {"complete"} else {"open"},"run_id":run_id,"start":start,"end":end})
        }
        SyncRun::Status { .. } => {
            let received: i64 = tx.query_one(
                "SELECT count(*) FROM watch_tower.source_sync_page WHERE (subject_id,domain_id,source_id,run_id)=($1,$2,$3,$4)",key,
            ).await.map_err(internal)?.get(0);
            json!({"status":if completed.is_some() {"complete"} else {"open"},"run_id":run_id,"received_pages":received})
        }
        SyncRun::Page {
            page, event_keys, ..
        } => {
            if !(1..=1000).contains(page) || event_keys.is_empty() || event_keys.len() > 500 {
                return Err(bad_sync("invalid source sync page"));
            }
            let mut keys = event_keys.clone();
            keys.sort_unstable();
            keys.dedup();
            if keys.len() != event_keys.len() {
                return Err(bad_sync("duplicate event key within a page"));
            }
            for event_key in &keys {
                ensure_identifier(event_key, "event_key")?;
            }
            let existing = tx
                .query_opt(
                    "SELECT event_keys FROM watch_tower.source_sync_page
                 WHERE (subject_id,domain_id,source_id,run_id,page_no)=($1,$2,$3,$4,$5)",
                    &[&subject, &domain, &source, run_id, page],
                )
                .await
                .map_err(internal)?;
            let replayed = existing.is_some();
            if let Some(existing) = existing {
                if existing.get::<_, Vec<String>>(0) != keys {
                    return Err(sync_conflict(
                        "source sync page already has different content",
                    ));
                }
            } else {
                if completed.is_some() {
                    return Err(sync_conflict("source sync run is complete"));
                }
                let stored: bool = tx.query_one(
                    "SELECT count(*)=cardinality($7::text[]) FROM watch_tower.ingest_event_key
                     WHERE (subject_id,domain_id,source_id,kind)=($1,$2,$3,$4) AND occurred_at >= $5
                       AND occurred_at < $6 AND event_key=ANY($7) AND authenticated_source AND persisted",
                    &[&subject,&domain,&source,&kind,&start,&end,&keys],
                ).await.map_err(internal)?.get(0);
                if !stored {
                    return Err(sync_conflict(
                        "event storage has not completed for this page",
                    ));
                }
                tx.execute(
                    "INSERT INTO watch_tower.source_sync_page(subject_id,domain_id,source_id,run_id,page_no,event_keys)
                     VALUES($1,$2,$3,$4,$5,$6)",
                    &[&subject,&domain,&source,run_id,page,&keys],
                ).await.map_err(internal)?;
            }
            json!({"status":"stored","run_id":run_id,"page":page,"event_count":keys.len(),"replayed":replayed})
        }
        SyncRun::Finalize {
            page_count,
            upstream_exhausted,
            ..
        } => {
            if !(0..=1000).contains(page_count) || !upstream_exhausted {
                return Err(bad_sync(
                    "finalization requires an exhausted upstream and a valid page count",
                ));
            }
            if let Some(previous) = completed {
                if previous != *page_count {
                    return Err(sync_conflict(
                        "source sync run already has a different page count",
                    ));
                }
            } else {
                let ready: bool = tx.query_one(
                    "WITH pages AS MATERIALIZED (
                        SELECT page_no,event_keys FROM watch_tower.source_sync_page
                        WHERE (subject_id,domain_id,source_id,run_id)=($1,$2,$3,$4)
                    ), expected AS (SELECT unnest(event_keys) AS key FROM pages)
                    SELECT (SELECT count(*)=$8::integer AND coalesce(max(page_no),0)=$8::integer FROM pages)
                      AND (SELECT count(*)=count(DISTINCT key) FROM expected)
                      AND NOT EXISTS (SELECT FROM expected e WHERE NOT EXISTS (
                          SELECT FROM watch_tower.ingest_event_key k
                          WHERE (k.subject_id,k.domain_id,k.source_id,k.kind,k.event_key)=($1,$2,$3,$5,e.key)
                            AND k.occurred_at >= $6 AND k.occurred_at < $7 AND k.authenticated_source AND k.persisted))
                      AND NOT EXISTS (SELECT FROM watch_tower.ingest_event_key k
                          WHERE (k.subject_id,k.domain_id,k.source_id,k.kind)=($1,$2,$3,$5)
                            AND k.occurred_at >= $6 AND k.occurred_at < $7 AND k.authenticated_source AND NOT k.persisted)",
                    &[&subject,&domain,&source,run_id,&kind,&start,&end,page_count],
                ).await.map_err(internal)?.get(0);
                if !ready {
                    return Err(sync_conflict(
                        "missing, duplicate or uncommitted sync pages",
                    ));
                }
                tx.execute(
                    "INSERT INTO watch_tower.source_sync_window(subject_id,domain_id,source_id,kind,window_start,window_end)
                     VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
                    &[&subject,&domain,&source,&kind,&start,&end],
                ).await.map_err(internal)?;
                tx.execute(
                    "UPDATE watch_tower.source_sync_run SET completed_pages=$5 WHERE (subject_id,domain_id,source_id,run_id)=($1,$2,$3,$4)",
                    &[&subject,&domain,&source,run_id,page_count],
                ).await.map_err(internal)?;
            }
            json!({"status":"complete","run_id":run_id,"start":start,"end":end,"page_count":page_count})
        }
    };
    tx.commit().await.map_err(internal)?;
    Ok(Json(output))
}

pub(crate) async fn complete(
    tx: &Transaction<'_>,
    subject: &str,
    domain: &str,
    source: &str,
    kind: &str,
    start: NaiveDate,
    end: NaiveDate,
    timezone: &str,
) -> anyhow::Result<bool> {
    Ok(tx
        .query_one(
            "SELECT watch_tower.event_coverage_complete($1,$2,$3,$4,$5,$6,$7)",
            &[&subject, &domain, &source, &kind, &start, &end, &timezone],
        )
        .await?
        .get(0))
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn coverage_requires_committed_receipts_and_distinguishes_an_empty_window(
) -> anyhow::Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let token = "coverage-fixture-source-token-0cd0";
    let hash = ring::digest::digest(&ring::digest::SHA256, token.as_bytes());
    let subject = "coverage-subject";
    let domain = "study";
    let kind = "study.minute";
    let db = pool.get().await?;
    db.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ('coverage-subject','UTC');
        INSERT INTO watch_tower.ingest_type(domain_id,kind,schema_version,schema,unit,retention)
        VALUES ('study','study.minute',1,'{}','minute',interval '30 days');",
    )
    .await?;
    db.execute("INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds)
        VALUES ($1,'coverage-subject','study','device',ARRAY['study.minute'])",&[&hash.as_ref()]).await?;
    let end = Utc::now().date_naive();
    let start = end.pred_opt().unwrap();
    let at = |date: NaiveDate| date.and_hms_opt(0, 0, 0).unwrap().and_utc();
    let habit = crate::ingest::create_habit(&pool, subject, &json!({
        "domain_id":domain,"kind":kind,"coverage_source_id":"device","aggregation":"event_count",
        "title":"Study","cadence":"daily","target_value":1,"timezone":"UTC","starts_on":start
    })).await?;
    let evaluate = |pool: deadpool_postgres::Pool, id: Value| async move {
        let mut db = pool.get().await?;
        let tx = db.transaction().await?;
        let value = crate::timetable::goal_followups::Evaluation {
            subject,
            domain,
            consent_client: "fixture",
            consent_version: 1,
            read_grant: None,
            write_grant: None,
        }
        .run(&tx, &json!({"recurring_action_id":id,"period_start":start}))
        .await?;
        tx.commit().await?;
        Ok::<_, anyhow::Error>(value)
    };
    let id = habit["recurring_action_id"].clone();
    assert_eq!(
        evaluate(pool.clone(), id.clone()).await?["status"],
        "insufficient_data"
    );
    let route = super::router(pool.clone(), "unused-admin".into(), false);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!(
        "http://{}/ingest/v1/source/coverage",
        listener.local_addr()?
    );
    let server = tokio::spawn(async move { axum::serve(listener, route).await });
    let http = reqwest::Client::new();
    let report = |keys: Value| {
        http.post(&url).bearer_auth(token).json(&json!({
            "kind":kind,"start":at(start),"end":at(end),"event_keys":keys
        }))
    };
    assert_eq!(
        report(json!(["partial"])).send().await?.status(),
        StatusCode::CONFLICT
    );
    db.execute("INSERT INTO watch_tower.ingest_event_key
        (subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload_hash,persisted,authenticated_source)
        VALUES ($1,$2,$3,'device','partial',1,$4,decode('00','hex'),false,true)",
        &[&subject,&domain,&kind,&at(start)]).await?;
    assert_eq!(
        report(json!([])).send().await?.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        evaluate(pool.clone(), id.clone()).await?["status"],
        "insufficient_data"
    );
    db.execute(
        "DELETE FROM watch_tower.ingest_event_key WHERE subject_id=$1",
        &[&subject],
    )
    .await?;
    assert_eq!(report(json!([])).send().await?.status(), StatusCode::OK);
    let finished = evaluate(pool.clone(), id.clone()).await?;
    assert_eq!(finished["status"], "missed");
    assert_eq!(finished["actual"], 0);
    db.execute(
        "UPDATE watch_tower.ingest_source SET enabled=false WHERE subject_id=$1",
        &[&subject],
    )
    .await?;
    assert_eq!(
        evaluate(pool.clone(), id).await?["status"],
        "insufficient_data"
    );
    server.abort();
    Ok(())
}
