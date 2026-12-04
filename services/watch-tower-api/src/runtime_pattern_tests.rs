use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

async fn subject(pool: &Pool, id: &str) -> Result<()> {
    pool.get()
        .await?
        .execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
            &[&id],
        )
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn occurrence_exception_keeps_identity_and_actual_links() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let subject_id = "exception-subject";
    let domain = "exception-domain";
    subject(&pool, subject_id).await?;
    crate::ingest::register_record_type(
        &pool,
        &json!({
            "domain_id":domain,"kind":"activity","unit":"entry","retention_seconds":31536000,
            "schema":{"type":"object"}
        }),
    )
    .await?;
    let day = Utc::now().date_naive() - Duration::days(7);
    let end = day + Duration::days(1);
    let moved_at = end.and_hms_opt(9, 30, 0).unwrap().and_utc();
    let created = crate::ingest::create_habit(&pool,subject_id,&json!({
        "domain_id":domain,"record_type":"activity","aggregation":"plan_completion","title":"Practice",
        "cadence":"daily","target_value":100,"timezone":"UTC","starts_on":day,
        "schedule":{"local_time":"07:00","exceptions":{(end.to_string()):{"action":"skip"}}}
    })).await?;
    let action = created["recurring_action_id"]
        .as_str()
        .context("action ID")?;
    let query = json!({"start":day,"end":end});
    let bindings = crate::store::AccountBindings::new();
    let timeline =
        || crate::timetable::domain_records::timeline(&pool, subject_id, domain, &bindings, &query);
    let before = timeline().await?;
    let plan = before["plans"][0]["id"].as_str().context("plan ID")?;
    assert_eq!(before["plans"].as_array().unwrap().len(), 1);
    let change = |revision, exception| {
        json!({"operation":"set_occurrence_exception",
        "domain_id":domain,"recurring_action_id":action,"occurrence_date":day,
        "expected_revision":revision,"exception":exception})
    };
    crate::timetable::goals::change(
        &pool,
        subject_id,
        domain,
        "review",
        &change(1, json!({"action":"skip"})),
    )
    .await?;
    let after_skip = timeline().await?;
    assert!(
        after_skip["plans"].as_array().unwrap().is_empty(),
        "{after_skip}"
    );
    assert_eq!(after_skip["habits"][0]["periods"][0]["planned_count"], 0);
    crate::timetable::goals::change(
        &pool,
        subject_id,
        domain,
        "review",
        &change(2, json!({"action":"move","planned_at":moved_at})),
    )
    .await?;
    let after_move = timeline().await?;
    assert_eq!(after_move["plans"][0]["id"], plan, "{after_move}");
    assert_eq!(after_move["habits"][0]["periods"][0]["planned_count"], 0);
    assert_eq!(after_move["habits"][0]["periods"][1]["planned_count"], 1);
    assert_eq!(
        after_move["plans"][0]["planned_at"]
            .as_str()
            .unwrap()
            .parse::<chrono::DateTime<Utc>>()?,
        moved_at
    );
    let record = crate::ingest::write_record(&pool,subject_id,"review",&json!({
        "domain_id":domain,"record_type":"activity","operation":"create_record","request_key":"actual",
        "occurred_at":moved_at,"payload":{},"plan_id":plan,
    })).await?;
    assert!(crate::timetable::goals::change(
        &pool,
        subject_id,
        domain,
        "review",
        &change(3, json!({"action":"skip"}))
    )
    .await
    .is_err());
    let completed = timeline().await?;
    assert_eq!(completed["plans"][0]["actual_id"], record["id"]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn priority_and_rotation_use_real_source_ingest() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let subject_id = "priority-subject";
    let domain = "priority-domain";
    let kind = "count";
    let admin = "runtime-pattern-fixture-control-administrator";
    subject(&pool, subject_id).await?;
    crate::series::register(
        &pool,
        &json!({
            "domain_id":domain,"kind":kind,"unit":"count","retention_seconds":86400,
            "schema":{"type":"integer"}
        }),
    )
    .await?;
    let mut release = json!({"manifest":{"domain_id":domain,"version":"v1","actor":"operator",
        "measures":[{"kind":kind,"policy":{"kind":"counter","unit":"count","max_gap_seconds":7200}}]}});
    let checked =
        crate::domain_release::run(fixture.url(), &serde_json::to_vec(&release)?, false).await?;
    release["candidate_digest"] = checked["candidate_digest"].clone();
    crate::domain_release::run(fixture.url(), &serde_json::to_vec(&release)?, true).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let root = format!("http://{}/ingest/v1", listener.local_addr()?);
    let router = crate::ingest::router(pool.clone(), admin.into(), false);
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let http = reqwest::Client::new();
    let register = |source: &str| {
        http.post(format!("{root}/sources")).bearer_auth(admin).json(&json!({
        "subject_id":subject_id,"domain_id":domain,"source_id":source,"allowed_series_kinds":[kind]
    }))
    };
    let primary: Value = register("primary")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let fallback: Value = register("backup")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let old = primary["token"].as_str().unwrap();
    let backup = fallback["token"].as_str().unwrap();
    let write = |token: &str, name: &str, samples: Value| {
        http.post(format!("{root}/series"))
            .bearer_auth(token)
            .json(&json!({"kind":kind,"request_key":name,"samples":samples}))
    };
    let start = chrono::DateTime::from_timestamp_micros(
        (Utc::now() - Duration::hours(4)).timestamp_micros(),
    )
    .unwrap();
    let split = start + Duration::hours(1);
    let end = split + Duration::hours(1);
    let sample = |minutes, key, value| {
        json!({"occurred_at":start+Duration::minutes(minutes),
        "sample_key":key,"value":value})
    };
    write(
        old,
        "old-data",
        json!([sample(4, "a", 100), sample(20, "b", 104)]),
    )
    .send()
    .await?
    .error_for_status()?;
    write(
        backup,
        "fallback-data",
        json!([
            sample(4, "c", 20),
            sample(20, "d", 500),
            sample(65, "e", 1000),
            sample(74, "f", 1007)
        ]),
    )
    .send()
    .await?
    .error_for_status()?;
    let args = json!({"domain_id":domain,"kind":kind,"source_priority":["primary","backup"],
        "start":start,"end":end,"interval_seconds":3600});
    let provisional = crate::measure::summarize(&pool, subject_id, &args).await?;
    assert_eq!(provisional["value"].as_f64(), Some(4.0), "{provisional}");
    assert_eq!(provisional["windows"][1]["coverage"], "unconfirmed");
    http.post(format!("{root}/source/series-empty-window"))
        .bearer_auth(old)
        .json(&json!({"kind":kind,"start":split,"end":end}))
        .send()
        .await?
        .error_for_status()?;
    let confirmed = crate::measure::summarize(&pool, subject_id, &args).await?;
    assert_eq!(confirmed["value"].as_f64(), Some(11.0), "{confirmed}");
    assert_eq!(confirmed["windows"][0]["source_id"], "primary");
    assert_eq!(confirmed["windows"][1]["source_id"], "backup");

    let next = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
    let rotate = |operation: &str| {
        http.post(format!("{root}/sources/primary/rotation"))
            .bearer_auth(admin)
            .json(
                &json!({"subject_id":subject_id,"domain_id":domain,"next_token":next,
            "operation":operation,"overlap_seconds":60}),
            )
    };
    let stage: Value = rotate("stage")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let repeat: Value = rotate("stage")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(stage, repeat);
    let scope = |token: &str| http.get(format!("{root}/source")).bearer_auth(token);
    assert!(scope(old).send().await?.status().is_success());
    assert!(scope(next).send().await?.status().is_success());
    assert_eq!(rotate("finalize").send().await?.status(), 409);
    write(
        next,
        "old-data",
        json!([sample(4, "a", 100), sample(20, "b", 104)]),
    )
    .send()
    .await?
    .error_for_status()?;
    assert_eq!(rotate("finalize").send().await?.status(), 409);
    write(next, "new-data", json!([sample(25, "next", 110)]))
        .send()
        .await?
        .error_for_status()?;
    rotate("finalize").send().await?.error_for_status()?;
    rotate("finalize").send().await?.error_for_status()?;
    assert_eq!(scope(old).send().await?.status(), 401);
    assert!(scope(next).send().await?.status().is_success());
    http.post(format!("{root}/sources/primary/revoke"))
        .bearer_auth(admin)
        .json(&json!({
            "subject_id":subject_id,"domain_id":domain
        }))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(scope(next).send().await?.status(), 401);

    let renewed: Value = register("primary")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let current = renewed["token"].as_str().unwrap();
    let generated =
        base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, [5u8; 32]);
    let pending = |operation: &str| {
        http.post(format!("{root}/sources/primary/rotation"))
            .bearer_auth(admin)
            .json(
                &json!({"subject_id":subject_id,"domain_id":domain,"next_token":generated,
            "operation":operation,"overlap_seconds":60}),
            )
    };
    pending("stage").send().await?.error_for_status()?;
    pool.get().await?.execute("UPDATE watch_tower.ingest_source SET rotation_expires_at=clock_timestamp()-interval '1 second'
        WHERE (subject_id,domain_id,source_id)=($1,$2,'primary')",&[&subject_id,&domain]).await?;
    assert_eq!(scope(&generated).send().await?.status(), 401);
    assert!(scope(current).send().await?.status().is_success());
    assert_eq!(pending("finalize").send().await?.status(), 409);
    server.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn summary_budget_releases_database_and_returns_no_partial_result() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    subject(&pool, "budget-subject").await?;
    let mut client = pool.get().await?;
    let blocker = client.transaction().await?;
    blocker
        .batch_execute("LOCK TABLE watch_tower.record IN ACCESS EXCLUSIVE MODE")
        .await?;
    let now = Utc::now();
    let request = json!({"domain_id":"health","record_types":["reading"],"input":"record",
        "start":now-Duration::days(1),"end":now,"metrics":{"value":{"operation":"sum","expression":"data.value"}}});
    let bindings = crate::store::AccountBindings::new();
    let result =
        crate::timetable::summary::summarize(&pool, "budget-subject", &bindings, request.clone())
            .await;
    assert!(result
        .unwrap_err()
        .is::<crate::timetable::summary::BudgetExceeded>());
    blocker.rollback().await?;
    assert!(
        crate::timetable::summary::summarize(&pool, "budget-subject", &bindings, request)
            .await
            .is_ok()
    );
    Ok(())
}
