use anyhow::{Context, Result};
use chrono::{Datelike, Days, Duration, Utc};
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

fn next_report_day() -> chrono::NaiveDate {
    Utc::now().date_naive().succ_opt().unwrap()
}

async fn read(
    pool: &Pool,
    subject: &str,
    domain: &str,
    start: chrono::NaiveDate,
    end: chrono::NaiveDate,
) -> Result<Value> {
    crate::timetable::domain_records::timeline(
        pool,
        subject,
        domain,
        &Default::default(),
        &json!({"start":start,"end":end}),
    )
    .await
}

async fn evaluate(
    pool: &Pool,
    subject: &str,
    domain: &str,
    id: &str,
    start: chrono::NaiveDate,
) -> Result<Value> {
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let result = crate::timetable::goal_followups::Evaluation {
        subject,
        domain,
        consent_client: "review-fixture",
        consent_version: 1,
        read_grant: None,
        write_grant: None,
    }
    .run(&tx, &json!({"recurring_action_id":id,"period_start":start}))
    .await?;
    tx.commit().await?;
    Ok(result)
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn recurring_and_one_off_plans_require_the_same_payload() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let account = "review-plan-validation";
    let domain = "review-validation";
    subject(&pool, account).await?;
    crate::ingest::register_record_type(&pool, &json!({
        "domain_id":domain,"kind":"reading","unit":"entry","retention_seconds":31536000,
        "schema":{"type":"object"},
        "plan_schema":{"type":"object","required":["book"],"properties":{"book":{"type":"string"}}}
    })).await?;
    let day = next_report_day();
    let at = day.and_hms_opt(7, 0, 0).unwrap().and_utc();
    let result = crate::ingest::write_plan(
        &pool,
        account,
        "review",
        &json!({
            "domain_id":domain,"record_type":"reading","operation":"create_plan",
            "request_key":"one-off-invalid","planned_at":at,"payload":{}
        }),
        &Default::default(),
    )
    .await;
    assert!(result
        .expect_err("one-off schema enforcement")
        .to_string()
        .contains("plan payload does not match"));
    let recurring = crate::ingest::create_habit(&pool, account, &json!({
        "title":"Read","domain_id":domain,"record_type":"reading","aggregation":"plan_completion",
        "cadence":"daily","target_value":100,"timezone":"UTC","starts_on":day,
        "schedule":{"local_time":"07:00","payload":{}}
    })).await;
    assert!(recurring
        .expect_err("recurring schema enforcement")
        .to_string()
        .contains("plan payload does not match"));
    assert_eq!(
        read(&pool, account, domain, day, day).await?["plans"],
        json!([])
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn weekly_goal_does_not_depend_on_dates_viewed() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let account = "review-weekly-progress";
    let domain = "review-schedule";
    subject(&pool, account).await?;
    crate::ingest::register_record_type(
        &pool,
        &json!({
            "domain_id":domain,"kind":"watering","unit":"entry",
            "retention_seconds":31536000,"schema":{"type":"object"}
        }),
    )
    .await?;
    let today = Utc::now().date_naive();
    let monday = today - Days::new(u64::from(today.weekday().num_days_from_monday()) + 7);
    let wednesday = monday + Days::new(2);
    let action = crate::ingest::create_habit(&pool, account, &json!({
        "title":"Water plants","domain_id":domain,"record_type":"watering","aggregation":"plan_completion",
        "cadence":"weekly","target_value":75,"timezone":"UTC","starts_on":monday,
        "schedule":{"local_time":"07:00","weekdays":[1,3],"payload":{}}
    })).await?;
    let id = action["recurring_action_id"]
        .as_str()
        .context("action id")?;
    assert_eq!(
        evaluate(&pool, account, domain, id, monday).await?["actual"],
        0
    );
    let narrow = read(&pool, account, domain, monday, monday).await?;
    let plan = narrow["plans"][0]["id"].as_str().context("first plan")?;
    assert_eq!(narrow["habits"][0]["periods"][0]["planned_count"], 2);
    crate::ingest::write_record(
        &pool,
        account,
        "review",
        &json!({
            "domain_id":domain,"record_type":"watering","operation":"create_record",
            "request_key":"same-actual","occurred_at":monday.and_hms_opt(7,0,0).unwrap().and_utc(),
            "payload":{},"plan_id":plan
        }),
    )
    .await?;
    let before = evaluate(&pool, account, domain, id, monday).await?;
    assert_eq!(
        (before["actual"].as_u64(), before["met"].as_bool()),
        (Some(50), Some(false))
    );
    let wide = read(&pool, account, domain, monday, wednesday).await?;
    assert_eq!(wide["habits"][0]["periods"][0]["planned_count"], 2);
    let after = evaluate(&pool, account, domain, id, monday).await?;
    assert_eq!(
        (after["actual"].as_u64(), after["met"].as_bool()),
        (Some(50), Some(false))
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn plan_completion_excludes_expired_actual_before_cleanup() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let account = "review-event-retention";
    let domain = "review-expiry";
    let kind = "observation";
    subject(&pool, account).await?;
    let registered = crate::ingest::register_type_mcp(
        &pool,
        &json!({
            "domain_id":domain,"kind":kind,"unit":"event","retention_seconds":86400,
            "schema":{"type":"object"}
        }),
        "review",
    )
    .await?;
    let version = i32::try_from(
        registered["schema_version"]
            .as_i64()
            .context("event version")?,
    )?;
    let plan_kind = registered["event_plan_record_type"]
        .as_str()
        .context("plan type")?;
    let at = chrono::DateTime::from_timestamp_micros(
        (Utc::now() - Duration::hours(2)).timestamp_micros(),
    )
    .context("fixture time")?;
    let plan = crate::ingest::write_plan(
        &pool,
        account,
        "review",
        &json!({
            "domain_id":domain,"record_type":plan_kind,"operation":"create_plan",
            "request_key":"plan-with-event","planned_at":at,"payload":{}
        }),
        &Default::default(),
    )
    .await?;
    let id = plan["id"].as_str().context("plan id")?;
    crate::ingest::create_habit(&pool, account, &json!({
        "title":"Confirm occurrence","domain_id":domain,"record_type":plan_kind,"aggregation":"plan_completion",
        "cadence":"daily","target_value":100,"timezone":"UTC","starts_on":at.date_naive()
    })).await?;
    crate::jetstream::persist(
        &pool,
        &crate::jetstream::Event {
            subject_id: account.into(),
            domain_id: domain.into(),
            kind: kind.into(),
            schema_version: version,
            source_id: "review-source".into(),
            event_key: "review-actual".into(),
            occurred_at: at,
            payload: json!({}),
            plan_id: Some(id.into()),
        },
    )
    .await?;
    let date = at.date_naive();
    assert_eq!(
        read(&pool, account, domain, date, date).await?["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    pool.get()
        .await?
        .execute(
            "UPDATE watch_tower.ingest_type SET retention=interval '1 hour'
          WHERE (domain_id,kind,schema_version)=($1,$2,$3)",
            &[&domain, &kind, &version],
        )
        .await?;
    let pending_cleanup = read(&pool, account, domain, date, date).await?;
    assert_eq!(pending_cleanup["events"], json!([]));
    assert_eq!(pending_cleanup["plans"][0]["state"], "planned");
    assert_eq!(pending_cleanup["habits"][0]["periods"][0]["actual"], 0);
    crate::jetstream::purge_expired(&pool).await?;
    let cleaned = read(&pool, account, domain, date, date).await?;
    assert_eq!(cleaned["plans"][0]["state"], "planned");
    assert_eq!(cleaned["habits"][0]["periods"][0]["actual"], 0);
    Ok(())
}
