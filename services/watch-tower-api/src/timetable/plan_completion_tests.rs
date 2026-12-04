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
async fn weekly_goal_uses_same_local_period_for_timetable_evaluation_and_correction() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let (account,domain,kind) = ("local-period-owner","local-period","observation");
    subject(&pool,account).await?;
    pool.get().await?.batch_execute(
        "INSERT INTO watch_tower.followup_role(domain_id,role) VALUES ('local-period','reviewer');
         INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
         VALUES ('local-period-read','local-period-owner','review-fixture','local-period.read',1,'fixture'),
                ('local-period-write','local-period-owner','review-fixture','local-period.write',1,'fixture');"
    ).await?;
    crate::ingest::register_record_type(&pool,&json!({
        "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":315360000,
        "schema":{"type":"object"}
    })).await?;
    let november = chrono::NaiveDate::from_ymd_opt(Utc::now().year()-1,11,1).context("November")?;
    let sunday = november + Days::new(u64::from((7-november.weekday().num_days_from_sunday())%7));
    let monday = sunday - Days::new(6);
    let end = sunday + Days::new(1);
    let action = crate::ingest::create_habit(&pool,account,&json!({
        "domain_id":domain,"record_type":kind,"title":"Weekly entry","aggregation":"count",
        "cadence":"weekly","target_value":1,"timezone":"America/New_York","starts_on":sunday,
        "followup_role":"reviewer"
    })).await?;
    let id = action["recurring_action_id"].as_str().context("action id")?;
    assert!(evaluate(&pool,account,domain,id,sunday).await.is_err());
    let observation = crate::ingest::write_record(&pool,account,"fixture",&json!({
        "domain_id":domain,"record_type":kind,"operation":"create_record","request_key":"old",
        "occurred_at":sunday.and_hms_opt(3,59,59).unwrap().and_utc(),"payload":{}
    })).await?;
    let first = read(&pool,account,domain,sunday,sunday).await?;
    assert_eq!(first["habits"][0]["periods"][0]["period_start"],json!(monday));
    assert_eq!(first["habits"][0]["periods"][0]["period_end_exclusive"],json!(end));
    assert_eq!(first["habits"][0]["periods"][0]["actual"],0);
    assert_eq!(evaluate(&pool,account,domain,id,monday).await?["met"],false);

    crate::ingest::write_record(&pool,account,"fixture",&json!({
        "domain_id":domain,"record_type":kind,"operation":"update_record","id":observation["id"],"expected_revision":1,
        "occurred_at":end.and_hms_opt(4,59,59).unwrap().and_utc(),"payload":{}
    })).await?;
    assert!(!pool.get().await?.query_one(
        "SELECT missed FROM watch_tower.goal_period_evaluation WHERE (subject_id,domain_id,habit_id)=($1,$2,$3)",
        &[&account,&domain,&id],
    ).await?.get::<_,bool>(0));
    assert_eq!(read(&pool,account,domain,sunday,sunday).await?["habits"][0]["periods"][0]["actual"],1);
    assert_eq!(evaluate(&pool,account,domain,id,monday).await?["actual"],1);
    assert_eq!(evaluate(&pool,account,domain,id,end).await?["met"],false);
    crate::ingest::write_record(&pool,account,"fixture",&json!({
        "domain_id":domain,"record_type":kind,"operation":"update_record","id":observation["id"],"expected_revision":2,
        "occurred_at":end.and_hms_opt(5,0,0).unwrap().and_utc(),"payload":{}
    })).await?;
    let db = pool.get().await?;
    let active_periods = || async {
        Ok::<_,anyhow::Error>(db.query(
            "SELECT e.period_start,e.missed,EXISTS(SELECT FROM watch_tower.followup_request f
                WHERE (f.subject_id,f.domain_id,f.record_id,f.record_revision)=(e.subject_id,e.domain_id,e.id,e.revision)
                  AND f.dispatch_state='pending')
             FROM watch_tower.goal_period_evaluation e WHERE (e.subject_id,e.domain_id,e.habit_id)=($1,$2,$3)
             ORDER BY e.period_start",&[&account,&domain,&id],
        ).await?.into_iter().map(|row| (row.get::<_,chrono::NaiveDate>(0),row.get::<_,bool>(1),row.get::<_,bool>(2)))
            .collect::<Vec<_>>())
    };
    assert_eq!(active_periods().await?,[(monday,true,true),(end,false,false)]);
    assert_eq!(read(&pool,account,domain,sunday,end).await?["habits"][0]["periods"][0]["actual"],0);
    db.execute("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='local-period-write'",&[]).await?;
    crate::ingest::write_record(&pool,account,"fixture",&json!({
        "domain_id":domain,"record_type":kind,"operation":"delete_record","id":observation["id"],"expected_revision":3
    })).await?;
    assert_eq!(active_periods().await?,[(monday,true,true),(end,true,false)]);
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

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn scheduled_goal_completion_uses_its_own_occurrence_plans() -> Result<()> {
    let scratch = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(scratch.url()).await?;
    let (subject, domain) = ("review-recurring", "review-recurring");
    let db = pool.get().await?;
    db.execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES ($1,'UTC')",
        &[&subject],
    )
    .await?;
    crate::ingest::register_record_type(
        &pool,
        &json!({
            "domain_id":domain,"kind":"reading","unit":"entry","retention_seconds":31536000,
            "schema":{"type":"object"}
        }),
    )
    .await?;
    let day = Utc::now().date_naive().pred_opt().context("fixture day")?;
    let mut ids = Vec::new();
    for (title, time) in [("Morning", "07:00"), ("Evening", "19:00")] {
        let action = crate::ingest::create_habit(
            &pool,
            subject,
            &json!({
                "domain_id":domain,"record_type":"reading","aggregation":"plan_completion",
                "title":title,"cadence":"daily","target_value":100,"timezone":"UTC","starts_on":day,
                "schedule":{"local_time":time,"payload":{}}
            }),
        )
        .await?;
        ids.push(action["recurring_action_id"].clone());
    }
    let one_off = crate::ingest::write_plan(&pool, subject,"review",&json!({
        "domain_id":domain,"record_type":"reading","operation":"create_plan",
        "request_key":"one-off","planned_at":day.and_hms_opt(12,0,0).unwrap().and_utc(),"payload":{}
    }),&Default::default()).await?;
    assert_eq!(one_off["status"], "created");
    let type_goal = crate::ingest::create_habit(&pool,subject,&json!({
        "domain_id":domain,"record_type":"reading","aggregation":"plan_completion",
        "title":"All plans","cadence":"daily","target_value":100,"timezone":"UTC","starts_on":day
    })).await?;
    let type_id = type_goal["recurring_action_id"]
        .as_str()
        .context("type goal ID")?;
    let range = json!({"start":day,"end":day});
    let initial = crate::timetable::domain_records::timeline(
        &pool,
        subject,
        domain,
        &Default::default(),
        &range,
    )
    .await?;
    let plans = initial["plans"]
        .as_array()
        .context("resolved occurrence plans")?;
    assert_eq!(plans.len(), 3);
    let morning = plans
        .iter()
        .find(|plan| plan["recurring_action_id"] == ids[0])
        .context("morning plan")?;
    let actual = crate::ingest::write_record(
        &pool,
        subject,
        "review",
        &json!({
            "domain_id":domain,"record_type":"reading","operation":"create_record",
            "request_key":"morning-actual","occurred_at":day.and_hms_opt(7,0,0).unwrap().and_utc(),
            "payload":{},"plan_id":morning["id"]
        }),
    )
    .await?;
    let after = crate::timetable::domain_records::timeline(
        &pool,
        subject,
        domain,
        &Default::default(),
        &range,
    )
    .await?;
    let items = after["habits"].as_array().context("goal results")?;
    for (id, expected) in ids.iter().zip([100, 0]) {
        let item = items
            .iter()
            .find(|item| item["recurring_action_id"] == *id)
            .context("scheduled goal")?;
        assert_eq!(item["periods"][0]["planned_count"], 1);
        assert_eq!(item["periods"][0]["actual"], expected);
        assert_eq!(
            evaluate(&pool, subject, domain, id.as_str().unwrap(), day).await?["actual"],
            expected
        );
    }
    assert_eq!(
        evaluate(&pool, subject, domain, type_id, day).await?["actual"],
        33
    );
    crate::ingest::write_record(
        &pool,
        subject,
        "review",
        &json!({
            "domain_id":domain,"record_type":"reading","operation":"delete_record",
            "id":actual["id"],"expected_revision":1
        }),
    )
    .await?;
    assert_eq!(
        evaluate(&pool, subject, domain, ids[0].as_str().unwrap(), day).await?["actual"],
        0
    );
    assert_eq!(
        evaluate(&pool, subject, domain, ids[1].as_str().unwrap(), day).await?["actual"],
        0
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn expired_plan_event_releases_registration_slot_before_cleanup() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    pool.get().await?.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ('audit-owner','UTC')",&[]).await?;
    let (subject,domain,kind) = ("audit-owner","audit-plans","reading-event");
    let registered = crate::ingest::register_type_mcp(&pool,&json!({
        "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":86400,"schema":{"type":"object"}
    }),"fixture").await?;
    let plan_kind = registered["event_plan_record_type"].as_str().context("plan type")?;
    let version = i32::try_from(registered["schema_version"].as_i64().context("event version")?)?;
    let now = chrono::DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let old = now-Duration::hours(2);
    let plan = crate::ingest::write_plan(&pool,subject,"fixture",&json!({
        "domain_id":domain,"record_type":plan_kind,"operation":"create_plan","request_key":"p1","planned_at":old,"payload":{}
    }),&Default::default()).await?;
    let id = plan["id"].as_str().context("plan ID")?;
    let event = |key: &str, at| crate::jetstream::Event {
        subject_id:subject.into(),domain_id:domain.into(),kind:kind.into(),schema_version:version,
        source_id:"fixture".into(),event_key:key.into(),occurred_at:at,payload:json!({}),plan_id:Some(id.into()),
    };
    let original = event("old",old);
    crate::jetstream::persist(&pool,&original).await?;
    let mut db = pool.get().await?;
    db.execute("UPDATE watch_tower.ingest_type SET retention='1 hour' WHERE domain_id=$1",&[&domain]).await?;
    let state = db.query_one("SELECT state FROM watch_tower.timetable_plan_completion WHERE plan_id=$1",&[&id]).await?;
    assert_eq!(state.get::<_,&str>(0),"planned");
    let left = event("new-left",now);
    let right = event("new-right",now);
    assert_eq!(crate::ingest::validate_event_plan(&**db,&left,id).await?,plan_kind);
    let (one,two) = tokio::join!(
        crate::jetstream::persist(&pool,&left),crate::jetstream::persist(&pool,&right));
    assert_ne!(one.is_ok(),two.is_ok());
    let (winner, loser) = if one.is_ok() { (&left, &right) } else { (&right, &left) };
    assert!(crate::ingest::validate_event_plan(&**db,loser,id).await.is_err());
    assert_eq!(crate::ingest::validate_event_plan(&**db,winner,id).await?,plan_kind);
    crate::jetstream::persist(&pool,winner).await?;
    assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.ingest_event WHERE domain_id=$1",&[&domain]).await?.get::<_,i64>(0),2);
    db.execute("UPDATE watch_tower.ingest_type SET retention='1 day' WHERE domain_id=$1",&[&domain]).await?;
    let tx = db.transaction().await?;
    assert!(crate::ingest::admission::admit(&tx,std::slice::from_ref(&original)).await.is_ok());
    tx.commit().await?;
    crate::jetstream::persist(&pool,&original).await?;
    let mut changed = original.clone();
    changed.plan_id = None;
    assert!(crate::jetstream::persist(&pool,&changed).await.is_err());
    assert!(db.query_one(
        "SELECT count(*)=2 AND count(*) FILTER (WHERE event_key='old')=1
         FROM watch_tower.ingest_event WHERE domain_id=$1",&[&domain],
    ).await?.get::<_,bool>(0));
    assert_eq!(db.query_one(
        "SELECT actual_event_key FROM watch_tower.timetable_plan_completion WHERE plan_id=$1",&[&id],
    ).await?.get::<_,&str>(0),winner.event_key);
    db.execute("UPDATE watch_tower.ingest_type SET retention='1 hour' WHERE domain_id=$1",&[&domain]).await?;
    crate::jetstream::purge_expired(&pool).await?;
    assert_eq!(db.query_one("SELECT state,actual_event_key FROM watch_tower.timetable_plan_completion WHERE plan_id=$1",&[&id]).await?.get::<_,&str>(1),winner.event_key);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn overlap_review_rejects_expired_candidates() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    pool.get().await?.execute("INSERT INTO watch_tower.subject(id,timezone) VALUES ('audit-owner','UTC')",&[]).await?;
    let (subject,domain,kind) = ("audit-owner","audit-overlap","reading");
    crate::ingest::register_record_type(&pool,&json!({
        "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":86400,"schema":{"type":"object"},
        "deduplicate_interval":true
    })).await?;
    let now = chrono::DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let a_start=now-Duration::hours(3);
    let b_start=now-Duration::hours(2);
    let mut ids = Vec::new();
    for (key,start,occurred,end) in [
        ("old",a_start,now-Duration::hours(2),now-Duration::minutes(20)),
        ("recent",b_start,now-Duration::minutes(30),now-Duration::minutes(10)),
    ] {
        let saved=crate::ingest::write_record(&pool,subject,"fixture",&json!({
            "domain_id":domain,"record_type":kind,"operation":"create_record","request_key":key,
            "source_identity":{"source_id":"fixture","source_record_id":key},
            "occurred_at":occurred,"started_at":start,"ended_at":end,"payload":{}
        })).await?;
        ids.push(saved["id"].as_str().context("record ID")?.to_owned());
    }
    let db=pool.get().await?;
    let review=crate::store::review_record_overlap(&pool,subject,domain,"review-current",&ids[1],1,&ids[0],1,"distinct","fixture").await?;
    assert_eq!(review["inserted"],true);
    db.execute("UPDATE watch_tower.timetable_record_type SET retention='1 hour' WHERE domain_id=$1",&[&domain]).await?;
    let rows=db.query("SELECT (record_row).id,overlap_candidates FROM watch_tower.timeline_records($1,$2,$3,$4,true,100)",
        &[&subject,&domain,&a_start,&now]).await?;
    assert_eq!(rows.len(),1);
    assert_eq!(rows[0].get::<_,&str>(0),ids[1]);
    assert_eq!(rows[0].get::<_,serde_json::Value>(1),json!([]));
    assert!(crate::store::review_record_overlap(
        &pool,subject,domain,"review-hidden",&ids[1],1,&ids[0],1,"duplicate","fixture"
    ).await.is_err());
    assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.record_overlap_review",&[]).await?.get::<_,i64>(0),1);
    Ok(())
}
