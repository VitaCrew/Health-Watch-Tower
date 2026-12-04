use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use deadpool_postgres::Pool;
use serde_json::{json, Value};

async fn call(pool: &Pool, subject: &str, name: &str, args: Value) -> Result<Value> {
    super::execute(
        pool,
        subject,
        "fixture-client",
        "fixture-actor",
        &Default::default(),
        name,
        &args,
    )
    .await?
    .context("data flow handler")
}

async fn register_record(pool: &Pool, domain: &str, kind: &str) -> Result<()> {
    crate::ingest::register_record_type(pool,&json!({
        "domain_id":domain,"kind":kind,"unit":"item","schema":{"type":"object"},"retention_seconds":2592000
    })).await?;
    Ok(())
}

async fn register_event(pool: &Pool, domain: &str, kind: &str) -> Result<()> {
    crate::ingest::register_type_mcp(pool,&json!({
        "domain_id":domain,"kind":kind,"unit":"item","schema":{"type":"object"},"retention_seconds":2592000
    }),"fixture").await?;
    Ok(())
}

fn now() -> DateTime<Utc> {
    DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap()
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn staged_publish_feed_and_effective_history_share_record_storage() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let subject = "flow-subject";
    let domain = "flow-domain";
    let kind = "activity";
    let time = now() - Duration::days(1);
    pool.get()
        .await?
        .execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES($1,'UTC')",
            &[&subject],
        )
        .await?;
    register_record(&pool, domain, kind).await?;
    let feed = |cursor: Option<&Value>| {
        let mut args = json!({"domain_id":domain,"record_type":kind});
        if let Some(value) = cursor {
            args["cursor"] = value.clone();
        }
        args
    };
    let initial = call(&pool, subject, "get_record_changes", feed(None)).await?;
    assert_eq!(initial["status"], "snapshot_required");
    let create = |key| {
        json!({"domain_id":domain,"record_type":kind,"operation":"create_record","request_key":key,
        "occurred_at":time,"payload":{"value":1}})
    };
    let import = |operation| json!({"domain_id":domain,"batch_id":"b1","operation":operation});
    let mut stage = import("stage");
    stage["changes"] = json!([create("new")]);
    call(&pool, subject, "manage_record_import", stage).await?;
    let preview = call(&pool, subject, "manage_record_import", import("preview")).await?;
    let empty = call(
        &pool,
        subject,
        "get_record_changes",
        feed(Some(&initial["next_cursor"])),
    )
    .await?;
    assert_eq!(empty["changes"], json!([]));
    crate::ingest::write_record(&pool, subject, "fixture", &create("concurrent")).await?;
    let mut publish = import("publish");
    publish["preview_digest"] = preview["preview_digest"].clone();
    assert!(
        call(&pool, subject, "manage_record_import", publish.clone())
            .await
            .is_err()
    );
    publish["preview_digest"] = call(&pool, subject, "manage_record_import", import("preview"))
        .await?["preview_digest"]
        .clone();
    let committed = call(&pool, subject, "manage_record_import", publish.clone()).await?;
    assert_eq!(committed["status"], "published");
    assert_eq!(
        call(&pool, subject, "manage_record_import", publish).await?,
        committed
    );
    let mut blocker_db = pool.get().await?;
    let blocker = blocker_db.transaction().await?;
    let known_at: DateTime<Utc> = blocker.query_one("SELECT clock_timestamp()", &[]).await?.get(0);
    blocker.batch_execute("LOCK TABLE watch_tower.record IN ACCESS EXCLUSIVE MODE").await?;
    let revisions = json!({"domain_id":domain,"record_type":kind,
        "start":time-Duration::seconds(1),"end":time+Duration::seconds(1),"known_at":known_at});
    let bindings = Default::default();
    let (blocked_feed, blocked_history) = tokio::join!(
        call(&pool, subject, "get_record_changes", feed(Some(&initial["next_cursor"]))),
        crate::historical_records::read(&pool, subject, &bindings, &revisions),
    );
    assert!(blocked_feed.unwrap_err().is::<crate::workload::BudgetExceeded>());
    assert!(blocked_history.unwrap_err().is::<crate::workload::BudgetExceeded>());
    blocker.rollback().await?;
    assert_eq!(crate::historical_records::read(&pool, subject, &bindings, &revisions).await?["count"], 2);
    let changed = call(
        &pool,
        subject,
        "get_record_changes",
        feed(Some(&initial["next_cursor"])),
    )
    .await?;
    assert_eq!(changed["changes"].as_array().unwrap().len(), 2);
    let id = changed["changes"][0]["id"].as_str().context("record ID")?;
    let write_period = |revision, version, start| {
        json!({"domain_id":domain,"record_id":id,"record_type":kind,
        "revision":revision,"expected_version":version,"periods":[{"start":start,"end":time+Duration::days(2)}]})
    };
    let first = call(
        &pool,
        subject,
        "set_record_validity",
        write_period(1, 0, time),
    )
    .await?;
    let amendment = json!({"domain_id":domain,"record_type":kind,"operation":"update_record","id":id,
        "expected_revision":1,"occurred_at":time,"payload":{"value":2}});
    crate::ingest::write_record(&pool, subject, "fixture", &amendment).await?;
    call(
        &pool,
        subject,
        "set_record_validity",
        write_period(2, 1, time - Duration::days(1)),
    )
    .await?;
    let mut history = json!({"domain_id":domain,"record_type":kind,"record_id":id,"valid_at":time});
    assert_eq!(
        call(&pool, subject, "get_record_validity", history.clone()).await?["record_revision"],
        2
    );
    history["known_at"] = first["known_from"].clone();
    assert_eq!(
        call(&pool, subject, "get_record_validity", history).await?["record_revision"],
        1
    );
    let delete = json!({"domain_id":domain,"record_type":kind,"operation":"delete_record","id":id,"expected_revision":2});
    crate::ingest::write_record(&pool, subject, "fixture", &delete).await?;
    let removed = call(
        &pool,
        subject,
        "get_record_changes",
        feed(Some(&changed["next_cursor"])),
    )
    .await?;
    assert_eq!(removed["status"], "changes");
    assert!(removed["changes"].as_array().is_some_and(|items| items
        .iter()
        .any(|item| item["id"] == id && item["operation"] == "delete")));
    pool.get()
        .await?
        .execute(
            "UPDATE watch_tower.record SET erasure_requested_at=now()
        WHERE (subject_id,domain_id,id)=($1,$2,$3)",
            &[&subject, &domain, &id],
        )
        .await?;
    let erased = call(
        &pool,
        subject,
        "get_record_changes",
        feed(Some(&removed["next_cursor"])),
    )
    .await?;
    assert_eq!(erased["status"], "snapshot_required");
    assert_eq!(erased["changes"], json!([]));
    assert!(super::execute(
        &pool,
        subject,
        "other-client",
        "fixture-actor",
        &Default::default(),
        "get_record_changes",
        &feed(Some(&changed["next_cursor"]))
    )
    .await
    .is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn source_order_freshness_and_dirty_rollup_handle_late_data() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let subject = "late-subject";
    let domain = "late-domain";
    let kind = "reading";
    let source = "collector";
    let time = now() - Duration::days(2);
    let hash = ring::digest::digest(&ring::digest::SHA256, b"fixture-source");
    pool.get()
        .await?
        .execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES($1,'UTC')",
            &[&subject],
        )
        .await?;
    register_record(&pool, domain, kind).await?;
    register_event(&pool, domain, kind).await?;
    pool.get().await?.execute("INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds,allowed_record_types)
        VALUES($1,$2,$3,$4,ARRAY[$5::text],ARRAY[$5::text])",&[&hash.as_ref(),&subject,&domain,&source,&kind]).await?;
    let write = |args| {
        let pool = &pool;
        let hash = hash.as_ref();
        async move {
            crate::timetable::domain_records::write(
                pool,
                subject,
                "collector",
                &args,
                &Default::default(),
                Some(hash),
            )
            .await
        }
    };
    let create = |upstream, position| {
        json!({"domain_id":domain,"record_type":kind,"operation":"create_record","request_key":upstream,
        "occurred_at":time,"payload":{},"source_identity":{"source_id":source,"source_record_id":upstream},
        "source_order":{"upstream_id":upstream,"position":position}})
    };
    let tombstone = json!({"domain_id":domain,"record_type":kind,"operation":"delete_record","source_order":{"upstream_id":"erased","position":9}});
    assert_eq!(
        write(tombstone).await?["status"],
        "source_deletion_recorded"
    );
    assert_eq!(write(create("erased", 2)).await?["status"], "ignored_stale");
    let current = write(create("live", 10)).await?;
    let mut stale = json!({"domain_id":domain,"record_type":kind,"operation":"update_record","id":current["id"],
        "expected_revision":1,"occurred_at":time,"payload":{"value":1},"source_order":{"upstream_id":"live","position":8}});
    assert_eq!(write(stale.clone()).await?["status"], "ignored_stale");
    stale["source_order"]["position"] = json!(11);
    assert_eq!(write(stale).await?["revision"], 2);

    call(
        &pool,
        "",
        "set_source_freshness",
        json!({"subject_id":subject,"domain_id":domain,"source_id":source,
        "storage":"event","type_id":kind,"max_age_seconds":60}),
    )
    .await?;
    let db = pool.get().await?;
    let mut overview = vec![
        json!({"source_id":source,"status":"active","types":[{"storage":"event","type_id":kind}]}),
    ];
    super::enrich(&**db, subject, domain, &mut overview).await?;
    assert_eq!(overview[0]["types"][0]["freshness"]["status"], "warming_up");
    db.execute(
        "UPDATE watch_tower.source_freshness_policy SET effective_at=now()-interval '1 day'",
        &[],
    )
    .await?;
    super::enrich(&**db, subject, domain, &mut overview).await?;
    assert_eq!(
        overview[0]["types"][0]["freshness"]["status"],
        "source_delayed"
    );
    let today = now().date_naive();
    let complete_start = now() - Duration::minutes(10);
    let complete_end = now() - Duration::seconds(2);
    db.execute("INSERT INTO watch_tower.source_sync_window(subject_id,domain_id,source_id,kind,window_start,window_end)
        VALUES($1,$2,$3,$4,$5,$6)",&[&subject,&domain,&source,&kind,&complete_start,&complete_end]).await?;
    super::enrich(&**db, subject, domain, &mut overview).await?;
    assert_eq!(
        overview[0]["types"][0]["freshness"]["status"],
        "covered_without_recent_observation"
    );

    call(
        &pool,
        "",
        "set_daily_event_count_profile",
        json!({"domain_id":domain,"kind":kind,"enabled":true}),
    )
    .await?;
    let rollup = json!({"domain_id":domain,"kind":kind,"start":today-Duration::days(2),"end":today-Duration::days(1)});
    let read = || call(&pool, subject, "get_daily_event_counts", rollup.clone());
    assert_eq!(read().await?["days"][0]["count"], 0);
    assert_eq!(read().await?["days"][0]["reused"], true);
    crate::jetstream::persist(
        &pool,
        &crate::jetstream::Event {
            subject_id: subject.into(),
            domain_id: domain.into(),
            kind: kind.into(),
            schema_version: 1,
            source_id: source.into(),
            event_key: "late".into(),
            occurred_at: time,
            payload: json!({}),
            plan_id: None,
        },
    )
    .await?;
    let updated = read().await?;
    assert_eq!(updated["days"][0]["reused"], false);
    assert_eq!(updated["days"][0]["count"], 1);
    db.execute(
        "DELETE FROM watch_tower.ingest_event WHERE (subject_id,domain_id,kind)=($1,$2,$3)",
        &[&subject, &domain, &kind],
    )
    .await?;
    assert_eq!(read().await?["days"][0]["count"], 0);
    super::maintain(&pool).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn private_count_spends_per_subject_budget_once_and_honors_withdrawal() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let domain = "private-study";
    let kind = "reading";
    register_event(&pool, domain, kind).await?;
    let db = pool.get().await?;
    db.batch_execute("INSERT INTO watch_tower.subject(id,timezone)
      SELECT 'member-'||i,'UTC' FROM generate_series(1,20) i;
      INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
      SELECT id||'.'||s,id,'fixture-client','private-study.'||s,1,'fixture'
      FROM watch_tower.subject CROSS JOIN unnest(ARRAY['read','write']) s WHERE id LIKE 'member-%';").await?;
    let subjects: Vec<_> = (1..=20).map(|number| format!("member-{number}")).collect();
    for subject in &subjects {
        call(
            &pool,
            subject,
            "set_private_count_consent",
            json!({"domain_id":domain,"enabled":true}),
        )
        .await?;
    }
    let release = |id| {
        json!({"release_id":id,"domain_id":domain,"kind":kind,"subjects":subjects,
        "start":now().date_naive().pred_opt().unwrap().and_hms_opt(0,0,0).unwrap().and_utc(),
        "end":now().date_naive().and_hms_opt(0,0,0).unwrap().and_utc()})
    };
    let first = call(&pool, "", "publish_private_event_count", release("r1")).await?;
    assert!((0..=20).contains(&first["noisy_count"].as_i64().unwrap()));
    assert_eq!(
        call(&pool, "", "publish_private_event_count", release("r1")).await?,
        first
    );
    for id in ["r2", "r3", "r4"] {
        call(&pool, "", "publish_private_event_count", release(id)).await?;
    }
    assert!(
        call(&pool, "", "publish_private_event_count", release("r5"))
            .await
            .is_err()
    );
    call(
        &pool,
        &subjects[0],
        "set_private_count_consent",
        json!({"domain_id":domain,"enabled":false}),
    )
    .await?;
    assert!(
        call(&pool, "", "publish_private_event_count", release("r1"))
            .await
            .is_err()
    );
    Ok(())
}
