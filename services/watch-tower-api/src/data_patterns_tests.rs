use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use serde_json::{json, Value};

#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn personal_data_reads_exclude_a_subject_undergoing_erasure() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    db.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES('erasing-fixture','UTC'),('other-fixture','UTC');
         INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema,retention)
           VALUES('reading','study','{}','1 day');
         INSERT INTO watch_tower.ingest_type(domain_id,kind,schema_version,schema,unit,retention)
           VALUES('study','reading',1,'{}','count','1 day');
         INSERT INTO watch_tower.series_profile(domain_id,kind,sample_schema,unit,retention)
           VALUES('study','reading','{}','count','1 day');
         INSERT INTO watch_tower.record(subject_id,domain_id,record_type,occurred_at)
           SELECT id,'study','reading',now()-interval '5 minutes' FROM watch_tower.subject;
         INSERT INTO watch_tower.ingest_event(subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload)
           SELECT id,'study','reading','manual','event',1,now()-interval '5 minutes','{}' FROM watch_tower.subject;
         INSERT INTO watch_tower.series_sample(subject_id,domain_id,kind,source_id,occurred_at,sample_key,value)
           SELECT id,'study','reading','manual',now()-interval '5 minutes','sample','1' FROM watch_tower.subject;",
    ).await?;
    let counts = |subject: &'static str| {
        let db = &db;
        async move {
            db.query_one(
                "SELECT ARRAY[
                    (SELECT count(*) FROM watch_tower.retained_record WHERE subject_id=$1),
                    (SELECT count(*) FROM watch_tower.timeline_records(
                        $1,'study',now()-interval '1 hour',now(),true,10)),
                    (SELECT count(*) FROM watch_tower.retained_ingest_event WHERE subject_id=$1),
                    (SELECT count(*) FROM watch_tower.series_read WHERE subject_id=$1)]",
                &[&subject],
            ).await.map(|row| row.get::<_,Vec<i64>>(0))
        }
    };
    assert_eq!(counts("erasing-fixture").await?, [1,1,1,1]);
    db.execute("UPDATE watch_tower.subject SET lifecycle_state='erasing' WHERE id='erasing-fixture'", &[]).await?;
    assert_eq!(counts("erasing-fixture").await?, [0,0,0,0]);
    assert_eq!(counts("other-fixture").await?, [1,1,1,1]);
    assert!(db.query_one(
        "SELECT EXISTS(SELECT FROM watch_tower.record WHERE subject_id='erasing-fixture')
            AND EXISTS(SELECT FROM watch_tower.ingest_event WHERE subject_id='erasing-fixture')
            AND EXISTS(SELECT FROM watch_tower.series_sample WHERE subject_id='erasing-fixture')",
        &[],
    ).await?.get::<_, bool>(0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn source_sync_completes_501_keys_and_fences_retries() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    db.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES('fixture','UTC');
        INSERT INTO watch_tower.ingest_type(domain_id,kind,schema_version,schema,unit,retention)
        VALUES('study','session',1,'{}','minute',interval '1 day');",
    )
    .await?;
    let token = "fixture-sync-coverage-local-source-token";
    let hash = ring::digest::digest(&ring::digest::SHA256, token.as_bytes());
    db.execute("INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds)
        VALUES($1,'fixture','study','source',ARRAY['session'])",&[&hash.as_ref()]).await?;
    let occurred = Utc::now() - Duration::minutes(5);
    db.execute("INSERT INTO watch_tower.ingest_event_key(subject_id,domain_id,kind,source_id,event_key,schema_version,
        occurred_at,payload_hash,persisted,authenticated_source)
        SELECT 'fixture','study','session','source','key-' || key,1,$1,decode(repeat('aa',32),'hex'),true,true
        FROM generate_series(1,501) key",&[&occurred]).await?;
    db.execute(
        "INSERT INTO watch_tower.ingest_event(subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload)
         SELECT 'fixture','study','session','source','key-' || key,1,$1,'{}' FROM generate_series(1,500) key",
        &[&occurred],
    ).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!(
        "http://{}/ingest/v1/source/sync-runs",
        listener.local_addr()?
    );
    let router = crate::ingest::router(pool.clone(), "fixture".into(), false);
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let http = reqwest::Client::new();
    let call = |body: Value| http.post(&url).bearer_auth(token).json(&body).send();
    let start = occurred - Duration::seconds(1);
    let end = occurred + Duration::seconds(1);
    assert!(call(
        json!({"operation":"start","run_id":"run","kind":"session","start":start,"end":end})
    )
    .await?
    .status()
    .is_success());
    let page = json!({"operation":"page","run_id":"run","page":1,"event_keys":(1..=500).map(|n|format!("key-{n}")).collect::<Vec<_>>()});
    assert_eq!(
        call(page.clone())
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?["replayed"],
        false
    );
    assert_eq!(
        call(page)
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?["replayed"],
        true
    );
    let finish =
        json!({"operation":"finalize","run_id":"run","page_count":2,"upstream_exhausted":true});
    assert_eq!(call(finish.clone()).await?.status(), 409);
    let last_page = json!({"operation":"page","run_id":"run","page":2,"event_keys":["key-501"]});
    assert_eq!(call(last_page.clone()).await?.status(), 409);
    db.execute(
        "INSERT INTO watch_tower.ingest_event(subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload)
         VALUES('fixture','study','session','source','key-501',1,$1,'{}')",
        &[&occurred],
    ).await?;
    assert!(call(last_page).await?.status().is_success());
    db.execute("DELETE FROM watch_tower.ingest_event WHERE subject_id='fixture' AND event_key='key-501'", &[]).await?;
    assert_eq!(call(finish.clone()).await?.status(),409);
    db.execute(
        "INSERT INTO watch_tower.ingest_event(subject_id,domain_id,kind,source_id,event_key,schema_version,occurred_at,payload)
         VALUES('fixture','study','session','source','key-501',1,$1,'{}')",
        &[&occurred],
    ).await?;
    assert_eq!(
        call(finish.clone())
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?["status"],
        "complete"
    );
    assert!(call(finish.clone()).await?.status().is_success());
    db.execute(
        "UPDATE watch_tower.ingest_source SET enabled=false WHERE token_hash=$1",
        &[&hash.as_ref()],
    )
    .await?;
    assert_eq!(call(finish).await?.status(), 401);
    server.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn cursors_exports_measure_and_release_are_live_on_existing_storage() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let mut db = pool.get().await?;
    db.batch_execute("INSERT INTO watch_tower.subject(id,timezone) VALUES('fixture','UTC');")
        .await?;
    crate::series::register(
        &pool,
        &json!({"domain_id":"study","kind":"meter","unit":"count",
        "retention_seconds":86400,"schema":{"type":"number"}}),
    )
    .await?;
    let before = chrono::DateTime::from_timestamp_micros(
        (Utc::now() - Duration::minutes(5)).timestamp_micros(),
    )
    .unwrap();
    let input = json!({"domain_id":"study","kind":"meter","source_id":"user","request_key":"initial",
        "samples":[{"sample_key":"a","occurred_at":before,"value":10},
            {"sample_key":"b","occurred_at":before+Duration::seconds(10),"value":18},
            {"sample_key":"c","occurred_at":before+Duration::seconds(20),"value":20}]});
    let tx = db.transaction().await?;
    crate::series::ingest(
        &tx,
        "fixture",
        "user",
        "study",
        "meter",
        &input,
        crate::series::WriteOrigin::Mcp,
    )
    .await?;
    tx.commit().await?;
    let release = json!({"manifest":{"domain_id":"study","version":"v1","actor":"operator",
        "measures":[{"kind":"meter","policy":{"kind":"counter","unit":"count","max_gap_seconds":60}}]}});
    let checked =
        crate::domain_release::run(fixture.url(), &serde_json::to_vec(&release)?, false).await?;
    let mut apply = release;
    apply["candidate_digest"] = checked["candidate_digest"].clone();
    assert_eq!(
        crate::domain_release::run(fixture.url(), &serde_json::to_vec(&apply)?, true).await?
            ["status"],
        "active"
    );
    let mut query = json!({"domain_id":"study","kind":"meter","source_id":"user","start":before-Duration::seconds(1),
        "end":before+Duration::seconds(30),"limit":1,"pagination":"cursor"});
    assert_eq!(
        crate::measure::summarize(&pool, "fixture", &query).await?["value"],
        json!(10.0)
    );
    let first = crate::pagination::read(&pool, "fixture", "client", &query, true).await?;
    assert_eq!(first["samples"][0]["sample_key"], "a");
    let mut offset_query = query.clone();
    offset_query.as_object_mut().unwrap().remove("pagination");
    let offset = crate::series::query(&pool,"fixture","study","meter",&offset_query).await?;
    let mut cursor_items = first["samples"].clone();
    for item in cursor_items.as_array_mut().context("cursor samples")? {
        let timestamp = item["occurred_at"].as_str().context("sample timestamp")?
            .parse::<chrono::DateTime<chrono::Utc>>()?;
        item["occurred_at"] = json!(timestamp);
    }
    assert_eq!(offset["samples"],cursor_items);
    assert_eq!(offset["next_offset"],1);
    query["cursor"] = first["next_cursor"].clone();
    assert!(
        crate::pagination::read(&pool, "fixture", "other-client", &query, true)
            .await
            .is_err()
    );
    let mut export = query.clone();
    export["pagination"] = json!("snapshot");
    export.as_object_mut().unwrap().remove("cursor");
    let frozen = crate::pagination::read(&pool, "fixture", "client", &export, true).await?;
    export["cursor"] = frozen["next_cursor"].clone();
    let snapshot_shape: (i32, bool) = {
        let row = db.query_one(
            "SELECT jsonb_array_length(row_keys), expires_at>clock_timestamp()
             FROM watch_tower.read_snapshot WHERE subject_id='fixture'",
            &[],
        ).await?;
        (row.get(0),row.get(1))
    };
    assert_eq!(snapshot_shape, (3, true));
    let inserted = json!({"domain_id":"study","kind":"meter","source_id":"user","request_key":"late","samples":[
        {"sample_key":"late","occurred_at":before+Duration::seconds(5),"value":15}]});
    let tx = db.transaction().await?;
    crate::series::ingest(
        &tx,
        "fixture",
        "user",
        "study",
        "meter",
        &inserted,
        crate::series::WriteOrigin::Mcp,
    )
    .await?;
    tx.commit().await?;
    let other_pool = crate::store::connect(fixture.url()).await?;
    let resumed = crate::pagination::read(&other_pool, "fixture", "client", &export, true).await?;
    assert_eq!(resumed["samples"][0]["sample_key"], "b");
    export["cursor"] = resumed["next_cursor"].clone();
    db.execute("UPDATE watch_tower.series_sample SET value='21'
                WHERE (subject_id,domain_id,kind,sample_key)=('fixture','study','meter','c')", &[]).await?;
    let changed = crate::pagination::read(&other_pool, "fixture", "client", &export, true).await.unwrap_err();
    assert!(changed.to_string().contains("snapshot data changed"));
    db.execute("UPDATE watch_tower.read_snapshot SET expires_at=clock_timestamp()-interval '1 second'", &[]).await?;
    let expired = crate::pagination::read(&pool, "fixture", "client", &export, true).await.unwrap_err();
    assert!(expired.to_string().contains("snapshot expired"));
    crate::runtime::purge_processing_metadata(&pool).await?;
    assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.read_snapshot",&[]).await?.get::<_,i64>(0),0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn domain_policy_partial_edits_share_and_copy_withdrawal() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    db.batch_execute("INSERT INTO watch_tower.subject(id,timezone) VALUES('fixture','UTC');
        INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
        VALUES('reader','fixture','recipient','study.read',1,'fixture');").await?;
    let schema = json!({"type":"object","properties":{"minutes":{"type":"integer"},"note":{"type":"string"}},
        "additionalProperties":false});
    crate::ingest::register_record_type(
        &pool,
        &json!({"domain_id":"study","kind":"session","unit":"minute",
        "retention_seconds":259200,"schema":schema}),
    )
    .await?;
    let now = chrono::DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();
    let record = crate::ingest::write_registered_record(
        &pool,
        "fixture",
        "fixture",
        &json!({"domain_id":"study",
        "record_type":"session","operation":"create_record","request_key":"first","occurred_at":now,
        "payload":{"minutes":30,"note":"old"}}),
        &Default::default(),
    )
    .await?;
    let id = record["id"].as_str().unwrap();
    let mut release = json!({"manifest":{"domain_id":"study","version":"field-v1","actor":"operator",
        "field_edit":[{"record_type":"session","fields":{"minutes":"source","note":"user"}}]}});
    let checked =
        crate::domain_release::run(fixture.url(), &serde_json::to_vec(&release)?, false).await?;
    release["candidate_digest"] = checked["candidate_digest"].clone();
    crate::domain_release::run(fixture.url(), &serde_json::to_vec(&release)?, true).await?;
    let mut edit = json!({"domain_id":"study","record_type":"session","operation":"update_record","id":id,
        "expected_revision":1,"occurred_at":now,"payload_patch":{"note":"updated"}});
    assert_eq!(
        crate::ingest::write_registered_record(
            &pool,
            "fixture",
            "fixture",
            &edit,
            &Default::default()
        )
        .await?["revision"],
        2
    );
    edit["payload_patch"] = json!({"note":"stale conflict"});
    assert!(crate::ingest::write_registered_record(
        &pool,
        "fixture",
        "fixture",
        &edit,
        &Default::default()
    )
    .await
    .is_err());
    edit["expected_revision"] = json!(2);
    edit["payload_patch"] = json!({"minutes":1});
    assert!(crate::ingest::write_registered_record(
        &pool,
        "fixture",
        "fixture",
        &edit,
        &Default::default()
    )
    .await
    .is_err());

    let baseline = json!({"domain_id":"study","rule_id":"summary","version":"v1","record_types":["session"],
        "result_cel":"{'total': data.minutes}","actor":"operator"});
    crate::rules::publish(fixture.url(), &serde_json::to_vec(&baseline)?).await?;
    let mut candidate = baseline;
    candidate["version"] = json!("v2");
    candidate["result_cel"] = json!("{'total': data.minutes + 1}");
    crate::rules::stage(fixture.url(), &serde_json::to_vec(&candidate)?).await?;
    let comparison = json!({"subject_id":"fixture","domain_id":"study","rule_id":"summary","version":"v2",
        "start":now-Duration::seconds(5),"end":now+Duration::seconds(5)});
    let comparison = serde_json::to_vec(&comparison)?;
    let result = crate::rules::compare_release(fixture.url(), &comparison).await?;
    assert_eq!(result["partitions"][0]["changed"], 1);
    assert_eq!(result["evaluated_partitions"], 1);
    assert_eq!(
        crate::rules::compare_release(fixture.url(), &comparison).await?["reused_partitions"],
        1
    );

    let share = json!({"subject_id":"fixture","domain_id":"study","client_id":"recipient","records":{
        "session":{"max_age_days":7,"fields":["minutes"],"aggregates":true}}});
    crate::sharing::configure(fixture.url(), &serde_json::to_vec(&share)?).await?;
    let read = json!({"domain_id":"study","record_type":"session","sum_field":"minutes","include_evidence":true});
    let visible = crate::sharing::read(
        &pool,
        "fixture",
        "recipient",
        "read_shared_records",
        &read,
        &Default::default(),
    )
    .await?;
    assert_eq!(visible["records"][0], json!({"payload":{"minutes":30}}));
    let summary = crate::sharing::read(
        &pool,
        "fixture",
        "recipient",
        "summarize_shared_records",
        &read,
        &Default::default(),
    )
    .await?;
    assert_eq!(summary["sum"], json!(30.0));
    assert!(summary["evidence"].as_array().unwrap().is_empty());
    let register = json!({"operation":"register","subject_id":"fixture","domain_id":"study","record_id":id,
        "recipient":"recipient","copy_id":"opaque-copy","sharing_policy_version":visible["sharing_policy_version"]});
    let register_bytes = serde_json::to_vec(&register)?;
    let mut blocker_db = pool.get().await?;
    let blocker = blocker_db.transaction().await?;
    let blocker_pid: i32 = blocker.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    blocker.batch_execute("LOCK TABLE watch_tower.record IN ACCESS EXCLUSIVE MODE").await?;
    let registering = {
        let url = fixture.url().to_owned();
        let input = register_bytes.clone();
        tokio::spawn(async move { crate::sharing::track_copy(&url, &input).await })
    };
    let wait_for_lock = |sql: &'static str| {
        let db = &db;
        async move {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let waiting: bool = db.query_one(sql, &[&blocker_pid]).await?.get(0);
                    if waiting {
                        return Ok::<_, anyhow::Error>(());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            }).await?
        }
    };
    wait_for_lock("SELECT EXISTS (SELECT FROM pg_stat_activity a WHERE datname=current_database()
                  AND $1=ANY(pg_blocking_pids(a.pid)))").await?;
    let mut narrower = share.clone();
    narrower["records"]["session"]["max_age_days"] = json!(1);
    let configuring = {
        let url = fixture.url().to_owned();
        let input = serde_json::to_vec(&narrower)?;
        tokio::spawn(async move { crate::sharing::configure(&url, &input).await })
    };
    wait_for_lock("SELECT EXISTS (SELECT FROM pg_stat_activity a WHERE a.datname=current_database()
                  AND $1=ANY(pg_blocking_pids(a.pid)) AND EXISTS (
                      SELECT FROM pg_stat_activity b WHERE b.datname=current_database()
                      AND a.pid=ANY(pg_blocking_pids(b.pid))))").await?;
    blocker.commit().await?;
    registering.await??;
    configuring.await??;
    assert!(crate::sharing::track_copy(fixture.url(), &register_bytes).await.is_err());
    assert!(db.query_one(
        "SELECT (revoked_at IS NOT NULL AND sharing_policy_version=1) FROM watch_tower.external_copy
         WHERE (recipient,copy_id)=('recipient','opaque-copy')", &[],
    ).await?.get::<_,bool>(0));
    let mut next = register;
    next["copy_id"] = json!("new-policy-copy");
    assert!(crate::sharing::track_copy(fixture.url(), &serde_json::to_vec(&next)?).await.is_err());
    next["sharing_policy_version"] = crate::sharing::read(
        &pool,"fixture","recipient","read_shared_records",&read,&Default::default(),
    ).await?["sharing_policy_version"].clone();
    crate::sharing::track_copy(fixture.url(), &serde_json::to_vec(&next)?).await?;
    crate::sharing::configure(fixture.url(), &serde_json::to_vec(&narrower)?).await?;
    assert!(db.query_one(
        "SELECT revoked_at IS NULL AND sharing_policy_version=2 FROM watch_tower.external_copy
         WHERE (recipient,copy_id)=('recipient','new-policy-copy')", &[],
    ).await?.get::<_,bool>(0));
    let aging = crate::ingest::write_registered_record(
        &pool,"fixture","fixture",
        &json!({"domain_id":"study","record_type":"session","operation":"create_record",
            "request_key":"aging","occurred_at":now,"payload":{"note":"aging"}}),
        &Default::default(),
    ).await?;
    let mut aging_copy = next.clone();
    aging_copy["record_id"] = aging["id"].clone();
    aging_copy["copy_id"] = json!("aging-copy");
    crate::sharing::track_copy(fixture.url(), &serde_json::to_vec(&aging_copy)?).await?;
    let backdated = now - chrono::Duration::days(2);
    crate::ingest::write_registered_record(
        &pool,"fixture","fixture",
        &json!({"domain_id":"study","record_type":"session","operation":"update_record",
            "id":aging["id"],"expected_revision":1,"occurred_at":backdated,"payload":{"note":"aging"}}),
        &Default::default(),
    ).await?;
    assert!(db.query_one(
        "SELECT EXISTS (SELECT FROM watch_tower.retained_record WHERE subject_id='fixture' AND id=$1)",
        &[&aging["id"].as_str().context("aging record id")?],
    ).await?.get::<_,bool>(0));
    let visible = crate::sharing::read(
        &pool,"fixture","recipient","read_shared_records",&read,&Default::default(),
    ).await?;
    assert_eq!(visible["records"], json!([{"payload":{"minutes":30}}]));
    aging_copy["copy_id"] = json!("late-copy");
    assert!(crate::sharing::track_copy(fixture.url(), &serde_json::to_vec(&aging_copy)?).await.is_err());
    crate::ingest::write_registered_record(
        &pool,
        "fixture",
        "fixture",
        &json!({"domain_id":"study",
        "record_type":"session","operation":"delete_record","id":id,"expected_revision":2}),
        &Default::default(),
    )
    .await?;
    let pending = crate::sharing::track_copy(
        fixture.url(),
        br#"{"operation":"list","recipient":"recipient"}"#,
    )
    .await?;
    let copies = pending["pending"].as_array().context("pending copies")?;
    assert_eq!(copies.len(), 3);
    assert!(copies.iter().any(|copy| copy["copy_id"] == "aging-copy"));
    assert_eq!(pending["pending"][0]["copy_id"], "opaque-copy");
    assert!(pending["pending"][0]["delivered_at"].is_null());
    let confirm = br#"{"operation":"confirmed","recipient":"recipient","copy_id":"opaque-copy"}"#;
    assert!(crate::sharing::track_copy(fixture.url(), confirm)
        .await
        .is_err());
    crate::sharing::track_copy(
        fixture.url(),
        br#"{"operation":"delivered","recipient":"recipient","copy_id":"opaque-copy"}"#,
    )
    .await?;
    assert_eq!(
        crate::sharing::track_copy(fixture.url(), confirm).await?["status"],
        "confirmed"
    );
    Ok(())
}

#[test]
fn backfill_capacity_is_separate_from_interactive_capacity() -> Result<()> {
    let a = crate::workload::acquire(true, b"one")?;
    let b = crate::workload::acquire(true, b"two")?;
    assert!(crate::workload::acquire(true, b"three").is_err());
    assert!(crate::workload::acquire(false, b"three").is_ok());
    drop((a, b));
    assert!(crate::workload::acquire(true, b"three").is_ok());
    Ok(())
}
