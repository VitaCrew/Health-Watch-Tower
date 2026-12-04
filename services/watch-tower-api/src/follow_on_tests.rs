use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use tokio_postgres::NoTls;

#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn migration_ledger_detects_drift_and_quality_hold_excludes_then_releases() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    db.batch_execute(
        "INSERT INTO watch_tower.subject(id,timezone) VALUES('case','UTC');
      INSERT INTO watch_tower.ingest_type(domain_id,kind,schema_version,schema,unit,retention)
      VALUES('study','quality-session',1,'{}','minute',interval '1 day');",
    )
    .await?;
    assert_eq!(
        db.query_one("SELECT count(*) FROM watch_tower.schema_change_ledger WHERE id='20261201-follow-on-patterns'", &[])
            .await?
            .get::<_, i64>(0),
        1
    );
    crate::data_quality::register(
        fixture.url(),
        br#"{"domain_id":"study","kind":"quality-session","schema_version":1,
        "version":"quality-v1","expression":"data.minutes <= data.span","severity":"hold"}"#,
    )
    .await?;
    let event = crate::jetstream::Event {
        subject_id: "case".into(),
        domain_id: "study".into(),
        kind: "quality-session".into(),
        schema_version: 1,
        source_id: "test".into(),
        event_key: "problem".into(),
        occurred_at: DateTime::from_timestamp_micros(
            (Utc::now() - Duration::seconds(1)).timestamp_micros(),
        )
        .unwrap(),
        payload: json!({"minutes":50,"span":5}),
        plan_id: None,
    };
    crate::jetstream::persist(&pool, &event).await?;
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM watch_tower.retained_ingest_event",
            &[]
        )
        .await?
        .get::<_, i64>(0),
        0
    );
    assert!(!db
        .query_one("SELECT persisted FROM watch_tower.ingest_event_key", &[])
        .await?
        .get::<_, bool>(0));
    db.batch_execute(
        "UPDATE watch_tower.event_quality_decision SET expires_at=now()-interval '1 second';
         UPDATE watch_tower.ingest_type SET retention=interval '2 days';
         UPDATE watch_tower.ingest_event_key SET queued_at=now()-interval '10 minutes';",
    ).await?;
    let receipt_status = || async {
        Ok::<_, anyhow::Error>(db.query_one(
            "SELECT status FROM watch_tower.retained_event_receipt_status WHERE event_key='problem'", &[],
        ).await?.get::<_, String>(0))
    };
    assert_eq!(receipt_status().await?, "quality_expired");
    crate::runtime::purge_processing_metadata(&pool).await?;
    assert_eq!(receipt_status().await?, "quality_expired");
    assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.event_quality_decision",&[]).await?.get::<_,i64>(0),0);
    crate::jetstream::persist(&pool, &event).await?;
    assert_eq!(receipt_status().await?, "quality_held");
    let review =
        br#"{"subject_id":"case","domain_id":"study","kind":"quality-session","source_id":"test",
                    "event_key":"problem","decision":"allow","actor":"fixture"}"#;
    db.batch_execute(
        "INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds,enabled)
         VALUES (decode(repeat('01',32),'hex'),'case','study','test',ARRAY['quality-session'],false);
         UPDATE watch_tower.ingest_event_key SET authenticated_source=true WHERE event_key='problem';",
    ).await?;
    let error = crate::data_quality::review(fixture.url(), review).await
        .expect_err("a revoked source cannot release a held event");
    assert_eq!(error.to_string(), "approved event source is unavailable");
    db.execute("UPDATE watch_tower.ingest_source SET enabled=true WHERE source_id='test'", &[]).await?;
    assert_eq!(receipt_status().await?, "quality_held");
    db.batch_execute(
        "CREATE FUNCTION watch_tower.fixture_block_quality_release() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN RAISE serialization_failure; END $$;
         CREATE TRIGGER fixture_block_quality_release BEFORE INSERT ON watch_tower.ingest_event
         FOR EACH ROW EXECUTE FUNCTION watch_tower.fixture_block_quality_release();",
    ).await?;
    let error = crate::data_quality::review(fixture.url(), review).await
        .expect_err("failed storage must roll back the approval");
    assert!(crate::storage_failure::retryable(&error), "{error:#}");
    assert_eq!(receipt_status().await?, "quality_held");
    assert!(db.query_one(
        "SELECT q.state='held' AND q.event IS NOT NULL AND NOT k.persisted
         FROM watch_tower.event_quality_decision q JOIN watch_tower.ingest_event_key k
         USING (subject_id,domain_id,kind,source_id,event_key)", &[],
    ).await?.get::<_,bool>(0));
    db.batch_execute(
        "DROP TRIGGER fixture_block_quality_release ON watch_tower.ingest_event;
         DROP FUNCTION watch_tower.fixture_block_quality_release();",
    ).await?;
    assert_eq!(
        crate::data_quality::review(fixture.url(), review).await?["state"],
        "approved"
    );
    assert_eq!(
        crate::data_quality::review(fixture.url(), review).await?["state"],
        "approved"
    );
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM watch_tower.retained_ingest_event",
            &[]
        )
        .await?
        .get::<_, i64>(0),
        1
    );
    assert_eq!(receipt_status().await?, "stored");
    assert!(db.query_one(
        "SELECT state='approved' AND event IS NULL FROM watch_tower.event_quality_decision WHERE event_key='problem'",
        &[],
    ).await?.get::<_,bool>(0));
    db.batch_execute("ALTER TABLE watch_tower.record_erasure_tombstone DISABLE TRIGGER erase_record_source_aliases").await?;
    let (mut raw, conn) = tokio_postgres::connect(fixture.url(), NoTls).await?;
    tokio::spawn(conn);
    let error = watch_tower_core::database::initialize_database(&mut raw)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("alias erasure trigger"), "{error}");
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn history_mapping_alias_and_portable_package_share_canonical_data() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    db.batch_execute("INSERT INTO watch_tower.subject(id,timezone) VALUES('one','UTC'),('two','UTC');
        INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
        VALUES('r1','one','bridge','study.read',1,'fixture'),('r2','two','bridge','study.read',1,'fixture'),
              ('w2','two','bridge','study.write',1,'fixture');
        INSERT INTO watch_tower.ingest_source(token_hash,subject_id,domain_id,source_id,allowed_kinds,allowed_record_types)
        VALUES(decode('aa','hex'),'one','study','feed',ARRAY[]::text[],ARRAY['note']);").await?;
    let schema = json!({"type":"object","additionalProperties":false,"properties":{
        "minutes":{"type":"integer"},"status":{"type":"string"}}});
    crate::ingest::register_record_type(
        &pool,
        &json!({"domain_id":"study","kind":"note","unit":"minute",
        "retention_seconds":86400,"schema":schema}),
    )
    .await?;
    crate::data_lineage::register_map(fixture.url(),br#"{"domain_id":"study","record_type":"note","source_id":"feed",
       "version":"v1","target_field":"status","entries":{"done":{"relation":"equivalent","target":"completed"}}}"#).await?;
    let at =
        DateTime::from_timestamp_micros((Utc::now() - Duration::minutes(2)).timestamp_micros())
            .unwrap();
    let first = json!({"domain_id":"study","record_type":"note","operation":"create_record","request_key":"r",
        "source_change_id":"old-create","source_identity":{"source_id":"feed","source_record_id":"old"},
        "source_mapping":{"source_id":"feed","version":"v1","code":"done"},
        "occurred_at":at,"payload":{"minutes":30,"status":"completed"}});
    let source = Some([0xaa].as_slice());
    let first = crate::ingest::write_registered_record_from_source(
        &pool,
        "one",
        "source:feed",
        &first,
        &Default::default(),
        source,
    )
    .await?;
    let id = first["id"].as_str().unwrap();
    let known: DateTime<Utc> = db.query_one("SELECT clock_timestamp()", &[]).await?.get(0);
    let edit = json!({"domain_id":"study","record_type":"note","operation":"update_record","id":id,
        "source_change_id":"edit","expected_revision":1,"occurred_at":at,"payload":{"minutes":20,"status":"completed"}});
    for _ in 0..2 {
        assert_eq!(
            crate::ingest::write_registered_record_from_source(
                &pool,
                "one",
                "source:feed",
                &edit,
                &Default::default(),
                source
            )
            .await?["revision"],
            2
        );
    }
    let query = json!({"domain_id":"study","record_type":"note","start":at-Duration::seconds(1),
        "end":at+Duration::seconds(1),"known_at":known,"sum_field":"minutes"});
    assert_eq!(
        crate::historical_records::read(&pool, "one", &Default::default(), &query).await?["sum"],
        json!(30.0)
    );
    let alias = json!({"subject_id":"one","domain_id":"study","record_id":id,"source_id":"feed",
        "old_source_record_id":"old","new_source_record_id":"new","expected_revision":2,"actor":"fixture","evidence":"provider rekey"});
    crate::data_lineage::link_alias(fixture.url(), &serde_json::to_vec(&alias)?).await?;
    let retry = json!({"domain_id":"study","record_type":"note","operation":"create_record","request_key":"alias",
        "source_change_id":"rekey","source_identity":{"source_id":"feed","source_record_id":"new"},
        "occurred_at":at,"payload":{"minutes":20,"status":"completed"}});
    assert_eq!(
        crate::ingest::write_registered_record_from_source(
            &pool,
            "one",
            "source:feed",
            &retry,
            &Default::default(),
            source
        )
        .await?["id"],
        id
    );
    crate::series::register(
        &pool,
        &json!({"domain_id":"study","kind":"sample","unit":"count","requires_record":true,
        "retention_seconds":86400,"schema":{"type":"integer"}}),
    )
    .await?;
    let mut other = pool.get().await?;
    let tx = other.transaction().await?;
    crate::series::ingest(&tx,"one","fixture","study","sample",&json!({"source_id":"feed",
        "request_key":"series-test","parent_record_id":id,"samples":[{"occurred_at":at,"sample_key":"one","value":2}]}),
        crate::series::WriteOrigin::Mcp).await?;
    tx.commit().await?;
    drop(other);
    let package = crate::data_portability::export(
        fixture.url(),
        &serde_json::to_vec(&json!({"subject_id":"one","domain_id":"study",
        "client_id":"bridge","start":at-Duration::seconds(1),"end":at+Duration::seconds(1)}))?,
    )
    .await?;
    let mut import = json!({"subject_id":"two","domain_id":"study","client_id":"bridge","actor":"fixture","dry_run":true,"package":package});
    assert_eq!(
        crate::data_portability::import(fixture.url(), &serde_json::to_vec(&import)?).await?
            ["status"],
        "ready"
    );
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM watch_tower.record WHERE subject_id='two'",
            &[]
        )
        .await?
        .get::<_, i64>(0),
        0
    );
    import["dry_run"] = json!(false);
    for _ in 0..2 {
        crate::data_portability::import(fixture.url(), &serde_json::to_vec(&import)?).await?;
    }
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM watch_tower.record WHERE subject_id='two'",
            &[]
        )
        .await?
        .get::<_, i64>(0),
        1
    );
    assert!(db.query_one("SELECT EXISTS(SELECT FROM watch_tower.series_read s
        JOIN watch_tower.record r ON (r.subject_id,r.domain_id,r.id)=(s.subject_id,s.domain_id,s.parent_record_id)
        WHERE s.subject_id='two' AND s.value='2'::jsonb AND r.id<>$1)",&[&id]).await?.get::<_,bool>(0));
    db.execute(
        "INSERT INTO watch_tower.record_erasure_tombstone(record_hash)
        VALUES(watch_tower.record_scope_hash('one','study',$1))",
        &[&id],
    )
    .await?;
    let hashed:bool=db.query_one("SELECT EXISTS(SELECT FROM watch_tower.record_source_alias a
        JOIN watch_tower.record_erasure_tombstone t ON t.record_hash=a.identity_hash WHERE a.record_id=$1)",&[&id]).await?.get(0);
    assert!(hashed);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable TimescaleDB in TIMETABLE_TEST_DATABASE_URL"]
async fn delegation_matches_actor_task_and_current_grant() -> Result<()> {
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(fixture.url()).await?;
    let db = pool.get().await?;
    db.batch_execute("INSERT INTO watch_tower.subject(id,timezone) VALUES('author','UTC');
       INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
       VALUES('read','author','author-client','study.read',1,'test'),('write','author','author-client','study.write',1,'test');
       INSERT INTO watch_tower.followup_role(domain_id,role) VALUES('study','reviewer');
       INSERT INTO watch_tower.followup_request(idempotency_key,subject_id,domain_id,adapter_id,record_id,reason_code,
          role,urgency,dispatch_state,lease_owner,lease_until)
       VALUES('task','author','study','test','record','manual_check','reviewer','routine','dispatching','worker',now()+interval '1 minute');").await?;
    let who = |actor: &str, client: &str| crate::auth::Principal {
        actor_id: actor.into(),
        client_id: client.into(),
        can_write: true,
        identity: None,
        scopes: vec![],
        enforce_oauth_scopes: false,
    };
    let author = who("oidc:https://test:author", "author-client");
    let executor = who("oidc:https://test:executor", "executor-client");
    let issue = json!({"domain_id":"study","idempotency_key":"task","worker_id":"worker",
        "executor_actor":executor.actor_id,"executor_client":executor.client_id});
    let token = crate::execution_grants::issue(&pool, "author", &author, "write", &issue).await?
        ["token"]
        .clone();
    let check = json!({"domain_id":"study","idempotency_key":"task","action":"execute_followup","token":token});
    assert!(crate::execution_grants::verify(&pool, &author, &check)
        .await
        .is_err());
    assert_eq!(
        crate::execution_grants::verify(&pool, &executor, &check).await?["authorized"],
        true
    );
    db.batch_execute("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='read'")
        .await?;
    assert!(crate::execution_grants::verify(&pool, &executor, &check)
        .await
        .is_err());
    Ok(())
}

#[test]
fn field_analyzer_uses_ast_and_flags_computed_access() -> Result<()> {
    use watch_tower_core::state_machine::Expression;
    let (fields, wide) =
        Expression::compile("has(data.duration.minutes) && input.payload.valid")?.payload_fields();
    assert_eq!(fields, vec![vec!["duration", "minutes"], vec!["valid"]]);
    assert!(!wide);
    assert!(
        Expression::compile("data[state.field] == 1")?
            .payload_fields()
            .1
    );
    Ok(())
}
