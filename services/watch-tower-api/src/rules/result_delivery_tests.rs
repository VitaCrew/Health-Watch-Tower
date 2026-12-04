use anyhow::{Context, Result};
use chrono::Utc;
use deadpool_postgres::Pool;
use serde_json::json;

use crate::storage_failure::MAX_RULE_ATTEMPTS;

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
async fn failed_delivery_does_not_block_other_domains_and_only_transient_errors_retry() -> Result<()>
{
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url();
    let pool = crate::store::connect(url).await?;
    let account = "review-delivery";
    subject(&pool, account).await?;
    let db = pool.get().await?;
    db.batch_execute(r#"
        CREATE TABLE public.review_received(id bigint GENERATED ALWAYS AS IDENTITY, domain_id text NOT NULL);
        CREATE FUNCTION public.review_bad_result(jsonb) RETURNS bigint LANGUAGE plpgsql AS $$
        BEGIN RAISE check_violation USING MESSAGE='permanent review fixture'; END; $$;
        CREATE SEQUENCE public.review_attempts;
        CREATE SEQUENCE public.review_exhausted_attempts;
        CREATE FUNCTION public.review_exhausted_result(jsonb) RETURNS bigint LANGUAGE plpgsql AS $$
        BEGIN PERFORM nextval('public.review_exhausted_attempts'); RAISE serialization_failure; END; $$;
        CREATE FUNCTION public.review_retry_result(jsonb) RETURNS bigint LANGUAGE plpgsql AS $$
        DECLARE delivery_id bigint;
        BEGIN
            IF nextval('public.review_attempts')=1 THEN RAISE serialization_failure; END IF;
            INSERT INTO public.review_received(domain_id) VALUES ($1->>'domain_id') RETURNING id INTO delivery_id;
            RETURN delivery_id;
        END $$;
        CREATE FUNCTION public.review_bad_readiness(text,text,text,jsonb) RETURNS boolean
        LANGUAGE plpgsql STABLE AS $$
        BEGIN RAISE check_violation USING MESSAGE='invalid readiness fixture'; END $$;
        CREATE FUNCTION public.review_good_result(jsonb) RETURNS bigint LANGUAGE sql AS $$
            INSERT INTO public.review_received(domain_id) VALUES ($1->>'domain_id') RETURNING id;
        $$;
        INSERT INTO watch_tower.rule_result_consumer(id,handler)
        VALUES ('review-bad','public.review_bad_result(jsonb)'), ('review-good','public.review_good_result(jsonb)'),
               ('review-retry','public.review_retry_result(jsonb)'),
               ('review-exhausted','public.review_exhausted_result(jsonb)');
        INSERT INTO watch_tower.rule_result_consumer(id,handler,ready_check)
        VALUES ('review-unready','public.review_good_result(jsonb)','public.review_bad_readiness(text,text,text,jsonb)');
    "#).await?;
    for (domain, consumer) in [
        ("review-first", "review-bad"),
        ("review-unready", "review-unready"),
        ("review-retry", "review-retry"),
        ("review-exhausted", "review-exhausted"),
        ("review-second", "review-good"),
    ] {
        crate::ingest::register_record_type(
            &pool,
            &json!({
                "domain_id":domain,"kind":"reading","unit":"entry","retention_seconds":86400,
                "schema":{"type":"object"}
            }),
        )
        .await?;
        let release = serde_json::to_vec(&json!({
            "domain_id":domain,"rule_id":"sample-check","version":"first","record_types":["reading"],
            "actor":"review","result_cel":"{'pages':data.pages}","result_consumer":consumer
        }))?;
        super::stage(url, &release).await?;
        super::publish(url, &release).await?;
        crate::ingest::write_record(&pool,account,"review",&json!({
            "domain_id":domain,"record_type":"reading","operation":"create_record","request_key":"observed",
            "occurred_at":chrono::DateTime::from_timestamp_micros(Utc::now().timestamp_micros()),
            "payload":{"pages":8}
        })).await?;
        // The delivery cases below control retry eligibility explicitly.
        db.execute("UPDATE watch_tower.rule_evaluation_queue SET available_at=now()-interval '10 seconds'
            WHERE status='pending' AND domain_id=$1",&[&domain]).await?;
        let work = super::claim(&pool).await?.context("published rule claim")?;
        super::process(&pool, work).await?;
    }
    crate::rule_projection::project_pending(&pool).await?;
    let rows = db.query(
        "SELECT consumer_id,status,attempts,last_error_code FROM watch_tower.rule_result_delivery ORDER BY consumer_id",
        &[],
    ).await?;
    let outcomes: Vec<(&str, &str, i32, Option<&str>)> = rows
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect();
    assert_eq!(
        outcomes,
        [
            ("review-bad", "failed", 1, Some("23514")),
            ("review-exhausted", "retry", 1, Some("40001")),
            ("review-good", "delivered", 1, None),
            ("review-retry", "retry", 1, Some("40001")),
            ("review-unready", "failed", 1, Some("23514")),
        ]
    );
    crate::rule_projection::project_pending(&pool).await?;
    assert_eq!(
        db.query_one("SELECT count(*) FROM public.review_received", &[])
            .await?
            .get::<_, i64>(0),
        1
    );
    db.execute(
        "UPDATE watch_tower.rule_result_delivery SET available_at=now() WHERE status='retry'",
        &[],
    )
    .await?;
    crate::rule_projection::project_pending(&pool).await?;
    crate::rule_projection::project_pending(&pool).await?;
    assert_eq!(
        db.query_one("SELECT count(*) FROM public.review_received", &[])
            .await?
            .get::<_, i64>(0),
        2
    );
    assert_eq!(db.query_one(
        "SELECT attempts FROM watch_tower.rule_result_delivery WHERE consumer_id='review-retry' AND status='delivered'",
        &[],
    ).await?.get::<_,i32>(0), 2);
    for _ in 3..=MAX_RULE_ATTEMPTS {
        db.execute("UPDATE watch_tower.rule_result_delivery SET available_at=now() WHERE status='retry'", &[]).await?;
        crate::rule_projection::project_pending(&pool).await?;
    }
    crate::rule_projection::project_pending(&pool).await?;
    assert_eq!(db.query_one("SELECT last_value FROM public.review_exhausted_attempts", &[]).await?
        .get::<_,i64>(0),i64::from(MAX_RULE_ATTEMPTS));
    let alerts = crate::store::list_followup_delivery_alerts(&pool,&json!({})).await?;
    assert!(alerts["processing_alerts"].as_array().context("processing alerts")?.iter().any(|row|
        row["stage"]=="result_delivery" && row["consumer_id"]=="review-exhausted" && row["status"]=="failed"
            && row["attempts"]==MAX_RULE_ATTEMPTS && row["failure_reason"]=="rule_retry_exhausted"
            && row["last_error_code"]=="40001"));
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn expired_records_are_unavailable_to_queries_and_rule_consumers_before_cleanup() -> Result<()>
{
    let fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let url = fixture.url();
    let pool = crate::store::connect(url).await?;
    let account = "retention-review";
    let domain = "retention-review";
    subject(&pool, account).await?;
    let db = pool.get().await?;
    db.batch_execute(
        r#"
        CREATE TABLE public.delivered_record (id bigint GENERATED ALWAYS AS IDENTITY);
        CREATE FUNCTION public.deliver_record(jsonb) RETURNS bigint LANGUAGE sql AS $$
            INSERT INTO public.delivered_record DEFAULT VALUES RETURNING id
        $$;
        INSERT INTO watch_tower.rule_result_consumer(id,handler)
        VALUES ('retention-consumer','public.deliver_record(jsonb)');
    "#,
    )
    .await?;
    crate::ingest::register_record_type(
        &pool,
        &json!({
            "domain_id":domain,"kind":"reading","unit":"entry","retention_seconds":86400,
            "schema":{"type":"object"}
        }),
    )
    .await?;
    let release = serde_json::to_vec(&json!({
        "domain_id":domain,"rule_id":"check","version":"first","record_types":["reading"],
        "actor":"fixture","result_cel":"{'count':data.count}","result_consumer":"retention-consumer"
    }))?;
    super::stage(url, &release).await?;
    super::publish(url, &release).await?;
    let at = chrono::DateTime::from_timestamp_micros(
        (Utc::now() - chrono::Duration::hours(2)).timestamp_micros(),
    )
    .context("fixture time")?;
    for key in ["decided", "queued"] {
        crate::ingest::write_record(
            &pool,
            account,
            "fixture",
            &json!({
                "domain_id":domain,"record_type":"reading","operation":"create_record",
                "request_key":key,"occurred_at":at,"payload":{"count":1}
            }),
        )
        .await?;
    }
    let work = super::claim(&pool).await?.context("first record")?;
    let record = work.record_id.clone();
    super::process(&pool, work).await?;
    db.execute(
        "UPDATE watch_tower.timetable_record_type SET retention=interval '1 hour' WHERE domain_id=$1",
        &[&domain],
    ).await?;
    let pending = super::claim(&pool)
        .await?
        .context("expired queued record")?;
    super::process(&pool, pending).await?;
    crate::rule_projection::project_pending(&pool).await?;
    let release = serde_json::to_vec(&json!({
        "domain_id":domain,"rule_id":"backfill","version":"first","record_types":["reading"],
        "actor":"fixture","result_cel":"{'count':data.count}"
    }))?;
    super::stage(url, &release).await?;
    super::publish(url, &release).await?;
    assert!(super::claim(&pool).await?.is_none());
    let queried = crate::timetable::domain_records::query(
        &pool,
        account,
        &json!({
            "domain_id":domain,"record_type":"reading"
        }),
        None,
    )
    .await?;
    assert_eq!(queried["records"], json!([]));
    assert!(super::replay(
        url,
        &serde_json::to_vec(&json!({
            "domain_id":domain,"rule_id":"check","version":"first","subject_id":account,
            "record_id":record,"revision":1
        }))?
    )
    .await
    .is_err());
    let observed = db
        .query_one(
            "SELECT (SELECT count(*) FROM watch_tower.record),
                (SELECT count(*) FROM watch_tower.rule_decision_result),
                (SELECT count(*) FROM public.delivered_record),
                (SELECT count(*) FROM watch_tower.rule_evaluation_queue WHERE status='superseded')",
            &[],
        )
        .await?;
    assert_eq!(
        (
            observed.get::<_, i64>(0),
            observed.get::<_, i64>(1),
            observed.get::<_, i64>(2),
            observed.get::<_, i64>(3)
        ),
        (2, 1, 0, 1)
    );
    db.execute(
        "INSERT INTO watch_tower.state_machine_definition(
            domain_id,machine_id,version,entity_key_field,initial_state,transitions,registered_by)
         VALUES ($1,'revision-retention',1,'','{}'::jsonb,$2,'fixture')",
        &[&domain,&json!([
            {"kind":"reading","input_kind":"record","record_operation":"created","when_cel":"true","to_state":"created"},
            {"kind":"reading","input_kind":"record","record_operation":"corrected","when_cel":"true","to_state":"corrected"}
        ])],
    ).await?;
    db.query_one(
        "SELECT revision FROM watch_tower.apply_record_change($1,$2,$3,1,now(),NULL,NULL,$4,false,'fixture')",
        &[&account,&domain,&record,&json!({"count":2})],
    ).await?;
    crate::state_machine::process_record_queue(&pool).await?;
    assert_eq!(db.query_one(
        "SELECT array_agg(event_key ORDER BY event_key) FROM watch_tower.state_machine_transition
         WHERE (subject_id,domain_id,machine_id)=($1,$2,'revision-retention')",
        &[&account,&domain],
    ).await?.get::<_,Vec<String>>(0),[format!("{record}:2")]);
    while let Some(work) = super::claim(&pool).await? {
        super::process(&pool,work).await?;
    }
    let replay = |revision| serde_json::to_vec(&json!({
        "domain_id":domain,"rule_id":"check","version":"first","subject_id":account,
        "record_id":record,"revision":revision
    }));
    assert!(super::replay(url,&replay(1)?).await.is_err());
    assert_eq!(super::replay(url,&replay(2)?).await?["recorded_result"]["count"],2);
    crate::rule_projection::project_pending(&pool).await?;
    assert_eq!(db.query_one(
        "SELECT array_agg(d.record_revision ORDER BY d.record_revision)
         FROM watch_tower.rule_result_delivery w JOIN watch_tower.rule_decision_result d USING(decision_id)
         WHERE w.status='delivered' AND d.record_id=$1",
        &[&record],
    ).await?.get::<_,Vec<i64>>(0),[2]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL in TIMETABLE_TEST_DATABASE_URL"]
async fn operator_alerts_include_each_rule_processing_stage() -> Result<()> {
    let db_fixture = crate::test_database::TestDatabase::new("TIMETABLE_TEST_DATABASE_URL").await?;
    let pool = crate::store::connect(db_fixture.url()).await?;
    subject(&pool, "audit-owner").await?;
    let (subject,domain,kind)=("audit-owner","audit-alerts","reading");
    let db=pool.get().await?;
    db.batch_execute(r#"
        CREATE FUNCTION public.audit_bad_delivery(jsonb) RETURNS bigint LANGUAGE plpgsql AS $$
        BEGIN RAISE check_violation USING MESSAGE='terminal fixture'; END $$;
        INSERT INTO watch_tower.rule_result_consumer(id,handler) VALUES('audit-consumer','public.audit_bad_delivery(jsonb)');
    "#).await?;
    crate::ingest::register_record_type(&pool,&json!({
        "domain_id":domain,"kind":kind,"unit":"entry","retention_seconds":86400,"schema":{"type":"object"}
    })).await?;
    let release=serde_json::to_vec(&json!({
        "domain_id":domain,"rule_id":"reading-rule","version":"1","record_types":[kind],
        "actor":"fixture","result_cel":"{'count':data.count}","result_consumer":"audit-consumer"
    }))?;
    super::stage(db_fixture.url(),&release).await?;
    super::publish(db_fixture.url(),&release).await?;
    let record=crate::ingest::write_record(&pool,subject,"fixture",&json!({
        "domain_id":domain,"record_type":kind,"operation":"create_record","request_key":"r1",
        "occurred_at":chrono::DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap(),"payload":{"count":1}
    })).await?;
    let id=record["id"].as_str().context("record ID")?;
    let work=super::claim(&pool).await?.context("claim")?;
    super::process(&pool,work).await?;
    crate::rule_projection::project_pending(&pool).await?;
    db.execute("INSERT INTO watch_tower.record_rule_failure(subject_id,domain_id,record_id,revision,
                reason_code,last_error_code,attempts)
        VALUES($1,$2,$3,1,'invalid_rule_definition','invalid_rule_definition',1)",&[&subject,&domain,&id]).await?;
    assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.rule_result_delivery WHERE status='failed' AND last_error_code='23514'",&[]).await?.get::<_,i64>(0),1);
    assert_eq!(db.query_one("SELECT count(*) FROM watch_tower.record_rule_failure",&[]).await?.get::<_,i64>(0),1);
    db.execute("UPDATE watch_tower.rule_evaluation_queue SET status='failed',last_error_code='fixture-evaluation'
                WHERE record_id=$1", &[&id]).await?;
    let alert=crate::store::list_followup_delivery_alerts(&pool,&json!({})).await?;
    let evaluation=alert["rule_evaluation_alerts"].as_array().context("evaluation alerts")?;
    assert_eq!(evaluation.len(),1);
    assert_eq!(evaluation[0]["last_error_code"],"fixture-evaluation");
    let stages=alert["rule_processing_alerts"].as_array().context("processing alerts")?;
    assert_eq!(stages.len(),3);
    for (stage,code) in [
        ("evaluation","fixture-evaluation"),("result_delivery","23514"),("state_application","invalid_rule_definition")
    ] {
        let item=stages.iter().find(|value| value["stage"]==stage).context("missing rule stage")?;
        assert_eq!(item["record_id"],id);
        assert_eq!(item["last_error_code"],code);
    }
    // All event failures and the state failure share a timestamp and must
    // still paginate by stable identity. The rule stages are included as well.
    db.batch_execute("
        UPDATE watch_tower.record_rule_failure SET failed_at='2025-01-01T00:00:00Z';
        INSERT INTO watch_tower.ingest_event_failure(stream_sequence,published_at,reason_code,attempts,failed_at)
        SELECT i,'2025-01-01T00:00:00Z','fixture',1,'2025-01-01T00:00:00Z'
        FROM generate_series(1,421) i;
        INSERT INTO watch_tower.followup_role(domain_id,role) VALUES ('audit-alerts','reviewer');
        INSERT INTO watch_tower.followup_request
          (idempotency_key,subject_id,domain_id,adapter_id,record_id,reason_code,role,urgency,created_at)
        SELECT 'page-'||i,'audit-owner','audit-alerts','fixture','fixture-'||i,'fixture','reviewer','routine','2025-01-01T00:00:00Z'
        FROM generate_series(1,205) i;
    ").await?;
    db.batch_execute("
        UPDATE watch_tower.rule_result_delivery
           SET status='waiting',available_at=now(),last_error_code=NULL,failed_at=NULL;
        INSERT INTO watch_tower.rule_evaluation_queue
          (domain_id,subject_id,record_id,record_revision,rule_id,rule_version,status,created_at,lease_until)
        SELECT domain_id,subject_id,'late-failure',record_revision,rule_id,rule_version,
               'claimed','2024-01-01T00:00:00Z',now()+interval '1 hour'
        FROM watch_tower.rule_evaluation_queue LIMIT 1;
    ").await?;
    let mut args=json!({});
    let mut seen=std::collections::BTreeSet::new();
    for (index,expected) in [200,200,25].into_iter().enumerate() {
        let page=crate::store::list_followup_delivery_alerts(&pool,&args).await?;
        let rows=page["processing_alerts"].as_array().context("processing page")?;
        assert_eq!(rows.len(),expected);
        assert!(rows.iter().all(|row| seen.insert(row.to_string())));
        args=json!({"processing_cursor":page["processing_next_cursor"]});
        assert_eq!(page["processing_truncated"],expected==200);
        if index==0 {
            db.execute("UPDATE watch_tower.rule_evaluation_queue
                        SET status='failed',completed_at=clock_timestamp(),last_error_code='late-evaluation'
                        WHERE record_id='late-failure'",&[]).await?;
            crate::rule_projection::project_pending(&pool).await?;
        }
        if index==2 {
            assert!(rows.iter().any(|row| row["record_id"]=="late-failure"));
            assert!(rows.iter().any(|row| row["stage"]=="result_delivery" && row["last_error_code"]=="23514"));
        }
    }
    assert_eq!(seen.len(),425);
    assert!(args["processing_cursor"].is_null());

    let first=crate::store::list_followup_delivery_alerts(&pool,&json!({})).await?;
    let second=crate::store::list_followup_delivery_alerts(
        &pool,&json!({"workflow_cursor":first["workflow_next_cursor"]}),
    ).await?;
    assert_eq!(first["alerts"].as_array().context("workflow page")?.len(),200);
    assert_eq!(second["alerts"].as_array().context("last workflow page")?.len(),5);
    let workflow_keys: std::collections::BTreeSet<&str> = [&first,&second].into_iter()
        .flat_map(|page| page["alerts"].as_array().into_iter().flatten())
        .filter_map(|row| row["idempotency_key"].as_str())
        .collect();
    assert_eq!(workflow_keys.len(),205);
    assert!(second["workflow_next_cursor"].is_null());
    assert!(crate::store::list_followup_delivery_alerts(&pool,&json!({"processing_cursor":"!"})).await.is_err());
    Ok(())
}
