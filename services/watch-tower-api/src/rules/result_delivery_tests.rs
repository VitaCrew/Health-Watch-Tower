use anyhow::{Context, Result};
use chrono::Utc;
use deadpool_postgres::Pool;
use serde_json::json;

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
               ('review-retry','public.review_retry_result(jsonb)');
        INSERT INTO watch_tower.rule_result_consumer(id,handler,ready_check)
        VALUES ('review-unready','public.review_good_result(jsonb)','public.review_bad_readiness(text,text,text,jsonb)');
    "#).await?;
    for (domain, consumer) in [
        ("review-first", "review-bad"),
        ("review-unready", "review-unready"),
        ("review-retry", "review-retry"),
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
    Ok(())
}
