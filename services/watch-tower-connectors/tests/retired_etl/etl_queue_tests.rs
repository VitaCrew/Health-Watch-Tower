use super::*;

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database in WATCH_TOWER_TEST_DATABASE_URL"]
async fn wearable_sync_and_replay_queues_are_owned_by_connectors() -> anyhow::Result<()> {
    let url = std::env::var("WATCH_TOWER_TEST_DATABASE_URL")?;

    let connector_pool = watch_tower_connectors::store::connect_fixture(&url).await?;
    let connector_db = connector_pool.get().await?;
    let subject = "google-tcx-queue-fixture";
    connector_db
        .execute(
            "INSERT INTO watch_tower.subject(id,timezone) VALUES($1,'UTC')",
            &[&subject],
        )
        .await?;
    connector_db
        .execute(
            "INSERT INTO watch_tower_connectors.device_connection(subject_id,provider,state)
             VALUES($1,'google_health','synced')",
            &[&subject],
        )
        .await?;
    connector_db
        .execute(
            "INSERT INTO watch_tower_connectors.wearable_record
             (subject_id,provider,kind,source,source_id,started_at,ended_at,modified_at,payload)
             VALUES($1,'google_health','workout','Pixel Watch','123',now(),now(),now(),'{}')",
            &[&subject],
        )
        .await?;
    connector_db
        .execute(
            "INSERT INTO watch_tower_connectors.google_workout_tcx_queue(subject_id,source,source_id,fingerprint)
             VALUES($1,'Pixel Watch','123',decode(repeat('ab',32),'hex'))",
            &[&subject],
        )
        .await?;
    connector_db
        .execute(
            "UPDATE watch_tower_connectors.google_workout_tcx_queue SET attempts=2,next_attempt=now()+interval '3 minutes',
             job_id='90fd01e0-e5e6-4f73-b9d4-f7c0c6d512ce',leased_until=now()+interval '2 minutes'
             WHERE subject_id=$1",
            &[&subject],
        )
        .await?;
    let policy_pool = store::connect_fixture(&url).await?;
    let db = policy_pool.get().await?;
    let in_connector_schema: bool = db.query_one(
        "SELECT bool_and(to_regclass('watch_tower_connectors.'||name) IS NOT NULL
                     AND to_regclass('watch_tower.'||name) IS NULL)
           FROM unnest($1::text[]) AS queue(name)",
        &[&[
            "garmin_backfill",
            "garmin_pull_job",
            "google_workout_tcx_queue",
            "wearable_etl_run",
            "wearable_fit_job",
            "wearable_sync_schedule",
            "wearable_target_day",
            "wearable_webhook_document",
            "wearable_webhook_receipt",
            "withings_notify_cleanup",
        ].as_slice()],
    ).await?.get(0);
    assert!(in_connector_schema);
    let receipt = db
        .query_one(
            "SELECT q.attempts,q.job_id::text,q.leased_until>now(),
                    (SELECT count(*) FROM watch_tower_connectors.google_workout_tcx t WHERE t.subject_id=$1),
                    NOT EXISTS(SELECT 1 FROM information_schema.columns
                               WHERE table_schema='watch_tower_connectors' AND table_name='google_workout_tcx'
                               AND column_name IN ('fingerprint','attempts','next_attempt','job_id','leased_until'))
             FROM watch_tower_connectors.google_workout_tcx_queue q
             WHERE q.subject_id=$1 AND q.source='Pixel Watch' AND q.source_id='123'",
            &[&subject],
        )
        .await?;
    assert_eq!(receipt.get::<_, i32>(0), 2);
    assert_eq!(
        receipt.get::<_, String>(1),
        "90fd01e0-e5e6-4f73-b9d4-f7c0c6d512ce"
    );
    assert!(receipt.get::<_, bool>(2));
    assert_eq!(receipt.get::<_, i64>(3), 0);
    assert!(receipt.get::<_, bool>(4));
    let lease_columns = db.query_one(
        "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='watch_tower_connectors' AND table_name='withings_notify_cleanup' AND column_name='job_id'),
                EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='watch_tower_connectors' AND table_name='withings_notify_cleanup' AND column_name='leased_until'),
                EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='watch_tower_connectors' AND table_name='withings_notify_cleanup' AND column_name='attempts')",
        &[],
    ).await?;
    assert!(lease_columns.get::<_, bool>(0));
    assert!(lease_columns.get::<_, bool>(1));
    assert!(lease_columns.get::<_, bool>(2));
    Ok(())
}
