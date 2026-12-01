use anyhow::{ensure, Context, Result};
use tokio_postgres::{Client, GenericClient};

const SCHEMA: &str = include_str!("../migrations/bootstrap-v200.sql");
const SERIES_POLICY: &str = include_str!("../migrations/series-policy.sql");

/// Create the current shared schema once, or verify an existing installation.
pub async fn initialize_database(client: &mut Client) -> Result<()> {
    let tx = client.transaction().await?;
    tx.query_one("SELECT pg_advisory_xact_lock(17842, 1)", &[])
        .await?;
    let layout = tx
        .query_one(
            "SELECT to_regnamespace('watch_tower') IS NULL,
                to_regclass('watch_tower.schema_migration') IS NOT NULL",
            &[],
        )
        .await?;
    if layout.get::<_, bool>(0) {
        tx.batch_execute(SCHEMA)
            .await
            .context("installing the current Watch Tower schema")?;
        tx.batch_execute(SERIES_POLICY)
            .await
            .context("installing shared series access and retention policy")?;
        tx.batch_execute(include_str!("../migrations/plan-actual-policy.sql"))
            .await.context("installing shared plan actual validation")?;
        tx.batch_execute(include_str!("../migrations/record-rule-failure.sql"))
            .await.context("installing record rule failure tracking")?;
    } else {
        ensure!(layout.get::<_, bool>(1), "Watch Tower requires a current schema or an empty database");
        let current: bool = tx
            .query_one(
                "SELECT ((SELECT max(version) FROM watch_tower.schema_migration) = 200
                    AND to_regprocedure('watch_tower.validate_event_plan_actual(text,text,text,text,text,text,timestamp with time zone)') IS NOT NULL
                    AND to_regclass('watch_tower.timetable_plan_completion') IS NOT NULL
                    AND to_regprocedure('watch_tower.release_expired_plan_actuals(text,text,text)') IS NOT NULL
                    AND to_regprocedure('watch_tower.ingestion_time_allows(timestamp with time zone,timestamp with time zone,interval,timestamp with time zone)') IS NOT NULL
                    AND to_regclass('watch_tower.ingest_event_failure') IS NOT NULL
                    AND EXISTS (SELECT FROM pg_attribute
                        WHERE attrelid=to_regclass('watch_tower.ingest_event_key')
                          AND attname='storage_failed_at' AND NOT attisdropped)
                    AND to_regprocedure('watch_tower.state_input_invalidations(text,text,text,text,text,boolean)') IS NOT NULL
                    AND to_regprocedure('watch_tower.state_record_input_invalid_reason(text,text,text,text)') IS NOT NULL
                    AND EXISTS (SELECT FROM pg_attribute
                        WHERE attrelid=to_regclass('watch_tower.state_machine_transition')
                          AND attname='depends_on_previous_state' AND NOT attisdropped)
                    AND to_regclass('watch_tower.retained_record') IS NOT NULL
                    AND to_regclass('watch_tower.retained_record_revision') IS NOT NULL
                    AND to_regprocedure('watch_tower.goal_period_bounds(date,date,text,text)') IS NOT NULL
                    AND to_regprocedure('watch_tower.followup_invalid_reason(text)') IS NOT NULL
                    AND to_regprocedure('watch_tower.lock_retained_series_parent(text,text,text)') IS NOT NULL
                    AND EXISTS (SELECT FROM pg_attribute
                        WHERE attrelid=to_regclass('watch_tower.rule_result_delivery')
                          AND attname='failure_reason' AND NOT attisdropped)
                    AND EXISTS (SELECT FROM pg_attribute
                        WHERE attrelid=to_regclass('watch_tower.rule_evaluation_queue')
                          AND attname='failure_reason' AND NOT attisdropped)
                    AND EXISTS (SELECT FROM pg_attribute
                        WHERE attrelid=to_regclass('watch_tower.record_rule_failure')
                          AND attname='last_error_code' AND NOT attisdropped)
                    AND to_regprocedure('watch_tower.cancel_followup(bigint,text,bigint,boolean)') IS NOT NULL) IS TRUE",
                &[],
            )
            .await?
            .get(0);
        ensure!(current, "Watch Tower requires a current schema or an empty database");
    }
    let has_connections: bool = tx
        .query_one("SELECT to_regclass('watch_tower.data_connection') IS NOT NULL", &[])
        .await?
        .get(0);
    if !has_connections {
        tx.batch_execute(include_str!("../migrations/data-connections.sql"))
            .await
            .context("installing data connection lifecycle")?;
    }
    let has_source_overview: bool = tx
        .query_one("SELECT to_regclass('watch_tower.data_source_status') IS NOT NULL", &[])
        .await?
        .get(0);
    if !has_source_overview {
        tx.batch_execute(include_str!("../migrations/data-source-overview.sql"))
            .await
            .context("installing data source status and series storage timestamps")?;
    }
    let has_mqtt_binding: bool = tx
        .query_one("SELECT to_regclass('watch_tower.mqtt_source_binding') IS NOT NULL", &[])
        .await?
        .get(0);
    if !has_mqtt_binding {
        tx.batch_execute(include_str!("../migrations/mqtt-source-binding.sql"))
            .await
            .context("installing scoped MQTT bindings")?;
    }
    let has_broker_state: bool = tx.query_one(
        "SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid='watch_tower.mqtt_source_binding'::regclass
                        AND attname='broker_requested' AND NOT attisdropped)", &[],
    ).await?.get(0);
    if !has_broker_state {
        tx.batch_execute(include_str!("../migrations/mqtt-broker-state.sql"))
            .await.context("installing MQTT broker reconciliation state")?;
    }
    let has_correction_approvals: bool = tx
        .query_one("SELECT to_regclass('watch_tower.record_correction_proposal') IS NOT NULL", &[])
        .await?
        .get(0);
    if !has_correction_approvals {
        tx.batch_execute(include_str!("../migrations/record-correction-approval.sql"))
            .await
            .context("installing record correction approvals")?;
    }
    let has_queue_receipts: bool = tx.query_one(
        "SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid='watch_tower.ingest_event_key'::regclass
                        AND attname='queued_at' AND NOT attisdropped)", &[],
    ).await?.get(0);
    if !has_queue_receipts {
        tx.batch_execute(include_str!("../migrations/event-queue-receipts.sql"))
            .await.context("installing event queue receipts")?;
    }
    tx.commit().await?;
    Ok(())
}

/// Remove bounded batches from the shared sample and idempotency ledgers.
pub async fn purge_expired_series(db: &impl GenericClient) -> Result<()> {
    db.execute(
        "WITH expired AS (
           SELECT s.tableoid,s.ctid FROM watch_tower.series_sample s
           JOIN watch_tower.series_profile p USING(domain_id,kind)
           WHERE s.occurred_at<watch_tower.retention_cutoff(p.retention)
           ORDER BY s.occurred_at LIMIT 2000 FOR UPDATE OF s SKIP LOCKED
         ) DELETE FROM watch_tower.series_sample s USING expired e WHERE (s.tableoid,s.ctid)=(e.tableoid,e.ctid)",
        &[],
    ).await?;
    db.execute(
        "WITH expired AS (
           SELECT b.ctid FROM watch_tower.series_batch b JOIN watch_tower.series_profile p USING(domain_id,kind)
           WHERE b.recorded_at<watch_tower.retention_cutoff(p.retention)-interval '5 minutes'
           ORDER BY b.recorded_at LIMIT 2000 FOR UPDATE OF b SKIP LOCKED
         ) DELETE FROM watch_tower.series_batch b USING expired e WHERE b.ctid=e.ctid",
        &[],
    ).await?;
    Ok(())
}
