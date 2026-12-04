use anyhow::{ensure, Context, Result};
use tokio_postgres::{Client, GenericClient};

const SCHEMA: &str = include_str!("../migrations/bootstrap-v200.sql");
const SERIES_POLICY: &str = include_str!("../migrations/series-policy.sql");

/// Create the current shared schema once, or verify an existing installation.
pub async fn initialize_database(client: &mut Client) -> Result<()> {
    prepare_database(client, true).await
}

/// Check the installed schema without creating objects or changing the ledger.
pub async fn verify_database(client: &mut Client) -> Result<()> {
    prepare_database(client, false).await
}

async fn prepare_database(client: &mut Client, apply: bool) -> Result<()> {
    let tx = client.build_transaction().read_only(!apply).start().await?;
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
        ensure!(apply, "Super Planet schema is missing; run migrate-database");
        tx.batch_execute(SCHEMA)
            .await
            .context("installing the current Super Planet schema")?;
        tx.batch_execute(SERIES_POLICY)
            .await
            .context("installing shared series access and retention policy")?;
        tx.batch_execute(include_str!("../migrations/plan-actual-policy.sql"))
            .await.context("installing shared plan actual validation")?;
        tx.batch_execute(include_str!("../migrations/record-rule-failure.sql"))
            .await.context("installing record rule failure tracking")?;
    } else {
        ensure!(layout.get::<_, bool>(1), "Super Planet requires a current schema or an empty database");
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
        ensure!(current, "Super Planet requires a current schema or an empty database");
    }
    let has_connections: bool = tx
        .query_one("SELECT to_regclass('watch_tower.data_connection') IS NOT NULL", &[])
        .await?
        .get(0);
    if !has_connections {
        ensure!(apply, "data connection migration is missing");
        tx.batch_execute(include_str!("../migrations/data-connections.sql"))
            .await
            .context("installing data connection lifecycle")?;
    }
    let has_source_overview: bool = tx
        .query_one("SELECT to_regclass('watch_tower.data_source_status') IS NOT NULL", &[])
        .await?
        .get(0);
    if !has_source_overview {
        ensure!(apply, "data source overview migration is missing");
        tx.batch_execute(include_str!("../migrations/data-source-overview.sql"))
            .await
            .context("installing data source status and series storage timestamps")?;
    }
    let has_mqtt_binding: bool = tx
        .query_one("SELECT to_regclass('watch_tower.mqtt_source_binding') IS NOT NULL", &[])
        .await?
        .get(0);
    if !has_mqtt_binding {
        ensure!(apply, "MQTT source binding migration is missing");
        tx.batch_execute(include_str!("../migrations/mqtt-source-binding.sql"))
            .await
            .context("installing scoped MQTT bindings")?;
    }
    let has_broker_state: bool = tx.query_one(
        "SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid='watch_tower.mqtt_source_binding'::regclass
                        AND attname='broker_requested' AND NOT attisdropped)", &[],
    ).await?.get(0);
    if !has_broker_state {
        ensure!(apply, "MQTT broker state migration is missing");
        tx.batch_execute(include_str!("../migrations/mqtt-broker-state.sql"))
            .await.context("installing MQTT broker reconciliation state")?;
    }
    let has_correction_approvals: bool = tx
        .query_one("SELECT to_regclass('watch_tower.record_correction_proposal') IS NOT NULL", &[])
        .await?
        .get(0);
    if !has_correction_approvals {
        ensure!(apply, "record correction approvals migration is missing");
        tx.batch_execute(include_str!("../migrations/record-correction-approval.sql"))
            .await
            .context("installing record correction approvals")?;
    }
    let has_review_evidence: bool = tx.query_one(
        "SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid='watch_tower.record_correction_proposal'::regclass
                        AND attname='preview' AND NOT attisdropped)", &[],
    ).await?.get(0);
    if !has_review_evidence {
        ensure!(apply, "record correction evidence migration is missing");
        tx.batch_execute("ALTER TABLE watch_tower.record_correction_proposal
            ADD COLUMN preview jsonb NOT NULL DEFAULT 'null'::jsonb;
            UPDATE watch_tower.record_correction_proposal SET status='stale'
            WHERE status='pendingApproval';").await?;
    }
    let has_source_error_metadata: bool = tx.query_one(
        "SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid='watch_tower.ingest_source_failure'::regclass
                        AND attname='reason_code' AND NOT attisdropped)", &[],
    ).await?.get(0);
    if !has_source_error_metadata {
        ensure!(apply, "source error metadata migration is missing");
        tx.batch_execute("ALTER TABLE watch_tower.ingest_source_failure
            ADD COLUMN reason_code text NOT NULL DEFAULT 'source_request_failed',
            ADD COLUMN impact text NOT NULL DEFAULT 'request'
                CHECK (impact IN ('request','direct','batch_aborted'));").await?;
    }
    let has_queue_receipts: bool = tx.query_one(
        "SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid='watch_tower.ingest_event_key'::regclass
                        AND attname='queued_at' AND NOT attisdropped)", &[],
    ).await?.get(0);
    if !has_queue_receipts {
        ensure!(apply, "event queue receipt migration is missing");
        tx.batch_execute(include_str!("../migrations/event-queue-receipts.sql"))
            .await.context("installing event queue receipts")?;
    }
    if !tx.query_one("SELECT to_regclass('watch_tower.source_sync_window') IS NOT NULL", &[]).await?.get::<_,bool>(0) {
        ensure!(apply, "schema object source_sync_window is missing");
        tx.batch_execute(include_str!("../migrations/source-sync-coverage.sql")).await?;
    }
    if !tx.query_one("SELECT to_regclass('watch_tower.data_contract_version') IS NOT NULL", &[]).await?.get::<_,bool>(0) {
        ensure!(apply, "schema object data_contract_version is missing");
        tx.batch_execute(include_str!("../migrations/data-contract-versions.sql")).await?;
    }
    if !tx.query_one("SELECT to_regclass('watch_tower.source_sync_run') IS NOT NULL", &[]).await?.get::<_,bool>(0) {
        ensure!(apply, "schema object source_sync_run is missing");
        tx.batch_execute(include_str!("../migrations/data-patterns.sql")).await?;
    }
    if apply {
        tx.batch_execute("CREATE TABLE IF NOT EXISTS watch_tower.schema_change_ledger (
            id text PRIMARY KEY, sql_sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            verified_at timestamptz NOT NULL DEFAULT clock_timestamp())").await?;
    }
    apply_follow_on_migration(&tx, apply).await?;
    apply_runtime_migration(&tx, apply).await?;
    apply_data_flow_migration(&tx, apply).await?;
    apply_record_attachment_migration(&tx, apply).await?;
    apply_record_file_transfer_migration(&tx, apply).await?;
    apply_checked_schema_change(
        &tx,apply,"20261204-source-retained-activity",
        include_str!("../migrations/source-retained-activity.sql"),
        async {
            let defined: bool = tx.query_one(
                "SELECT to_regprocedure('watch_tower.source_retained_activity(text,text,text,text,text)') IS NOT NULL",
                &[],
            ).await?.get(0);
            ensure!(defined, "source retained activity function is missing");
            Ok(())
        },
    ).await?;
    apply_checked_schema_change(
        &tx,
        apply,
        "20261204-pending-ingest-event-storage",
        include_str!("../migrations/pending-ingest-event-storage.sql"),
        async {
            let defined: bool = tx.query_one(
                "SELECT to_regclass('watch_tower.pending_ingest_event_storage') IS NOT NULL",
                &[],
            ).await?.get(0);
            ensure!(defined, "pending ingest event storage view is missing");
            Ok(())
        },
    ).await?;
    apply_checked_schema_change(
        &tx,
        apply,
        "20261204-event-receipt-status",
        include_str!("../migrations/event-receipt-status.sql"),
        async {
            let defined: bool = tx.query_one(
                "SELECT to_regclass('watch_tower.retained_event_receipt_status') IS NOT NULL",
                &[],
            ).await?.get(0);
            ensure!(defined, "retained event receipt status view is missing");
            Ok(())
        },
    ).await?;
    apply_checked_schema_change(
        &tx,
        apply,
        "20261204-visible-record-revision",
        include_str!("../migrations/visible-record-revision.sql"),
        async {
            let defined: bool = tx.query_one(
                "SELECT to_regprocedure('watch_tower.visible_record_revision(text,text,text,bigint,jsonb)') IS NOT NULL",
                &[],
            ).await?.get(0);
            ensure!(defined, "visible record revision function is missing");
            Ok(())
        },
    ).await?;
    apply_checked_schema_change(
        &tx,
        apply,
        "20261204-active-subject-data-read",
        include_str!("../migrations/active-subject-data-read.sql"),
        async {
            let defined: bool = tx.query_one(
                "SELECT to_regclass('watch_tower.active_data_subject') IS NOT NULL",
                &[],
            ).await?.get(0);
            ensure!(defined, "active subject data view is missing");
            Ok(())
        },
    ).await?;
    apply_checked_schema_change(
        &tx,
        apply,
        "20261205-read-snapshot",
        include_str!("../migrations/read-snapshot.sql"),
        async {
            let defined: bool = tx.query_one(
                "SELECT to_regclass('watch_tower.read_snapshot') IS NOT NULL",
                &[],
            ).await?.get(0);
            ensure!(defined, "read snapshot table is missing");
            Ok(())
        },
    ).await?;
    apply_checked_schema_change(
        &tx,
        apply,
        "20261205-source-event-storage-evidence",
        include_str!("../migrations/source-event-storage-evidence.sql"),
        async {
            let defined: bool = tx.query_one(
                "SELECT to_regprocedure('watch_tower.source_event_storage_ready(text,text,text,text,timestamptz,timestamptz,text[],boolean)') IS NOT NULL",
                &[],
            ).await?.get(0);
            ensure!(defined, "source event storage evidence function is missing");
            Ok(())
        },
    ).await?;
    for (id, sql, verification) in [
        (
            "20261205-current-source-coverage",
            include_str!("../migrations/current-source-coverage.sql"),
            "SELECT to_regclass('watch_tower.current_source_event_coverage') IS NOT NULL",
        ),
        (
            "20261205-quality-review-expiry",
            include_str!("../migrations/quality-review-expiry.sql"),
            "SELECT EXISTS (SELECT FROM pg_attribute
             WHERE attrelid='watch_tower.ingest_event_key'::regclass
               AND attname='quality_review_expired_at' AND NOT attisdropped)",
        ),
        (
            "20261205-sharing-copy-policy-version",
            include_str!("../migrations/sharing-copy-policy-version.sql"),
            "SELECT EXISTS (SELECT FROM pg_attribute
             WHERE attrelid='watch_tower.data_sharing_policy'::regclass
               AND attname='policy_version' AND NOT attisdropped)
             AND EXISTS (SELECT FROM pg_attribute
             WHERE attrelid='watch_tower.external_copy'::regclass
               AND attname='sharing_policy_version' AND NOT attisdropped)",
        ),
        (
            "20261205-shared-record-age",
            include_str!("../migrations/shared-record-age.sql"),
            "SELECT to_regprocedure('watch_tower.shared_record_age_allows(timestamptz,integer)') IS NOT NULL",
        ),
    ] {
        apply_checked_schema_change(&tx, apply, id, sql, async {
            let valid: bool = tx.query_one(verification, &[]).await?.get(0);
            ensure!(valid, "schema change {id} verification failed");
            Ok(())
        }).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn apply_checked_schema_change(
    tx: &tokio_postgres::Transaction<'_>,
    apply: bool,
    id: &str,
    sql: &str,
    verify: impl std::future::Future<Output = Result<()>>,
) -> Result<()> {
    let sql = sql.replace("\r\n", "\n");
    let hash: String = tx.query_one(
        "SELECT encode(sha256(convert_to($1,'UTF8')),'hex')",
        &[&sql],
    ).await?.get(0);
    match tx.query_opt(
        "SELECT sql_sha256 FROM watch_tower.schema_change_ledger WHERE id=$1",
        &[&id],
    ).await? {
        Some(row) => ensure!(row.get::<_,String>(0)==hash, "schema change {id} SQL checksum changed"),
        None => {
            ensure!(apply, "schema change {id} is missing");
            tx.batch_execute(&sql).await.with_context(|| format!("applying schema change {id}"))?;
        }
    }
    verify.await?;
    if apply {
        tx.execute("INSERT INTO watch_tower.schema_change_ledger(id,sql_sha256) VALUES($1,$2)
            ON CONFLICT(id) DO UPDATE SET verified_at=clock_timestamp()", &[&id,&hash]).await?;
    }
    Ok(())
}

async fn apply_follow_on_migration(tx: &tokio_postgres::Transaction<'_>, apply: bool) -> Result<()> {
    const ID: &str = "20261201-follow-on-patterns";
    apply_checked_schema_change(tx,apply,ID,include_str!("../migrations/follow-on-patterns.sql"),async {
        let problems:Vec<String>=tx.query_one("SELECT ARRAY(
            SELECT requirements.name FROM (VALUES
              ('source_sync_run',to_regclass('watch_tower.source_sync_run') IS NOT NULL),
              ('source_sync_page',to_regclass('watch_tower.source_sync_page') IS NOT NULL),
              ('domain_data_release',to_regclass('watch_tower.domain_data_release') IS NOT NULL),
              ('record_source_bindings',to_regclass('watch_tower.record_source_bindings') IS NOT NULL),
              ('record_source_alias_record valid index',EXISTS(SELECT FROM pg_index WHERE indexrelid=to_regclass('watch_tower.record_source_alias_record') AND indisvalid)),
              ('alias erasure trigger',EXISTS(SELECT FROM pg_trigger WHERE tgrelid=to_regclass('watch_tower.record_erasure_tombstone')
                      AND tgname='erase_record_source_aliases' AND tgenabled IN ('O','A'))),
              ('external-copy revocation trigger',EXISTS(SELECT FROM pg_trigger WHERE tgrelid=to_regclass('watch_tower.record')
                      AND tgname='revoke_external_record_copies' AND tgenabled IN ('O','A'))),
              ('event_quality_policy foreign key',EXISTS(SELECT FROM pg_constraint WHERE conrelid=to_regclass('watch_tower.event_quality_policy') AND contype='f' AND convalidated)),
              ('source_record_change_receipt',to_regclass('watch_tower.source_record_change_receipt') IS NOT NULL),
              ('event_quality_decision',to_regclass('watch_tower.event_quality_decision') IS NOT NULL),
              ('source_value_map',to_regclass('watch_tower.source_value_map') IS NOT NULL),
              ('record_source_mapping_receipt',to_regclass('watch_tower.record_source_mapping_receipt') IS NOT NULL),
              ('followup_execution_grant',to_regclass('watch_tower.followup_execution_grant') IS NOT NULL)
            ) requirements(name, present) WHERE NOT requirements.present)",&[]).await?.get(0);
        ensure!(problems.is_empty(),"schema change {ID} verification failed: {}",problems.join(", "));
        Ok(())
    }).await
}

async fn apply_runtime_migration(tx: &tokio_postgres::Transaction<'_>, apply: bool) -> Result<()> {
    const ID: &str = "20261201-runtime-patterns";
    apply_checked_schema_change(tx,apply,ID,include_str!("../migrations/runtime-patterns.sql"),async {
        let valid: bool = tx.query_one("SELECT
             to_regclass('watch_tower.series_empty_window') IS NOT NULL
             AND to_regclass('watch_tower.source_rotation_receipt') IS NOT NULL
             AND to_regprocedure('watch_tower.source_token_matches(watch_tower.ingest_source,bytea)') IS NOT NULL
             AND EXISTS(SELECT FROM pg_index WHERE indexrelid=to_regclass('watch_tower.ingest_event_rotation_confirmed') AND indisvalid)
             AND EXISTS(SELECT FROM pg_attribute WHERE attrelid='watch_tower.timetable_plan'::regclass
                        AND attname='occurrence_skipped' AND NOT attisdropped)",&[]).await?.get(0);
        ensure!(valid,"schema change {ID} verification failed");
        Ok(())
    }).await
}

async fn apply_data_flow_migration(tx: &tokio_postgres::Transaction<'_>, apply: bool) -> Result<()> {
    const ID: &str = "20261201-data-flow-patterns";
    apply_checked_schema_change(tx,apply,ID,include_str!("../migrations/data-flow-patterns.sql"),async {
        let valid: bool = tx.query_one("SELECT NOT EXISTS(SELECT FROM unnest(ARRAY[
            'source_position_fence','source_freshness_policy','record_feed_entry','record_import_batch',
            'event_trace_id','event_count_bucket','record_validity','private_count_release'
            ]) names(name) WHERE to_regclass('watch_tower.'||names.name) IS NULL)
            AND NOT EXISTS(SELECT FROM (VALUES
                ('watch_tower.record_revision'::regclass,'publish_record_feed'),
                ('watch_tower.record'::regclass,'publish_record_feed_removal'),
                ('watch_tower.ingest_event'::regclass,'invalidate_event_count')
            ) required(rel,name)
            WHERE NOT EXISTS(SELECT FROM pg_trigger
                WHERE tgrelid=required.rel AND tgname=required.name AND tgenabled IN ('O','A')))",&[]).await?.get(0);
        ensure!(valid,"schema change {ID} verification failed");
        Ok(())
    }).await
}

async fn apply_record_attachment_migration(tx: &tokio_postgres::Transaction<'_>, apply: bool) -> Result<()> {
    const ID: &str = "20261203-record-attachments";
    apply_checked_schema_change(tx,apply,ID,include_str!("../migrations/record-attachments.sql"),async {
        let valid: bool = tx.query_one("SELECT to_regclass('watch_tower.record_file_deletion') IS NOT NULL
            AND to_regclass('watch_tower.record_revision_file') IS NOT NULL
            AND EXISTS(SELECT FROM pg_trigger WHERE tgrelid=to_regclass('watch_tower.record_file')
                AND tgname='queue_record_file_deletion' AND tgenabled IN ('O','A'))
            AND EXISTS(SELECT FROM pg_trigger WHERE tgrelid=to_regclass('watch_tower.record_revision')
                AND tgname='carry_record_revision_files' AND tgenabled IN ('O','A'))", &[]).await?.get(0);
        ensure!(valid, "schema change {ID} verification failed");
        Ok(())
    }).await
}

async fn apply_record_file_transfer_migration(tx: &tokio_postgres::Transaction<'_>, apply: bool) -> Result<()> {
    const ID: &str = "20261204-record-file-transfers";
    apply_checked_schema_change(tx,apply,ID,include_str!("../migrations/record-file-transfers.sql"),async {
        let valid: bool = tx.query_one(
            "SELECT (SELECT count(*) FROM pg_attribute
                    WHERE attrelid=to_regclass('watch_tower.record_file') AND NOT attisdropped
                      AND attname IN ('committed_offset','original_file_id','variant_role','variant_version'))=4
               AND (SELECT count(*) FROM pg_index
                    WHERE indexrelid IN (to_regclass('watch_tower.record_file_variant_version'),
                        to_regclass('watch_tower.record_file_variant_expiry')) AND indisvalid)=2",
            &[],
        ).await?.get(0);
        ensure!(valid,"schema change {ID} verification failed");
        Ok(())
    }).await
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
    db.execute(
        "WITH expired AS (
           SELECT w.ctid FROM watch_tower.series_empty_window w
           LEFT JOIN watch_tower.series_profile p USING(domain_id,kind)
           WHERE p.kind IS NULL OR w.window_end<greatest(now()-interval '8 days',watch_tower.retention_cutoff(p.retention))
           ORDER BY w.window_end LIMIT 2000 FOR UPDATE OF w SKIP LOCKED
         ) DELETE FROM watch_tower.series_empty_window w USING expired e WHERE w.ctid=e.ctid",
        &[],
    ).await?;
    Ok(())
}
