mod auth;
mod ingest;
mod jetstream;
mod provision;
mod public_ingress;
mod pagination;
mod domain_release;
mod measure;
mod sharing;
mod workload;
mod data_quality;
mod data_lineage;
mod historical_records;
mod data_portability;
mod data_flow;
mod execution_grants;
#[cfg(test)]
mod data_patterns_tests;
#[cfg(test)]
mod follow_on_tests;
#[cfg(test)]
mod runtime_pattern_tests;
mod record_disposal;
mod record_files;
mod record_journal_consumers;
mod rule_projection;
mod rules;
mod runtime;
mod series;
mod settings;
mod state_machine;
mod storage_failure;
mod store;
mod timetable;
mod unified_mcp;

#[cfg(test)]
mod test_database;

use std::{env, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{ensure, Context, Result};
use axum::{
    extract::{ConnectInfo, DefaultBodyLimit},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};

#[tokio::main]
async fn main() -> Result<()> {
    let command = env::args().nth(1);
    if command.as_deref() == Some("migrate-database") {
        let url = settings::secret("WATCH_TOWER_DATABASE_URL")?;
        let pool = store::database_pool(&url)?;
        let mut client = pool.get().await.context("connecting as database migrator")?;
        watch_tower_core::database::initialize_database(&mut client).await?;
        return Ok(());
    }
    if let Some(file_command @ ("cleanup-record-files" | "verify-record-files")) = command.as_deref() {
        let root = record_files::storage_root().await?.context("set WATCH_TOWER_FILES_DIR")?;
        let database_url = settings::secret("WATCH_TOWER_DATABASE_URL")?;
        if file_command == "verify-record-files" {
            let pool = store::database_pool(&database_url)?;
            let report = record_files::verify(&pool, &root).await?;
            println!("{report}");
            anyhow::ensure!(report["error_count"] == 0, "record file verification failed");
            return Ok(());
        }
        let pool = store::connect(&database_url).await?;
        record_files::reap(&pool, &root).await?;
        let pending: i64 = pool.get().await?.query_one(
            "SELECT count(*) FROM watch_tower.record_file_deletion", &[],
        ).await?.get(0);
        println!("{}", serde_json::json!({"pending_files":pending}));
        return Ok(());
    }
    if let Some(
        command @ ("provision-person"
        | "revoke-consent"
        | "revoke-identity"
        | "grant-role"
        | "revoke-role"
        | "grant-followup-role"
        | "revoke-followup-role"
        | "register-followup-role"
        | "erase-record"
        | "erase-subject"
        | "export-erasure-manifest"
        | "reapply-erasure-manifest"
        | "stage-rule"
        | "publish-rule"
        | "simulate-rule"
        | "compare-rule-release"
        | "check-domain-release"
        | "activate-domain-release"
        | "set-data-sharing"
        | "track-external-copy"
        | "replay-rule-decision"
        | "set-record-source-priority"),
    ) = command.as_deref()
    {
        return provision::run_from_stdin(command).await;
    }
    ensure!(command.is_none(), "unknown Watch Tower operator command");
    let database_url = settings::secret("WATCH_TOWER_DATABASE_URL")?;
    let read_token = token("WATCH_TOWER_SERVICE_READ_TOKEN")?;
    let control_token = token("WATCH_TOWER_SERVICE_CONTROL_TOKEN")?;
    ensure!(
        read_token != control_token,
        "read and control tokens must differ"
    );
    let bind = env::var("WATCH_TOWER_BIND_ADDRESS")
        .unwrap_or_else(|_| "127.0.0.1:17842".to_owned())
        .parse::<SocketAddr>()
        .context("invalid WATCH_TOWER_BIND_ADDRESS")?;
    let public_bind = match env::var("WATCH_TOWER_PUBLIC_BIND_ADDRESS") {
        Ok(value) => Some(value.parse::<SocketAddr>().context("invalid WATCH_TOWER_PUBLIC_BIND_ADDRESS")?),
        Err(env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let public_listener = if let Some(public_bind) = public_bind {
        Some(tokio::net::TcpListener::bind(public_bind).await?)
    } else {
        None
    };
    let authenticator = Arc::new(auth::Authenticator::from_env(
        read_token.clone(),
        control_token.clone(),
        bind.ip().is_loopback(),
    )?);

    let policy_pool = store::connect(&database_url).await?;
    if env::var("WATCH_TOWER_TIMESCALE_REQUIRED").as_deref() == Ok("1") {
        let client = policy_pool.get().await?;
        ensure!(
            client
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='timescaledb')",
                    &[]
                )
                .await?
                .get::<_, bool>(0),
            "WATCH_TOWER_TIMESCALE_REQUIRED=1 but TimescaleDB is not installed in the database"
        );
    }
    let generic_ingest_enabled = settings::optional_secret("WATCH_TOWER_NATS_URL")?.is_some();
    if generic_ingest_enabled {
        jetstream::replica_count()?;
        jetstream::supervise_writer(policy_pool.clone());
    }
    let record_rules = policy_pool.clone();
    runtime::periodic(Duration::from_secs(2), move || {
        let db = record_rules.clone();
        async move {
            let result = state_machine::process_record_queue(&db).await;
            runtime::record_rule_probe(runtime::RuleStage::StateApplication,result.is_ok());
            if let Err(error) = result {
                eprintln!("record rule queue failed: {error:#}");
            }
        }
    });
    rules::start_worker(policy_pool.clone());
    let rule_projection_pool = policy_pool.clone();
    runtime::periodic(Duration::from_secs(2), move || {
        let db = rule_projection_pool.clone();
        async move {
            let result = rule_projection::project_pending(&db).await;
            runtime::record_rule_probe(runtime::RuleStage::ResultProjection,result.is_ok());
            if let Err(error) = result {
                eprintln!("rule result projection failed: {error:#}");
            }
        }
    });
    {
        let policy_pool = policy_pool.clone();
        runtime::periodic(Duration::from_secs(60), move || {
            let policy_pool = policy_pool.clone();
            async move {
                match store::monitor_followup_deadlines(&policy_pool).await {
                    Ok(count) if count > 0 => {
                        eprintln!("marked {count} overdue Workflow acknowledgements")
                    }
                    Ok(_) => {}
                    Err(error) => eprintln!("follow-up deadline monitor failed: {error:#}"),
                }
            }
        });
    }
    let data_flow_db = policy_pool.clone();
    runtime::periodic(Duration::from_secs(60), move || {
        let db=data_flow_db.clone();
        async move {
            if let Err(error)=data_flow::maintain(&db).await {
                eprintln!("data flow maintenance failed: {error:#}");
            }
        }
    });
    let ingest_db = policy_pool.clone();
    runtime::periodic(Duration::from_secs(60), move || {
        let db = ingest_db.clone();
        async move {
            if let Err(error) = jetstream::purge_expired(&db).await {
                eprintln!("generic event retention failed: {error:#}");
            }
        }
    });
    let processing_db = policy_pool.clone();
    runtime::periodic(Duration::from_secs(60), move || {
        let db = processing_db.clone();
        async move {
            if let Err(error) = runtime::purge_processing_metadata(&db).await {
                eprintln!("processing metadata retention failed: {error:#}");
            }
        }
    });
    let series_db = policy_pool.clone();
    runtime::periodic(Duration::from_secs(60), move || {
        let db = series_db.clone();
        async move {
            if let Err(error) = series::purge_expired(&db).await {
                eprintln!("sample series retention failed: {error:#}");
            }
        }
    });
    let domain_record_db = policy_pool.clone();
    runtime::periodic(Duration::from_secs(60), move || {
        let db = domain_record_db.clone();
        async move {
            if let Err(error) = timetable::domain_records::purge_expired(&db).await {
                eprintln!("domain record retention failed: {error:#}");
            }
        }
    });
    let files = if let Some(root) = record_files::storage_root().await? {
        let db = policy_pool.clone();
        let cleanup_root = root.clone();
        runtime::periodic(Duration::from_secs(30), move || {
            let db = db.clone();
            let root = cleanup_root.clone();
            async move {
                if let Err(error) = record_files::reap(&db, &root).await {
                    eprintln!("record file cleanup failed: {error:#}");
                }
            }
        });
        unified_mcp::files_router(policy_pool.clone(), authenticator.clone(), root)
    } else {
        Router::new()
    };
    let app = api_router(policy_pool, authenticator.clone(), control_token, generic_ingest_enabled).merge(files);
    eprintln!(
        "Health Watch Tower MCP listening on http://{}/mcp",
        listener.local_addr()?
    );
    let shutdown = async {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            if let Ok(mut terminate) = signal(SignalKind::terminate()) {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {},
                    _ = terminate.recv() => {},
                }
                return;
            }
        }
        let _ = tokio::signal::ctrl_c().await;
    };
    if let Some(public_listener) = public_listener {
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let stop_task = tokio::spawn(async move {
            shutdown.await;
            let _ = stop.send(true);
        });
        let mut private_stopped = stopped.clone();
        let mut public_stopped = stopped;
        let public = public_ingress::restrict(app.clone(), authenticator);
        eprintln!("Watch Tower public API listening on {}", public_listener.local_addr()?);
        let result = tokio::try_join!(
            async {
                axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
                    .with_graceful_shutdown(async move { let _ = private_stopped.changed().await; })
                    .await
            },
            async {
                axum::serve(public_listener, public.into_make_service_with_connect_info::<SocketAddr>())
                    .with_graceful_shutdown(async move { let _ = public_stopped.changed().await; })
                    .await
            },
        );
        stop_task.abort();
        result?;
    } else {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
            .with_graceful_shutdown(shutdown)
            .await?;
    }
    Ok(())
}

fn api_router(
    policy_pool: deadpool_postgres::Pool,
    authenticator: Arc<auth::Authenticator>,
    control_token: String,
    event_ingest: bool,
) -> Router {
    let app = Router::new()
        .route(
            "/healthz",
            get(|| async { Json(serde_json::json!({"status":"ok"})) }),
        )
        .route("/readyz", get({
            let pool = policy_pool.clone();
            let authenticator = authenticator.clone();
            move || {
                let pool = pool.clone();
                let authenticator = authenticator.clone();
                async move {
                    let database = async {
                        tokio::time::timeout(Duration::from_secs(1), async {
                            pool.get().await.ok()?.query_one("SELECT 1", &[]).await.ok()
                        }).await.is_ok_and(|row| row.is_some())
                    };
                    let (database,(broker,writer),authorization) = tokio::join!(
                        database, jetstream::readiness(event_ingest), authenticator.read_authorization_ready()
                    );
                    let rules = runtime::rules_ready();
                    let status = if database { axum::http::StatusCode::OK }
                        else { axum::http::StatusCode::SERVICE_UNAVAILABLE };
                    (status, Json(serde_json::json!({
                        "status":if !database {"unavailable"} else if event_ingest && !(broker && writer) || !rules || authorization == Some(false) {"degraded"} else {"ready"},
                        "capabilities":{"read_storage":database,"read_authorization":authorization,"event_ingest":if event_ingest {Some(database && broker && writer)} else {None},
                            "event_writer":if event_ingest {Some(writer)} else {None},"rule_processing":database && rules,
                            "backfill_concurrency":workload::effective_backfill_limit()}
                    }))).into_response()
                }
            }
        }))
        .route(
            "/.well-known/oauth-protected-resource",
            get({
                let authenticator = authenticator.clone();
                move || {
                    let metadata = authenticator.protected_resource_metadata();
                    async move {
                        metadata.map(Json).map_or_else(
                            || axum::http::StatusCode::NOT_FOUND.into_response(),
                            |body| body.into_response(),
                        )
                    }
                }
            }),
        )
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get({
                let authenticator = authenticator.clone();
                move || {
                    let metadata = authenticator.protected_resource_metadata();
                    async move {
                        metadata.map(Json).map_or_else(
                            || axum::http::StatusCode::NOT_FOUND.into_response(),
                            |body| body.into_response(),
                        )
                    }
                }
            }),
        )
        .route(
            "/mcp",
            post({
                let policy_pool = policy_pool.clone();
                let authenticator = authenticator.clone();
                move |ConnectInfo(peer): ConnectInfo<SocketAddr>,
                      headers: axum::http::HeaderMap,
                      axum::Json(message): axum::Json<serde_json::Value>| {
                    let policy_pool = policy_pool.clone();
                    let authenticator = authenticator.clone();
                    async move {
                        unified_mcp::handle(
                            policy_pool,
                            authenticator,
                            peer,
                            headers,
                            message,
                        )
                        .await
                    }
                }
            })
            .layer(DefaultBodyLimit::max(6 * 1024 * 1024)),
        );
    app.merge(ingest::router(policy_pool, control_token, event_ingest))
}

fn token(name: &str) -> Result<String> {
    let value = settings::secret(name)?;
    ensure!(
        value.len() >= 32,
        "{name} must contain at least 32 characters"
    );
    Ok(value)
}
