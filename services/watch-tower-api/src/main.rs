mod auth;
mod ingest;
mod jetstream;
mod provision;
mod record_disposal;
mod record_journal_consumers;
mod rule_projection;
mod rules;
mod runtime;
mod series;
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
        | "replay-rule-decision"
        | "set-record-source-priority"),
    ) = command.as_deref()
    {
        return provision::run_from_stdin(command).await;
    }
    ensure!(command.is_none(), "unknown Watch Tower operator command");
    let database_url = env::var("WATCH_TOWER_DATABASE_URL")
        .context("set WATCH_TOWER_DATABASE_URL to the shared Watch Tower PostgreSQL database")?;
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
    let generic_ingest_enabled = env::var("WATCH_TOWER_NATS_URL")
        .is_ok_and(|url| !url.trim().is_empty());
    if generic_ingest_enabled {
        jetstream::start_writer(policy_pool.clone()).await?;
    }
    let record_rules = policy_pool.clone();
    runtime::periodic(Duration::from_secs(2), move || {
        let db = record_rules.clone();
        async move {
            if let Err(error) = state_machine::process_record_queue(&db).await {
                eprintln!("record rule queue failed: {error:#}");
            }
        }
    });
    rules::start_worker(policy_pool.clone());
    let rule_projection_pool = policy_pool.clone();
    runtime::periodic(Duration::from_secs(2), move || {
        let db = rule_projection_pool.clone();
        async move {
            if let Err(error) = rule_projection::project_pending(&db).await {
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
    let ingest_db = policy_pool.clone();
    runtime::periodic(Duration::from_secs(60), move || {
        let db = ingest_db.clone();
        async move {
            if let Err(error) = jetstream::purge_expired(&db).await {
                eprintln!("generic event retention failed: {error:#}");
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
    let app = api_router(policy_pool, authenticator, control_token, generic_ingest_enabled);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    eprintln!(
        "Health Watch Tower MCP listening on http://{}/mcp",
        listener.local_addr()?
    );
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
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
    let value = env::var(name).with_context(|| format!("set {name}"))?;
    ensure!(
        value.len() >= 32,
        "{name} must contain at least 32 characters"
    );
    Ok(value)
}
