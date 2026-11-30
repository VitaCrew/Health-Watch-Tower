use axum::{
    extract::DefaultBodyLimit,
    routing::{get, head, post},
    Router,
};
use std::sync::Arc;

use crate::{
    garmin_push, google_health_webhooks, google_workout_tcx, mcp, wearable_fit, wearable_oauth,
    wearable_webhooks,
};

/// Historical provider callbacks and downloads for connector regression tests.
pub(crate) fn router(app: Arc<mcp::App>) -> Router {
    routes().with_state(app)
}

fn routes() -> Router<Arc<mcp::App>> {
    Router::new()
        .route(
            "/wearables/webhooks/garmin/{key}",
            post(garmin_push::receive).layer(DefaultBodyLimit::max(garmin_push::MAX_BODY)),
        )
        .route(
            "/wearables/webhooks/coros",
            get(wearable_webhooks::coros_probe).post(wearable_webhooks::coros_event),
        )
        .route(
            "/wearables/webhooks/withings/{key}",
            head(wearable_webhooks::withings_probe).post(wearable_webhooks::withings_event),
        )
        .route(
            "/wearables/webhooks/suunto/{key}",
            post(wearable_webhooks::suunto_event),
        )
        .route(
            "/wearables/webhooks/google_health",
            post(google_health_webhooks::receive),
        )
        .route(
            "/wearables/webhooks/intervals_icu",
            post(wearable_webhooks::intervals_event),
        )
        .route(
            "/wearables/webhooks/{provider}",
            get(wearable_webhooks::oura_challenge).post(wearable_webhooks::signed_event),
        )
        .route(
            "/wearables/oauth/{provider}/callback",
            get(wearable_oauth::callback),
        )
        .route("/wearables/connect", get(wearable_oauth::portal))
        .route("/wearables/portal.js", get(wearable_oauth::portal_script))
        .route("/wearables/portal.css", get(wearable_oauth::portal_style))
        .route(
            "/wearables/fit/{provider}/{activity}",
            get(wearable_fit::user_download),
        )
        .route(
            "/wearables/tcx/google_health/{activity}",
            get(google_workout_tcx::user_download),
        )
}

#[cfg(test)]
pub(crate) fn test_router(app: Arc<mcp::App>) -> Router {
    routes()
        .route(
            "/mcp/{surface}",
            post(mcp::handle).layer(DefaultBodyLimit::max(6 * 1024 * 1024)),
        )
        .route(
            "/internal/wearables/fit/{provider}/{activity}",
            get(wearable_fit::fixture_download),
        )
        .with_state(app)
}
