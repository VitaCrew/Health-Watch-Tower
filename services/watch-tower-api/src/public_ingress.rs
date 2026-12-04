use std::sync::Arc;

use axum::{
    extract::{Request, State},
    http::{header, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    Router,
};

use crate::auth::Authenticator;

pub(crate) fn restrict(app: Router, authenticator: Arc<Authenticator>) -> Router {
    app.layer(middleware::from_fn_with_state(authenticator, authorize))
}

async fn authorize(
    State(authenticator): State<Arc<Authenticator>>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    let published = matches!(
        path,
        "/healthz"
            | "/mcp"
            | "/.well-known/oauth-protected-resource"
            | "/.well-known/oauth-protected-resource/mcp"
            | "/ingest/v1/events"
            | "/ingest/v1/series"
            | "/ingest/v1/source"
            | "/ingest/v1/source/coverage"
            | "/ingest/v1/source/sync-runs"
            | "/ingest/v1/source/series-empty-window"
            | "/ingest/v1/connections/claim"
    ) || path.starts_with("/ingest/v1/connections/records/")
        || path.starts_with("/files/v1/");
    if !published {
        return StatusCode::NOT_FOUND.into_response();
    }

    let authorization = request.headers().get_all(header::AUTHORIZATION);
    let mut values = authorization.iter();
    if let Some(value) = values.next() {
        if values.next().is_some()
            || value
                .to_str()
                .ok()
                .and_then(|value| value.strip_prefix("Bearer "))
                .is_some_and(|bearer| authenticator.is_service_bearer(bearer))
        {
            return StatusCode::UNAUTHORIZED.into_response();
        }
    }

    next.run(request).await
}
