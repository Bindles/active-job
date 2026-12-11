use std::sync::Arc;

use active_job::Broker;
use axum::extract::{Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use subtle::ConstantTimeEq;

use crate::{Auth, Dashboard};

/// The bearer check for every route except `/`.
pub(crate) async fn require_token<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
    request: Request,
    next: Next,
) -> Response {
    let allowed = match &dashboard.auth {
        Auth::Open => true,
        Auth::Bearer(token) => {
            let given = request
                .headers()
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();

            let given = given
                .strip_prefix("Bearer ")
                .or_else(|| given.strip_prefix("bearer "))
                .unwrap_or_default();

            bool::from(given.as_bytes().ct_eq(token.as_bytes()))
        }
    };

    if allowed {
        next.run(request).await
    } else {
        unauthorized()
    }
}

fn unauthorized() -> Response {
    let mut response = (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({ "error": "unauthorized" })),
    )
        .into_response();

    response
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));

    response
}
