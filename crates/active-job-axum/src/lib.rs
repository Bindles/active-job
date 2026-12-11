//! Sidekiq-style dashboard for [`active_job`].
//!
//! One axum router over any [`Broker`]: stats, queues, scheduled, retry and
//! dead sets, plus the two repair actions. The JSON routes need
//! `Authorization: Bearer <token>`; `/` is a public read-only HTML page.
//!
//! ```ignore
//! use active_job::MemoryBroker;
//! use active_job_axum::{Auth, Dashboard};
//!
//! let app = Dashboard::new(MemoryBroker::new(), Auth::Bearer("secret".into())).router();
//! ```

mod auth;
mod html;
mod routes;

use std::sync::Arc;

use active_job::Broker;
use axum::extract::DefaultBodyLimit;
use axum::middleware;
use axum::routing::{delete, get, post};
use axum::Router;
use tracing::warn;

/// Who may read and change the queue.
#[derive(Clone, Debug)]
pub enum Auth {
    /// Require `Authorization: Bearer <token>`.
    Bearer(String),
    /// No check, chosen on purpose.
    Open,
}

/// The dashboard over one broker.
pub struct Dashboard<B> {
    pub(crate) broker: B,
    pub(crate) auth: Auth,
}

impl<B: Broker + 'static> Dashboard<B> {
    /// Serve `broker` behind `auth`.
    pub fn new(broker: B, auth: Auth) -> Self {
        if matches!(auth, Auth::Open) {
            warn!("active-job-axum: Auth::Open, every route is public");
        }

        Self { broker, auth }
    }

    /// The dashboard routes, ready to mount on any axum app.
    ///
    /// `/` is public and read-only; every other route needs the bearer token.
    pub fn router(self) -> Router {
        let state = Arc::new(self);

        let guarded = Router::new()
            .route("/stats", get(routes::stats::<B>))
            .route("/queues", get(routes::queues::<B>))
            .route("/scheduled", get(routes::scheduled::<B>))
            .route("/retries", get(routes::retries::<B>))
            .route("/dead", get(routes::dead::<B>))
            .route("/retries/{jid}/retry", post(routes::retry_now::<B>))
            .route("/retries/{jid}", delete(routes::delete_retry::<B>))
            .route("/dead/{jid}", delete(routes::delete_dead::<B>))
            .route_layer(middleware::from_fn_with_state(
                state.clone(),
                auth::require_token::<B>,
            ))
            .with_state(state.clone());

        let public = Router::new()
            .route("/", get(routes::index::<B>))
            .with_state(state);

        public
            .merge(guarded)
            .layer(DefaultBodyLimit::max(16 * 1024))
    }
}
