use std::collections::BTreeMap;
use std::sync::Arc;

use active_job::{Broker, Payload, Set, Stats};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};

use crate::html::index_page;
use crate::Dashboard;

/// How many jobs one JSON page holds.
const PAGE: usize = 50;

/// A failed dashboard call, with a JSON body the caller can read.
pub(crate) struct ApiError {
    status: StatusCode,
    message: &'static str,
}

impl ApiError {
    fn store(error: active_job::Error) -> Self {
        tracing::error!(%error, "active-job-axum: broker failed");

        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "broker error",
        }
    }

    fn not_found() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: "unknown job",
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(serde_json::json!({ "error": self.message })),
        )
            .into_response()
    }
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct PageQuery {
    page: Option<usize>,
}

impl PageQuery {
    fn offset(&self) -> usize {
        self.page.unwrap_or(1).saturating_sub(1) * PAGE
    }
}

#[derive(Serialize)]
pub(crate) struct StatsJson {
    processed: u64,
    failed: u64,
    queues: BTreeMap<String, u64>,
    scheduled: u64,
    retrying: u64,
    dead: u64,
}

impl From<Stats> for StatsJson {
    fn from(stats: Stats) -> Self {
        Self {
            processed: stats.processed,
            failed: stats.failed,
            queues: stats.queues,
            scheduled: stats.scheduled,
            retrying: stats.retrying,
            dead: stats.dead,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct QueueJson {
    name: String,
    size: u64,
}

#[derive(Serialize)]
pub(crate) struct QueuesJson {
    queues: Vec<QueueJson>,
}

#[derive(Serialize)]
pub(crate) struct JobJson {
    jid: String,
    class: String,
    queue: String,
    retry_count: Option<u32>,
    error_message: Option<String>,
}

impl From<&Payload> for JobJson {
    fn from(job: &Payload) -> Self {
        Self {
            jid: job.jid.clone(),
            class: job.class.clone(),
            queue: job.queue.clone(),
            retry_count: job.retry_count,
            error_message: job.error_message.clone(),
        }
    }
}

pub(crate) async fn index<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
) -> Result<Html<String>, ApiError> {
    let stats = dashboard.broker.stats().await.map_err(ApiError::store)?;
    let retries = dashboard
        .broker
        .list(Set::Retry, 0, PAGE)
        .await
        .map_err(ApiError::store)?;
    let dead = dashboard
        .broker
        .list(Set::Dead, 0, PAGE)
        .await
        .map_err(ApiError::store)?;

    Ok(Html(index_page(&stats, &retries, &dead)))
}

pub(crate) async fn stats<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
) -> Result<Json<StatsJson>, ApiError> {
    let stats = dashboard.broker.stats().await.map_err(ApiError::store)?;
    Ok(Json(stats.into()))
}

pub(crate) async fn queues<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
) -> Result<Json<QueuesJson>, ApiError> {
    let stats = dashboard.broker.stats().await.map_err(ApiError::store)?;

    let queues = stats
        .queues
        .into_iter()
        .map(|(name, size)| QueueJson { name, size })
        .collect();

    Ok(Json(QueuesJson { queues }))
}

pub(crate) async fn scheduled<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<JobJson>>, ApiError> {
    page(dashboard, Set::Scheduled, query).await
}

pub(crate) async fn retries<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<JobJson>>, ApiError> {
    page(dashboard, Set::Retry, query).await
}

pub(crate) async fn dead<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
    Query(query): Query<PageQuery>,
) -> Result<Json<Vec<JobJson>>, ApiError> {
    page(dashboard, Set::Dead, query).await
}

/// One JSON page of a set.
async fn page<B: Broker + 'static>(
    dashboard: Arc<Dashboard<B>>,
    set: Set,
    query: PageQuery,
) -> Result<Json<Vec<JobJson>>, ApiError> {
    let jobs = dashboard
        .broker
        .list(set, query.offset(), PAGE)
        .await
        .map_err(ApiError::store)?;

    let jobs = jobs.iter().map(JobJson::from).collect();

    Ok(Json(jobs))
}

pub(crate) async fn retry_now<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
    Path(jid): Path<String>,
) -> Result<StatusCode, ApiError> {
    let job = find(&dashboard.broker, Set::Retry, &jid)
        .await?
        .ok_or_else(ApiError::not_found)?;

    dashboard
        .broker
        .requeue(&job)
        .await
        .map_err(ApiError::store)?;

    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn delete_retry<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
    Path(jid): Path<String>,
) -> Result<StatusCode, ApiError> {
    remove(dashboard, Set::Retry, &jid).await
}

pub(crate) async fn delete_dead<B: Broker + 'static>(
    State(dashboard): State<Arc<Dashboard<B>>>,
    Path(jid): Path<String>,
) -> Result<StatusCode, ApiError> {
    remove(dashboard, Set::Dead, &jid).await
}

async fn remove<B: Broker + 'static>(
    dashboard: Arc<Dashboard<B>>,
    set: Set,
    jid: &str,
) -> Result<StatusCode, ApiError> {
    let job = find(&dashboard.broker, set, jid)
        .await?
        .ok_or_else(ApiError::not_found)?;

    let removed = dashboard
        .broker
        .remove(set, &job)
        .await
        .map_err(ApiError::store)?;

    if removed {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found())
    }
}

/// Find one job by jid in a set. The broker has no get-by-jid, so this walks
/// the pages with a hard cap.
async fn find<B: Broker>(broker: &B, set: Set, jid: &str) -> Result<Option<Payload>, ApiError> {
    const CAP: usize = 10_000;

    let mut offset = 0;

    while offset < CAP {
        let jobs = broker
            .list(set, offset, 500)
            .await
            .map_err(ApiError::store)?;

        if let Some(job) = jobs.iter().find(|job| job.jid == jid) {
            return Ok(Some(job.clone()));
        }

        if jobs.len() < 500 {
            return Ok(None);
        }

        offset += 500;
    }

    Ok(None)
}
