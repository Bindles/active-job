//! A small axum app that enqueues jobs and serves the dashboard.

use active_job::{Client, Error, Job, JobContext, MemoryBroker, Registry, Worker, WorkerConfig};
use active_job_axum::{Auth, Dashboard};
use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

/// One job: send an email.
#[derive(Debug, Serialize, Deserialize)]
pub struct SendEmail {
    /// The recipient.
    pub to: String,
}

#[async_trait::async_trait]
impl Job for SendEmail {
    const KIND: &'static str = "SendEmail";

    fn queue(&self) -> &'static str {
        "mailers"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<(), Error> {
        println!(
            "sending to {} (jid {}, attempt {})",
            self.to,
            ctx.jid(),
            ctx.attempt()
        );
        Ok(())
    }
}

/// The registered jobs.
pub fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.register::<SendEmail>();
    registry
}

/// A worker on the `mailers` queue.
pub fn worker(broker: MemoryBroker) -> Worker<MemoryBroker> {
    let mut worker = Worker::new(broker, registry());
    worker.config(WorkerConfig {
        queues: vec!["mailers".to_owned()],
        ..WorkerConfig::default()
    });
    worker
}

/// The app: enqueue API plus dashboard.
pub fn app(broker: MemoryBroker) -> Router {
    let client = Client::new(broker.clone());

    Router::new()
        .route("/", get(index))
        .route("/jobs", post(enqueue))
        .with_state(client)
        .merge(Dashboard::new(broker, Auth::Bearer("demo-token".to_owned())).router())
}

async fn index() -> &'static str {
    "POST /jobs {\"to\":\"you@example.com\"}"
}

async fn enqueue(State(client): State<Client<MemoryBroker>>, Json(job): Json<SendEmail>) -> String {
    match client.enqueue(&job).await {
        Ok(jid) => format!("jid {jid}"),
        Err(error) => format!("error: {error}"),
    }
}
