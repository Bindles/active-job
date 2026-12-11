//! Serve the demo: enqueue at `POST /jobs`, watch the dashboard at `/`.

use active_job::MemoryBroker;
use axum_sidekiq::{app, worker};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = MemoryBroker::new();
    let shutdown = CancellationToken::new();

    tokio::spawn(worker(broker.clone()).run(shutdown.clone()));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    println!("enqueue: POST http://127.0.0.1:3000/jobs");
    println!("dashboard: http://127.0.0.1:3000/ (token demo-token)");

    axum::serve(listener, app(broker)).await?;
    Ok(())
}
