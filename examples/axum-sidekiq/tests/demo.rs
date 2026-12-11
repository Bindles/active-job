//! The demo path: enqueue, run one tick, read the stats.

use active_job::{Broker, Client, MemoryBroker};
use axum_sidekiq::{worker, SendEmail};

#[tokio::test]
async fn a_job_runs_and_is_counted() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    let jid = client
        .enqueue(&SendEmail {
            to: "you@example.com".to_owned(),
        })
        .await
        .unwrap();

    assert_eq!(jid.len(), 24);
    assert_eq!(worker(broker.clone()).tick().await.unwrap(), 1);

    let stats = broker.stats().await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(stats.queues.get("mailers").copied().unwrap_or(0), 0);
}
