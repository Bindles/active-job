//! The enqueue side: client, pending builder and the memory broker.

use std::time::Duration;

use active_job::{Broker, Client, Counter, Error, Job, JobContext, MemoryBroker, Set};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Welcome {
    user: u64,
}

#[async_trait]
impl Job for Welcome {
    const KIND: &'static str = "Welcome";

    async fn perform(&self, _ctx: &JobContext) -> Result<(), Error> {
        Ok(())
    }
}

fn welcome(user: u64) -> Welcome {
    Welcome { user }
}

fn default_queue() -> Vec<String> {
    vec!["default".to_owned()]
}

#[tokio::test]
async fn enqueue_pushes_jobs_in_fifo_order() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    let first = client.enqueue(&welcome(1)).await.unwrap();
    let second = client.enqueue(&welcome(2)).await.unwrap();

    assert_eq!(first.len(), 24);
    assert_ne!(first, second);

    let one = broker
        .fetch(&default_queue(), Duration::ZERO)
        .await
        .unwrap()
        .expect("the first job");
    let two = broker
        .fetch(&default_queue(), Duration::ZERO)
        .await
        .unwrap()
        .expect("the second job");

    assert_eq!(one.jid, first);
    assert_eq!(two.jid, second);
    assert_eq!(one.class, "Welcome");
    assert_eq!(one.queue, "default");
    assert_eq!(one.args[0]["user"], 1);
    assert!(one.enqueued_at.is_some());
    assert!(one.created_at > 0);
}

#[tokio::test]
async fn enqueue_in_schedules_and_promotes() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    let jid = client
        .enqueue_in(&welcome(1), Duration::from_secs(60))
        .await
        .unwrap();

    let stats = broker.stats().await.unwrap();
    assert_eq!(stats.scheduled, 1);
    assert_eq!(stats.queues.get("default").copied().unwrap_or(0), 0);

    assert!(broker
        .fetch(&default_queue(), Duration::ZERO)
        .await
        .unwrap()
        .is_none());

    let moved = broker
        .promote_due(OffsetDateTime::now_utc() + time::Duration::seconds(61))
        .await
        .unwrap();
    assert_eq!(moved, 1);

    let job = broker
        .fetch(&default_queue(), Duration::ZERO)
        .await
        .unwrap()
        .expect("the promoted job");
    assert_eq!(job.jid, jid);
    assert_eq!(broker.stats().await.unwrap().scheduled, 0);
}

#[tokio::test]
async fn enqueue_at_a_past_time_runs_now() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    client
        .enqueue_at(
            &welcome(1),
            OffsetDateTime::now_utc() - time::Duration::seconds(5),
        )
        .await
        .unwrap();

    assert_eq!(broker.stats().await.unwrap().scheduled, 0);
    assert!(broker
        .fetch(&default_queue(), Duration::ZERO)
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn pending_can_change_the_queue_and_the_wait() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    let jid = client
        .pending(&welcome(7))
        .queue("mailers")
        .wait(Duration::from_secs(30))
        .enqueue()
        .await
        .unwrap();

    assert_eq!(broker.stats().await.unwrap().scheduled, 1);

    broker
        .promote_due(OffsetDateTime::now_utc() + time::Duration::seconds(31))
        .await
        .unwrap();

    let job = broker
        .fetch(&["mailers".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .expect("the mailers job");
    assert_eq!(job.jid, jid);
    assert_eq!(job.queue, "mailers");
}

#[tokio::test]
async fn pending_without_a_wait_runs_now() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    let jid = client
        .pending(&welcome(8))
        .queue("critical")
        .enqueue()
        .await
        .unwrap();

    let job = broker
        .fetch(&["critical".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .expect("the critical job");
    assert_eq!(job.jid, jid);
}

#[tokio::test]
async fn counters_add_up() {
    let broker = MemoryBroker::new();

    broker.bump(Counter::Processed).await.unwrap();
    broker.bump(Counter::Processed).await.unwrap();
    broker.bump(Counter::Failed).await.unwrap();

    let stats = broker.stats().await.unwrap();
    assert_eq!(stats.processed, 2);
    assert_eq!(stats.failed, 1);
}

#[tokio::test]
async fn a_retry_is_a_set_entry_that_can_be_listed_and_requeued() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    client.enqueue(&welcome(1)).await.unwrap();

    let mut job = broker
        .fetch(&default_queue(), Duration::ZERO)
        .await
        .unwrap()
        .expect("the job");
    job.retry_count = Some(0);
    job.error_message = Some("boom".to_owned());

    broker
        .retry_at(&job, OffsetDateTime::now_utc())
        .await
        .unwrap();
    assert_eq!(broker.stats().await.unwrap().retrying, 1);

    let listed = broker.list(Set::Retry, 0, 10).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].jid, job.jid);

    broker.requeue(&job).await.unwrap();
    assert_eq!(broker.stats().await.unwrap().retrying, 0);

    let again = broker
        .fetch(&default_queue(), Duration::ZERO)
        .await
        .unwrap()
        .expect("the requeued job");
    assert_eq!(again.jid, job.jid);
    assert!(again.enqueued_at.is_some());
}

#[tokio::test]
async fn a_dead_job_can_be_removed() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    client.enqueue(&welcome(1)).await.unwrap();
    let job = broker
        .fetch(&default_queue(), Duration::ZERO)
        .await
        .unwrap()
        .expect("the job");

    broker.dead(&job).await.unwrap();
    assert_eq!(broker.stats().await.unwrap().dead, 1);
    assert!(broker.remove(Set::Dead, &job).await.unwrap());
    assert!(!broker.remove(Set::Dead, &job).await.unwrap());
    assert_eq!(broker.stats().await.unwrap().dead, 0);
}

#[tokio::test]
async fn fetch_waits_for_a_late_job() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());
    let waiter = broker.clone();

    let handle = tokio::spawn(async move {
        waiter
            .fetch(&default_queue(), Duration::from_secs(5))
            .await
            .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    client.enqueue(&welcome(9)).await.unwrap();

    let job = handle.await.unwrap().expect("the late job");
    assert_eq!(job.args[0]["user"], 9);
}

#[tokio::test]
async fn fetch_returns_none_when_the_timeout_passes() {
    let broker = MemoryBroker::new();

    let job = broker
        .fetch(&default_queue(), Duration::from_millis(10))
        .await
        .unwrap();

    assert!(job.is_none());
}
