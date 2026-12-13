//! The Redis broker against a real server, when `ACTIVE_JOB_TEST_REDIS` is set.
//!
//! Without the variable every test prints `skipped` and passes, so a local
//! workspace run needs no Redis. On CI the helper panics instead: the workflow
//! starts a Redis service, and a skip must fail the job.

use std::time::Duration;

use active_job::{Broker, Counter, Payload, RetryField, Set};
use active_job_redis::RedisStore;
use serde_json::json;
use time::OffsetDateTime;

const JID: &str = "0123456789abcdef01234567";

fn url() -> Option<String> {
    match std::env::var("ACTIVE_JOB_TEST_REDIS") {
        Ok(url) => Some(url),
        // The CI job starts a Redis service. A missing variable there means the
        // gate is broken, so fail instead of skipping.
        Err(_) if std::env::var("CI").is_ok_and(|value| value == "true") => {
            panic!("set ACTIVE_JOB_TEST_REDIS: CI must run the Redis tests")
        }
        Err(_) => None,
    }
}

fn payload(queue: &str, jid: &str) -> Payload {
    Payload {
        class: "TestJob".to_owned(),
        args: vec![json!({ "n": 1 })],
        queue: queue.to_owned(),
        jid: jid.to_owned(),
        created_at: 1_700_000_000_000,
        enqueued_at: None,
        retry: RetryField::Flag(true),
        retry_count: None,
        failed_at: None,
        retried_at: None,
        error_message: None,
        error_class: None,
        retry_queue: None,
        extra: Default::default(),
    }
}

/// A store on a fresh namespace, or `None` when no Redis is configured.
async fn store(tag: &str) -> Option<(RedisStore, String)> {
    let Some(url) = url() else {
        println!("skipped: ACTIVE_JOB_TEST_REDIS is not set");
        return None;
    };

    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let namespace = format!("active-job-test:{tag}:{}:{stamp}", std::process::id());

    let store = RedisStore::with_namespace(&url, &namespace)
        .await
        .expect("connect");

    Some((store, namespace))
}

async fn cleanup(namespace: &str) {
    let Some(url) = url() else {
        return;
    };
    let Ok(client) = redis::Client::open(url) else {
        return;
    };
    let Ok(mut connection) = client.get_multiplexed_async_connection().await else {
        return;
    };

    let keys: Vec<String> = [
        "queues",
        "queue:default",
        "queue:mailers",
        "schedule",
        "retry",
        "dead",
        "stat:processed",
        "stat:failed",
    ]
    .iter()
    .map(|key| format!("{namespace}:{key}"))
    .collect();

    let _: Result<u64, _> = redis::cmd("DEL")
        .arg(keys)
        .query_async(&mut connection)
        .await;
}

#[tokio::test]
async fn a_pushed_job_round_trips() {
    let Some((store, namespace)) = store("round-trip").await else {
        return;
    };

    store.push(&payload("default", JID)).await.unwrap();

    let job = store
        .fetch(&["default".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .expect("one job");

    assert_eq!(job.jid, JID);
    assert_eq!(job.class, "TestJob");
    assert!(job.enqueued_at.is_some(), "push stamps enqueued_at");

    cleanup(&namespace).await;
}

#[tokio::test]
async fn queues_are_first_in_first_out() {
    let Some((store, namespace)) = store("fifo").await else {
        return;
    };

    let first = "111111111111111111111111";
    let second = "222222222222222222222222";

    store.push(&payload("default", first)).await.unwrap();
    store.push(&payload("default", second)).await.unwrap();

    let one = store
        .fetch(&["default".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .unwrap();
    let two = store
        .fetch(&["default".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(one.jid, first);
    assert_eq!(two.jid, second);

    cleanup(&namespace).await;
}

#[tokio::test]
async fn namespaces_do_not_mix() {
    let Some((store, namespace)) = store("namespace").await else {
        return;
    };
    let other = RedisStore::with_namespace(&url().unwrap(), &format!("{namespace}:other"))
        .await
        .unwrap();

    store.push(&payload("default", JID)).await.unwrap();

    assert!(other
        .fetch(&["default".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .is_none());

    store
        .fetch(&["default".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .expect("the job is in its own namespace");

    cleanup(&namespace).await;
    cleanup(&format!("{namespace}:other")).await;
}

#[tokio::test]
async fn a_due_scheduled_job_is_promoted() {
    let Some((store, namespace)) = store("schedule").await else {
        return;
    };

    let now = OffsetDateTime::now_utc();
    store
        .schedule(&payload("default", JID), now - Duration::from_secs(1))
        .await
        .unwrap();

    assert_eq!(store.stats().await.unwrap().scheduled, 1);
    assert_eq!(store.promote_due(now).await.unwrap(), 1);

    let job = store
        .fetch(&["default".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .expect("promoted job");
    assert_eq!(job.jid, JID);

    cleanup(&namespace).await;
}

#[tokio::test]
async fn a_future_scheduled_job_is_not_promoted() {
    let Some((store, namespace)) = store("future").await else {
        return;
    };

    let now = OffsetDateTime::now_utc();
    store
        .schedule(&payload("default", JID), now + Duration::from_secs(600))
        .await
        .unwrap();

    assert_eq!(store.promote_due(now).await.unwrap(), 0);
    assert_eq!(store.stats().await.unwrap().scheduled, 1);

    cleanup(&namespace).await;
}

#[tokio::test]
async fn retry_and_dead_sets_keep_the_job() {
    let Some((store, namespace)) = store("retry").await else {
        return;
    };

    let job = payload("default", JID);
    store
        .retry_at(&job, OffsetDateTime::now_utc() + Duration::from_secs(60))
        .await
        .unwrap();
    store.dead(&job).await.unwrap();

    let stats = store.stats().await.unwrap();
    assert_eq!(stats.retrying, 1);
    assert_eq!(stats.dead, 1);

    let retries = store.list(Set::Retry, 0, 10).await.unwrap();
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0].jid, JID);

    cleanup(&namespace).await;
}

#[tokio::test]
async fn requeue_moves_a_retry_to_its_queue() {
    let Some((store, namespace)) = store("requeue").await else {
        return;
    };

    let job = payload("mailers", JID);
    store
        .retry_at(&job, OffsetDateTime::now_utc() + Duration::from_secs(60))
        .await
        .unwrap();

    store.requeue(&job).await.unwrap();

    let stats = store.stats().await.unwrap();
    assert_eq!(stats.retrying, 0);
    assert_eq!(stats.queues.get("mailers"), Some(&1));

    let fetched = store
        .fetch(&["mailers".to_owned()], Duration::ZERO)
        .await
        .unwrap()
        .expect("requeued job");
    assert_eq!(fetched.jid, JID);

    cleanup(&namespace).await;
}

#[tokio::test]
async fn remove_and_counters_work() {
    let Some((store, namespace)) = store("admin").await else {
        return;
    };

    let job = payload("default", JID);
    store.dead(&job).await.unwrap();
    assert!(store.remove(Set::Dead, &job).await.unwrap());
    assert!(!store.remove(Set::Dead, &job).await.unwrap());

    store.bump(Counter::Processed).await.unwrap();
    store.bump(Counter::Failed).await.unwrap();

    let stats = store.stats().await.unwrap();
    assert_eq!(stats.processed, 1);
    assert_eq!(stats.failed, 1);
    assert_eq!(stats.dead, 0);

    cleanup(&namespace).await;
}
