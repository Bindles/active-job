use std::collections::BTreeMap;

use async_trait::async_trait;
use time::OffsetDateTime;

use crate::{Error, Payload};

/// The three Sidekiq sorted sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Set {
    /// Jobs with a future `enqueued_at`.
    Scheduled,
    /// Jobs waiting for their next attempt.
    Retry,
    /// Jobs that used every attempt.
    Dead,
}

impl Set {
    /// A stable name, for routes and logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::Retry => "retries",
            Self::Dead => "dead",
        }
    }
}

/// Counters and queue sizes for the dashboard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stats {
    /// Jobs that ran and succeeded.
    pub processed: u64,
    /// Jobs that failed at least once.
    pub failed: u64,
    /// Ready size per queue.
    pub queues: BTreeMap<String, u64>,
    /// Size of the `schedule` set.
    pub scheduled: u64,
    /// Size of the `retry` set.
    pub retrying: u64,
    /// Size of the `dead` set.
    pub dead: u64,
}

/// The counters a worker bumps after a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counter {
    /// A job finished without an error.
    Processed,
    /// A job raised.
    Failed,
}

/// Where jobs are stored.
///
/// Implemented by [`MemoryBroker`](crate::MemoryBroker) for tests and by
/// `active-job-redis` for Sidekiq's Redis protocol.
#[async_trait]
pub trait Broker: Send + Sync + Clone {
    /// Put a job on its ready queue.
    async fn push(&self, job: &Payload) -> Result<(), Error>;

    /// Put a job in the schedule set for `at`.
    async fn schedule(&self, job: &Payload, at: OffsetDateTime) -> Result<(), Error>;

    /// Block up to `wait` for one job from any of `queues`.
    async fn fetch(
        &self,
        queues: &[String],
        wait: std::time::Duration,
    ) -> Result<Option<Payload>, Error>;

    /// Put a failed job in the retry set for `at`.
    async fn retry_at(&self, job: &Payload, at: OffsetDateTime) -> Result<(), Error>;

    /// Put a failed job in the dead set.
    async fn dead(&self, job: &Payload) -> Result<(), Error>;

    /// Move every due job from `schedule` and `retry` to its queue.
    async fn promote_due(&self, now: OffsetDateTime) -> Result<u64, Error>;

    /// Counters and sizes.
    async fn stats(&self) -> Result<Stats, Error>;

    /// One page of a set, newest score first.
    async fn list(&self, set: Set, offset: usize, limit: usize) -> Result<Vec<Payload>, Error>;

    /// Remove a job from a set.
    async fn remove(&self, set: Set, job: &Payload) -> Result<bool, Error>;

    /// Move a retry or dead job to its ready queue now.
    async fn requeue(&self, job: &Payload) -> Result<(), Error>;

    /// Bump `stat:processed` or `stat:failed`.
    async fn bump(&self, counter: Counter) -> Result<(), Error>;
}
