//! Sidekiq-compatible Redis store for [`active_job`].
//!
//! Keys match Sidekiq: `queue:{name}` lists, the `queues` set, and the
//! `schedule`, `retry` and `dead` sorted sets, scored by epoch seconds. A job
//! written by this crate uses the same keys and JSON as Sidekiq. One argument
//! per job; the core README lists the current limits.
//!
//! ```no_run
//! use active_job::Client;
//! use active_job_redis::RedisStore;
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), active_job::Error> {
//! let store = RedisStore::connect("redis://127.0.0.1:6379").await?;
//! let client = Client::new(store);
//! # let _ = client;
//! # Ok(())
//! # }
//! ```
//!
//! Redis tests run only when `ACTIVE_JOB_TEST_REDIS` is set.

use std::time::Duration;

use active_job::{Broker, Counter, Error, Payload, Set, Stats};
use async_trait::async_trait;
use redis::Client;
use time::OffsetDateTime;

/// A broker on Sidekiq's `queue:*`, `schedule`, `retry` and `dead` keys.
#[derive(Clone)]
pub struct RedisStore {
    connection: redis::aio::MultiplexedConnection,
    prefix: String,
}

impl RedisStore {
    /// Connect to `redis://...`.
    pub async fn connect(url: &str) -> Result<Self, Error> {
        Self::with_namespace(url, "").await
    }

    /// Connect and prefix every key with `{namespace}:`.
    pub async fn with_namespace(url: &str, namespace: &str) -> Result<Self, Error> {
        let client = Client::open(url).map_err(broker)?;
        let connection = client
            .get_multiplexed_async_connection()
            .await
            .map_err(broker)?;

        let prefix = if namespace.is_empty() {
            String::new()
        } else {
            format!("{namespace}:")
        };

        Ok(Self { connection, prefix })
    }

    /// The full key for a Sidekiq key name.
    fn key(&self, name: &str) -> String {
        format!("{}{name}", self.prefix)
    }

    /// The list key for one queue.
    fn queue_key(&self, queue: &str) -> String {
        self.key(&format!("queue:{queue}"))
    }

    /// The sorted-set key for a set, or an error for a ready queue.
    fn set_key(set: Set) -> &'static str {
        match set {
            Set::Scheduled => "schedule",
            Set::Retry => "retry",
            Set::Dead => "dead",
        }
    }

    async fn connection(&self) -> redis::aio::MultiplexedConnection {
        self.connection.clone()
    }

    /// Every stored member of a sorted set. The bytes matter: Redis removes a
    /// member by exact value, and another client can write different bytes for
    /// the same job.
    async fn members(
        &self,
        name: &str,
        connection: &mut redis::aio::MultiplexedConnection,
    ) -> Result<Vec<String>, Error> {
        redis::cmd("ZRANGE")
            .arg(name)
            .arg(0)
            .arg(-1)
            .query_async(connection)
            .await
            .map_err(broker)
    }

    /// Whether a stored member is the job with this jid.
    fn matches(&self, body: &str, jid: &str) -> bool {
        active_job::decode(body).is_ok_and(|payload| payload.jid == jid)
    }
}

/// Epoch seconds, the unit of a sorted-set score.
fn seconds(at: OffsetDateTime) -> f64 {
    at.unix_timestamp_nanos() as f64 / 1_000_000_000.0
}

fn broker(error: redis::RedisError) -> Error {
    Error::Broker(error.to_string())
}

#[async_trait]
impl Broker for RedisStore {
    async fn push(&self, job: &Payload) -> Result<(), Error> {
        // Sidekiq stamps `enqueued_at` when the job reaches a queue, not when
        // it is scheduled.
        let mut job = job.clone();
        if job.enqueued_at.is_none() {
            job.enqueued_at = Some(active_job::epoch_millis(OffsetDateTime::now_utc()));
        }

        let body = active_job::encode(&job)?;
        let queue = job.queue.clone();
        let mut connection = self.connection().await;

        let _: u64 = redis::cmd("LPUSH")
            .arg(self.queue_key(&queue))
            .arg(body)
            .query_async(&mut connection)
            .await
            .map_err(broker)?;
        let _: u64 = redis::cmd("SADD")
            .arg(self.key("queues"))
            .arg(&queue)
            .query_async(&mut connection)
            .await
            .map_err(broker)?;

        Ok(())
    }

    async fn schedule(&self, job: &Payload, at: OffsetDateTime) -> Result<(), Error> {
        let body = active_job::encode(job)?;
        let mut connection = self.connection().await;

        let _: u64 = redis::cmd("ZADD")
            .arg(self.key("schedule"))
            .arg(seconds(at))
            .arg(body)
            .query_async(&mut connection)
            .await
            .map_err(broker)?;
        let _: u64 = redis::cmd("SADD")
            .arg(self.key("queues"))
            .arg(&job.queue)
            .query_async(&mut connection)
            .await
            .map_err(broker)?;

        Ok(())
    }

    async fn fetch(&self, queues: &[String], wait: Duration) -> Result<Option<Payload>, Error> {
        if queues.is_empty() {
            return Ok(None);
        }

        let mut connection = self.connection().await;

        if wait.is_zero() {
            for queue in queues {
                let body: Option<String> = redis::cmd("RPOP")
                    .arg(self.queue_key(queue))
                    .query_async(&mut connection)
                    .await
                    .map_err(broker)?;

                if let Some(body) = body {
                    return Ok(Some(active_job::decode(&body)?));
                }
            }

            return Ok(None);
        }

        let mut command = redis::cmd("BRPOP");
        for queue in queues {
            command.arg(self.queue_key(queue));
        }
        command.arg(wait.as_secs_f64().max(0.1));

        let value: Option<(String, String)> =
            command.query_async(&mut connection).await.map_err(broker)?;

        match value {
            Some((_queue, body)) => Ok(Some(active_job::decode(&body)?)),
            None => Ok(None),
        }
    }

    async fn retry_at(&self, job: &Payload, at: OffsetDateTime) -> Result<(), Error> {
        let body = active_job::encode(job)?;
        let mut connection = self.connection().await;

        let _: u64 = redis::cmd("ZADD")
            .arg(self.key("retry"))
            .arg(seconds(at))
            .arg(body)
            .query_async(&mut connection)
            .await
            .map_err(broker)?;

        Ok(())
    }

    async fn dead(&self, job: &Payload) -> Result<(), Error> {
        let body = active_job::encode(job)?;
        let score = seconds(OffsetDateTime::now_utc());
        let mut connection = self.connection().await;

        let _: u64 = redis::cmd("ZADD")
            .arg(self.key("dead"))
            .arg(score)
            .arg(body)
            .query_async(&mut connection)
            .await
            .map_err(broker)?;

        Ok(())
    }

    async fn promote_due(&self, now: OffsetDateTime) -> Result<u64, Error> {
        let limit = seconds(now);
        let mut connection = self.connection().await;
        let mut moved = 0;
        let prefix = self.prefix.clone();

        for name in ["schedule", "retry"] {
            let key = format!("{prefix}{name}");
            let due: Vec<String> = redis::cmd("ZRANGEBYSCORE")
                .arg(&key)
                .arg("-inf")
                .arg(limit)
                .arg("LIMIT")
                .arg(0)
                .arg(1_000)
                .query_async(&mut connection)
                .await
                .map_err(broker)?;

            for body in due {
                // Claim the member first: another worker that lost the `ZREM`
                // must not push the same job.
                let removed: u64 = redis::cmd("ZREM")
                    .arg(&key)
                    .arg(&body)
                    .query_async(&mut connection)
                    .await
                    .map_err(broker)?;

                if removed == 0 {
                    continue;
                }

                let mut job = active_job::decode(&body)?;
                job.enqueued_at = Some(active_job::epoch_millis(now));
                let body = active_job::encode(&job)?;

                let _: u64 = redis::cmd("LPUSH")
                    .arg(format!("{prefix}queue:{}", job.queue))
                    .arg(body)
                    .query_async(&mut connection)
                    .await
                    .map_err(broker)?;
                let _: u64 = redis::cmd("SADD")
                    .arg(format!("{prefix}queues"))
                    .arg(&job.queue)
                    .query_async(&mut connection)
                    .await
                    .map_err(broker)?;

                moved += 1;
            }
        }

        Ok(moved)
    }

    async fn stats(&self) -> Result<Stats, Error> {
        let mut connection = self.connection().await;
        let mut stats = Stats::default();

        let queues: Vec<String> = redis::cmd("SMEMBERS")
            .arg(self.key("queues"))
            .query_async(&mut connection)
            .await
            .map_err(broker)?;

        for queue in queues {
            let size: u64 = redis::cmd("LLEN")
                .arg(self.queue_key(&queue))
                .query_async(&mut connection)
                .await
                .map_err(broker)?;
            stats.queues.insert(queue, size);
        }

        for (set, field) in [
            (Set::Scheduled, &mut stats.scheduled),
            (Set::Retry, &mut stats.retrying),
            (Set::Dead, &mut stats.dead),
        ] {
            let size: u64 = redis::cmd("ZCARD")
                .arg(self.key(Self::set_key(set)))
                .query_async(&mut connection)
                .await
                .map_err(broker)?;
            *field = size;
        }

        let processed: Option<u64> = redis::cmd("GET")
            .arg(self.key("stat:processed"))
            .query_async(&mut connection)
            .await
            .map_err(broker)?;
        let failed: Option<u64> = redis::cmd("GET")
            .arg(self.key("stat:failed"))
            .query_async(&mut connection)
            .await
            .map_err(broker)?;

        stats.processed = processed.unwrap_or(0);
        stats.failed = failed.unwrap_or(0);

        Ok(stats)
    }

    async fn list(&self, set: Set, offset: usize, limit: usize) -> Result<Vec<Payload>, Error> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let start = offset;
        let stop = offset.saturating_add(limit).saturating_sub(1);
        let mut connection = self.connection().await;

        let bodies: Vec<String> = redis::cmd("ZREVRANGE")
            .arg(self.key(Self::set_key(set)))
            .arg(start)
            .arg(stop)
            .query_async(&mut connection)
            .await
            .map_err(broker)?;

        bodies
            .into_iter()
            .map(|body| active_job::decode(&body))
            .collect()
    }

    async fn remove(&self, set: Set, job: &Payload) -> Result<bool, Error> {
        let name = self.key(Self::set_key(set));
        let mut connection = self.connection().await;

        // Remove the stored member, not a re-encoded copy: a Ruby client can
        // write the same job with a different key order.
        for body in self.members(&name, &mut connection).await? {
            if self.matches(&body, &job.jid) {
                let removed: u64 = redis::cmd("ZREM")
                    .arg(&name)
                    .arg(&body)
                    .query_async(&mut connection)
                    .await
                    .map_err(broker)?;
                return Ok(removed > 0);
            }
        }

        Ok(false)
    }

    async fn requeue(&self, job: &Payload) -> Result<(), Error> {
        let mut connection = self.connection().await;

        for set in ["retry", "dead"] {
            let name = self.key(set);
            for body in self.members(&name, &mut connection).await? {
                if self.matches(&body, &job.jid) {
                    let _: u64 = redis::cmd("ZREM")
                        .arg(&name)
                        .arg(&body)
                        .query_async(&mut connection)
                        .await
                        .map_err(broker)?;
                    break;
                }
            }
        }

        self.push(job).await
    }

    async fn bump(&self, counter: Counter) -> Result<(), Error> {
        let key = match counter {
            Counter::Processed => self.key("stat:processed"),
            Counter::Failed => self.key("stat:failed"),
        };
        let mut connection = self.connection().await;

        let _: u64 = redis::cmd("INCR")
            .arg(key)
            .query_async(&mut connection)
            .await
            .map_err(broker)?;

        Ok(())
    }
}
