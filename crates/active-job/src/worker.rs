use std::collections::HashMap;
use std::time::Duration;

use time::OffsetDateTime;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::codec::epoch_millis;
use crate::{Broker, Counter, Error, JobContext, Payload, Registry, RetryField, Services};

/// How a worker polls and runs.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Queues to read, in priority order.
    pub queues: Vec<String>,
    /// Jobs in flight at once.
    pub concurrency: usize,
    /// The blocking fetch timeout.
    pub poll_wait: Duration,
    /// How often due scheduled jobs are promoted.
    pub promote_every: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            queues: vec!["default".to_owned()],
            concurrency: 4,
            poll_wait: Duration::from_secs(2),
            promote_every: Duration::from_secs(1),
        }
    }
}

/// Sidekiq's retry delay: `n^4 + 15 + jitter` seconds, capped at one hour.
///
/// `jitter` is the random part, 0..10 * (n + 1) in a worker. Passing it in
/// keeps the policy testable without sleeping.
pub fn retry_delay(retry_count: u32, jitter: u32) -> Duration {
    let n = u64::from(retry_count);
    let seconds = n.pow(4) + 15 + u64::from(jitter);

    Duration::from_secs(seconds.min(3600))
}

/// The consume side: fetch, run, retry.
#[derive(Clone)]
pub struct Worker<B> {
    broker: B,
    registry: Registry,
    services: Services,
    config: WorkerConfig,
}

impl<B: Broker + 'static> Worker<B> {
    /// A worker over `broker`, running the jobs in `registry`.
    pub fn new(broker: B, registry: Registry) -> Self {
        Self {
            broker,
            registry,
            services: Services::new(),
            config: WorkerConfig::default(),
        }
    }

    /// Register a dependency jobs can ask for.
    pub fn services(&mut self, services: Services) -> &mut Self {
        self.services = services;
        self
    }

    /// Change the queues, concurrency or timings.
    pub fn config(&mut self, config: WorkerConfig) -> &mut Self {
        self.config = config;
        self
    }

    /// Run until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), Error> {
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }

            self.tick().await?;

            // Wait one poll interval; a cancelled token ends the loop early.
            // `timeout` keeps the crate free of tokio's `macros` feature.
            if tokio::time::timeout(self.config.promote_every, shutdown.cancelled())
                .await
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    /// One pass: promote, fetch, run. Returns how many jobs ran.
    pub async fn tick(&self) -> Result<usize, Error> {
        self.broker.promote_due(OffsetDateTime::now_utc()).await?;

        let mut set = JoinSet::new();
        let mut payloads = HashMap::new();
        let mut ran = 0;

        for index in 0..self.config.concurrency {
            // Only the first fetch may block, so one idle worker waits and the
            // rest see the queue as it is now.
            let wait = if index == 0 {
                self.config.poll_wait
            } else {
                Duration::ZERO
            };

            let Some(payload) = self.broker.fetch(&self.config.queues, wait).await? else {
                break;
            };

            let copy = payload.clone();
            let worker = self.clone();
            let handle = set.spawn(async move { worker.execute(payload).await });
            payloads.insert(handle.id(), copy);
            ran += 1;
        }

        while let Some(joined) = set.join_next_with_id().await {
            match joined {
                Ok((_, Ok(()))) => {}
                Ok((_, Err(error))) => {
                    tracing::warn!(%error, "active-job: the broker failed after a job ran");
                }
                Err(error) => {
                    // A panic loses the task, not the payload: retry from the
                    // copy taken before the spawn.
                    if let Some(payload) = payloads.remove(&error.id()) {
                        self.fail(payload, Error::Job(format!("panic: {error}")))
                            .await?;
                    }
                }
            }
        }

        Ok(ran)
    }

    async fn execute(&self, payload: Payload) -> Result<(), Error> {
        let ctx = JobContext::new(
            payload.jid.clone(),
            payload.class.clone(),
            payload.queue.clone(),
            payload.retry_count.map_or(1, |retries| retries + 2),
            self.services.clone(),
        );

        match self.run_job(&payload, &ctx).await {
            Ok(()) => self.broker.bump(Counter::Processed).await,
            Err(error) => self.fail(payload, error).await,
        }
    }

    async fn run_job(&self, payload: &Payload, ctx: &JobContext) -> Result<(), Error> {
        let runner = self
            .registry
            .runner(&payload.class)
            .ok_or_else(|| Error::UnknownJob(payload.class.clone()))?;

        if payload.args.len() != 1 {
            // A Sidekiq job with two args is not a job this crate can run.
            // Fail loudly instead of running the first arg alone.
            return Err(Error::Invalid(format!(
                "expected one argument, found {}",
                payload.args.len()
            )));
        }

        runner(payload.args[0].clone(), ctx.clone()).await
    }

    /// Record a failure and decide between retry, dead and drop.
    async fn fail(&self, mut payload: Payload, error: Error) -> Result<(), Error> {
        self.broker.bump(Counter::Failed).await?;

        let now = OffsetDateTime::now_utc();
        let unknown = matches!(error, Error::UnknownJob(_));

        payload.error_message = Some(truncate(error.to_string()));
        payload.error_class = Some(if unknown { "UnknownJob" } else { "JobError" }.to_owned());
        payload.queue = payload.retry_queue().to_owned();

        // Sidekiq writes `retry_count: 0` on the first failure and increments
        // on later ones. The same number indexes the backoff.
        let count = match payload.retry_count {
            Some(previous) => {
                payload.retried_at = Some(epoch_millis(now));
                payload.retry_count = Some(previous + 1);
                previous + 1
            }
            None => {
                payload.failed_at = Some(epoch_millis(now));
                payload.retry_count = Some(0);
                0
            }
        };

        if unknown {
            // A deploy skew must not burn attempts or retries.
            return self.broker.dead(&payload).await;
        }

        if payload.retry == RetryField::Flag(false) {
            // `retry: false` keeps no trace; the job is simply gone.
            return Ok(());
        }

        let max = match payload.retry {
            RetryField::Flag(true) => 25,
            RetryField::Count(times) => times,
            RetryField::Flag(false) => 0,
        };

        if count >= max {
            return self.broker.dead(&payload).await;
        }

        let jitter = rand::random::<u32>() % (10 * (count + 1));
        let delay = retry_delay(count, jitter);
        self.broker.retry_at(&payload, now + delay).await
    }
}

/// Cap an error message at 1 KiB, on a character boundary.
fn truncate(mut message: String) -> String {
    if message.len() > 1024 {
        let mut cut = 1024;

        while !message.is_char_boundary(cut) {
            cut -= 1;
        }

        message.truncate(cut);
    }

    message
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::{epoch_millis, payload_for, Broker, Counter, Job, Registry, Retry, Set, Stats};

    static RUNS: AtomicUsize = AtomicUsize::new(0);
    static PANICS: AtomicUsize = AtomicUsize::new(0);
    static ATTEMPT: AtomicU32 = AtomicU32::new(0);

    #[derive(Default)]
    struct Inner {
        queues: HashMap<String, VecDeque<Payload>>,
        schedule: Vec<(i64, Payload)>,
        retry: Vec<(i64, Payload)>,
        dead: Vec<Payload>,
        processed: u64,
        failed: u64,
    }

    #[derive(Clone, Default)]
    struct TestBroker {
        inner: Arc<Mutex<Inner>>,
    }

    impl TestBroker {
        fn push_now(&self, payload: Payload) {
            let mut inner = self.inner.lock().unwrap();
            inner
                .queues
                .entry(payload.queue.clone())
                .or_default()
                .push_back(payload);
        }

        fn retry(&self) -> Vec<(i64, Payload)> {
            self.inner.lock().unwrap().retry.clone()
        }

        fn dead(&self) -> Vec<Payload> {
            self.inner.lock().unwrap().dead.clone()
        }
    }

    #[async_trait]
    impl Broker for TestBroker {
        async fn push(&self, job: &Payload) -> Result<(), Error> {
            self.push_now(job.clone());
            Ok(())
        }

        async fn schedule(&self, job: &Payload, at: OffsetDateTime) -> Result<(), Error> {
            self.inner
                .lock()
                .unwrap()
                .schedule
                .push((epoch_millis(at), job.clone()));
            Ok(())
        }

        async fn fetch(
            &self,
            queues: &[String],
            _wait: Duration,
        ) -> Result<Option<Payload>, Error> {
            let mut inner = self.inner.lock().unwrap();

            for queue in queues {
                if let Some(payload) = inner.queues.get_mut(queue).and_then(VecDeque::pop_front) {
                    return Ok(Some(payload));
                }
            }

            Ok(None)
        }

        async fn retry_at(&self, job: &Payload, at: OffsetDateTime) -> Result<(), Error> {
            self.inner
                .lock()
                .unwrap()
                .retry
                .push((epoch_millis(at), job.clone()));
            Ok(())
        }

        async fn dead(&self, job: &Payload) -> Result<(), Error> {
            self.inner.lock().unwrap().dead.push(job.clone());
            Ok(())
        }

        async fn promote_due(&self, now: OffsetDateTime) -> Result<u64, Error> {
            let now = epoch_millis(now);
            let mut inner = self.inner.lock().unwrap();
            let mut moved = 0;

            let (due, later): (Vec<_>, Vec<_>) =
                inner.schedule.drain(..).partition(|(at, _)| *at <= now);
            inner.schedule = later;

            for (_, payload) in due {
                inner
                    .queues
                    .entry(payload.queue.clone())
                    .or_default()
                    .push_back(payload);
                moved += 1;
            }

            let (due, later): (Vec<_>, Vec<_>) =
                inner.retry.drain(..).partition(|(at, _)| *at <= now);
            inner.retry = later;

            for (_, payload) in due {
                inner
                    .queues
                    .entry(payload.queue.clone())
                    .or_default()
                    .push_back(payload);
                moved += 1;
            }

            Ok(moved)
        }

        async fn stats(&self) -> Result<Stats, Error> {
            let inner = self.inner.lock().unwrap();

            Ok(Stats {
                processed: inner.processed,
                failed: inner.failed,
                queues: inner
                    .queues
                    .iter()
                    .map(|(name, jobs)| (name.clone(), jobs.len() as u64))
                    .collect(),
                scheduled: inner.schedule.len() as u64,
                retrying: inner.retry.len() as u64,
                dead: inner.dead.len() as u64,
            })
        }

        async fn list(&self, set: Set, offset: usize, limit: usize) -> Result<Vec<Payload>, Error> {
            let inner = self.inner.lock().unwrap();
            let mut items: Vec<(i64, Payload)> = match set {
                Set::Scheduled => inner.schedule.clone(),
                Set::Retry => inner.retry.clone(),
                Set::Dead => inner.dead.iter().cloned().map(|job| (0, job)).collect(),
            };

            items.sort_by_key(|entry| std::cmp::Reverse(entry.0));

            Ok(items
                .into_iter()
                .skip(offset)
                .take(limit)
                .map(|(_, job)| job)
                .collect())
        }

        async fn remove(&self, set: Set, job: &Payload) -> Result<bool, Error> {
            let mut inner = self.inner.lock().unwrap();
            let before = count(&inner, set);

            match set {
                Set::Scheduled => inner.schedule.retain(|(_, other)| other.jid != job.jid),
                Set::Retry => inner.retry.retain(|(_, other)| other.jid != job.jid),
                Set::Dead => inner.dead.retain(|other| other.jid != job.jid),
            }

            Ok(before != count(&inner, set))
        }

        async fn requeue(&self, job: &Payload) -> Result<(), Error> {
            let mut inner = self.inner.lock().unwrap();
            inner.retry.retain(|(_, other)| other.jid != job.jid);
            inner.dead.retain(|other| other.jid != job.jid);
            inner
                .queues
                .entry(job.queue.clone())
                .or_default()
                .push_back(job.clone());
            Ok(())
        }

        async fn bump(&self, counter: Counter) -> Result<(), Error> {
            let mut inner = self.inner.lock().unwrap();

            match counter {
                Counter::Processed => inner.processed += 1,
                Counter::Failed => inner.failed += 1,
            }

            Ok(())
        }
    }

    fn count(inner: &Inner, set: Set) -> usize {
        match set {
            Set::Scheduled => inner.schedule.len(),
            Set::Retry => inner.retry.len(),
            Set::Dead => inner.dead.len(),
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Add;

    #[async_trait]
    impl Job for Add {
        const KIND: &'static str = "Add";

        async fn perform(&self, _ctx: &JobContext) -> Result<(), Error> {
            RUNS.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Fail;

    #[async_trait]
    impl Job for Fail {
        const KIND: &'static str = "Fail";

        fn retry(&self) -> Retry {
            Retry::Times(1)
        }

        async fn perform(&self, _ctx: &JobContext) -> Result<(), Error> {
            Err(Error::Job("boom".to_owned()))
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct NoRetry;

    #[async_trait]
    impl Job for NoRetry {
        const KIND: &'static str = "NoRetry";

        fn retry(&self) -> Retry {
            Retry::Never
        }

        async fn perform(&self, _ctx: &JobContext) -> Result<(), Error> {
            Err(Error::Job("no".to_owned()))
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct RecordAttempt;

    #[async_trait]
    impl Job for RecordAttempt {
        const KIND: &'static str = "RecordAttempt";

        async fn perform(&self, ctx: &JobContext) -> Result<(), Error> {
            ATTEMPT.store(ctx.attempt(), Ordering::SeqCst);
            Ok(())
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Panic;

    #[async_trait]
    impl Job for Panic {
        const KIND: &'static str = "Panic";

        async fn perform(&self, _ctx: &JobContext) -> Result<(), Error> {
            PANICS.fetch_add(1, Ordering::SeqCst);
            panic!("boom");
        }
    }

    fn worker(broker: TestBroker) -> Worker<TestBroker> {
        let mut registry = Registry::new();
        registry
            .register::<Add>()
            .register::<Fail>()
            .register::<NoRetry>()
            .register::<RecordAttempt>()
            .register::<Panic>();

        let mut worker = Worker::new(broker, registry);
        worker.config(WorkerConfig {
            queues: vec!["default".to_owned()],
            concurrency: 4,
            poll_wait: Duration::ZERO,
            promote_every: Duration::ZERO,
        });

        worker
    }

    fn payload<J: Job>(job: &J) -> Payload {
        payload_for(job, "default", OffsetDateTime::now_utc()).unwrap()
    }

    #[test]
    fn the_delay_matches_sidekiq() {
        assert_eq!(retry_delay(0, 0), Duration::from_secs(15));
        assert_eq!(retry_delay(1, 0), Duration::from_secs(16));
        assert_eq!(retry_delay(2, 0), Duration::from_secs(31));
        assert_eq!(retry_delay(2, 5), Duration::from_secs(36));
        assert_eq!(retry_delay(2, 29), Duration::from_secs(60));
        assert_eq!(retry_delay(100, 9), Duration::from_secs(3600));
    }

    #[tokio::test]
    async fn tick_runs_every_ready_job() {
        let broker = TestBroker::default();
        broker.push_now(payload(&Add));
        broker.push_now(payload(&Add));

        let worker = worker(broker.clone());

        assert_eq!(worker.tick().await.unwrap(), 2);
        assert_eq!(broker.stats().await.unwrap().processed, 2);
        assert!(RUNS.load(Ordering::SeqCst) >= 2);
    }

    #[tokio::test]
    async fn tick_promotes_a_due_scheduled_job() {
        let broker = TestBroker::default();
        let job = payload(&Add);
        broker
            .schedule(&job, OffsetDateTime::now_utc() - time::Duration::seconds(1))
            .await
            .unwrap();

        let worker = worker(broker.clone());

        assert_eq!(worker.tick().await.unwrap(), 1);
        assert_eq!(broker.stats().await.unwrap().scheduled, 0);
    }

    #[tokio::test]
    async fn a_failure_is_retried_then_goes_dead() {
        let broker = TestBroker::default();
        broker.push_now(payload(&Fail));

        let worker = worker(broker.clone());
        worker.tick().await.unwrap();

        let retry = broker.retry();
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].1.retry_count, Some(0));
        assert!(retry[0].1.failed_at.is_some());

        let wait = retry[0].0 - epoch_millis(OffsetDateTime::now_utc());
        assert!((15_000..=25_000).contains(&wait), "retry in {wait} ms");

        broker.push_now(retry[0].1.clone());
        worker.tick().await.unwrap();

        assert_eq!(broker.dead().len(), 1);
        assert_eq!(broker.stats().await.unwrap().failed, 2);
    }

    #[tokio::test]
    async fn the_attempt_number_counts_the_retries() {
        let broker = TestBroker::default();
        let mut job = payload(&RecordAttempt);
        job.retry_count = Some(3);
        broker.push_now(job);

        worker(broker).tick().await.unwrap();

        assert_eq!(ATTEMPT.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn a_never_retry_job_is_dropped() {
        let broker = TestBroker::default();
        broker.push_now(payload(&NoRetry));

        let worker = worker(broker.clone());
        worker.tick().await.unwrap();

        assert!(broker.retry().is_empty());
        assert!(broker.dead().is_empty());
    }

    #[tokio::test]
    async fn an_unknown_class_goes_dead_without_a_retry() {
        let broker = TestBroker::default();
        let mut job = payload(&Add);
        job.class = "Missing".to_owned();
        broker.push_now(job);

        let worker = worker(broker.clone());
        worker.tick().await.unwrap();

        assert!(broker.retry().is_empty());
        assert_eq!(broker.dead().len(), 1);
    }

    #[tokio::test]
    async fn a_panicking_job_is_a_failure() {
        let broker = TestBroker::default();
        broker.push_now(payload(&Panic));

        let worker = worker(broker.clone());
        worker.tick().await.unwrap();

        assert_eq!(PANICS.load(Ordering::SeqCst), 1);
        assert_eq!(broker.retry().len(), 1);
        assert_eq!(broker.stats().await.unwrap().failed, 1);
    }
}
