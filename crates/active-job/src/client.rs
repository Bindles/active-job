use std::time::Duration;

use time::OffsetDateTime;

use crate::codec::payload_for;
use crate::{Broker, Error, Jid, Job};

/// The enqueue side of a broker, shaped like ActiveJob's `perform_later`.
#[derive(Debug, Clone)]
pub struct Client<B> {
    broker: B,
}

impl<B: Broker> Client<B> {
    /// Use `broker` for every enqueue.
    pub fn new(broker: B) -> Self {
        Self { broker }
    }

    /// The broker behind this client.
    pub fn broker(&self) -> &B {
        &self.broker
    }

    /// ActiveJob's `set`, before the enqueue call.
    pub fn pending<'a, J: Job>(&'a self, job: &'a J) -> Pending<'a, B, J> {
        Pending {
            client: self,
            job,
            queue: None,
            wait: None,
        }
    }

    /// ActiveJob's `perform_later`.
    pub async fn enqueue<J: Job>(&self, job: &J) -> Result<Jid, Error> {
        self.push(job, job.queue(), None).await
    }

    /// ActiveJob's `set(wait:).perform_later`.
    pub async fn enqueue_in<J: Job>(&self, job: &J, delay: Duration) -> Result<Jid, Error> {
        self.enqueue_at(job, OffsetDateTime::now_utc() + delay)
            .await
    }

    /// ActiveJob's `set(wait_until:).perform_later`.
    ///
    /// A time in the past enqueues now, which is what Sidekiq does.
    pub async fn enqueue_at<J: Job>(&self, job: &J, at: OffsetDateTime) -> Result<Jid, Error> {
        self.push(job, job.queue(), Some(at)).await
    }

    async fn push<J: Job>(
        &self,
        job: &J,
        queue: &str,
        at: Option<OffsetDateTime>,
    ) -> Result<Jid, Error> {
        let now = OffsetDateTime::now_utc();
        let payload = payload_for(job, queue, now)?;

        match at {
            Some(at) if at > now => self.broker.schedule(&payload, at).await?,
            _ => self.broker.push(&payload).await?,
        }

        Ok(payload.jid)
    }
}

/// ActiveJob's `set`, before the enqueue call.
pub struct Pending<'a, B, J> {
    client: &'a Client<B>,
    job: &'a J,
    queue: Option<&'a str>,
    wait: Option<Duration>,
}

impl<'a, B: Broker, J: Job> Pending<'a, B, J> {
    /// Override the job's queue.
    pub fn queue(mut self, queue: &'a str) -> Self {
        self.queue = Some(queue);
        self
    }

    /// Delay the job.
    pub fn wait(mut self, wait: Duration) -> Self {
        self.wait = Some(wait);
        self
    }

    /// Enqueue it.
    pub async fn enqueue(self) -> Result<Jid, Error> {
        let queue = self.queue.unwrap_or_else(|| self.job.queue());
        let at = self.wait.map(|wait| OffsetDateTime::now_utc() + wait);

        self.client.push(self.job, queue, at).await
    }
}
