use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use time::OffsetDateTime;
use tokio::sync::Notify;

use crate::codec::epoch_millis;
use crate::{Broker, Counter, Error, Payload, Set, Stats};

/// One member of a sorted set, scored in nanoseconds.
#[derive(Debug, Clone)]
struct Entry {
    score: i128,
    job: Payload,
}

/// Everything the broker holds, behind one lock.
#[derive(Debug, Default)]
struct State {
    queues: HashMap<String, VecDeque<Payload>>,
    schedule: Vec<Entry>,
    retry: Vec<Entry>,
    dead: Vec<Entry>,
    processed: u64,
    failed: u64,
}

/// A broker held in memory, for tests and demos.
///
/// Clones share the same state. `fetch` waits on a [`Notify`] when a timeout is
/// given, so a worker does not poll.
#[derive(Debug, Clone, Default)]
pub struct MemoryBroker {
    state: Arc<Mutex<State>>,
    notify: Arc<Notify>,
}

impl MemoryBroker {
    /// An empty broker.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Pop the oldest job from the first non-empty queue.
    fn take(&self, queues: &[String]) -> Option<Payload> {
        let mut state = self.lock();

        for queue in queues {
            if let Some(job) = state.queues.get_mut(queue).and_then(VecDeque::pop_front) {
                return Some(job);
            }
        }

        None
    }

    /// Put `job` on its ready queue, stamped with `enqueued_at`.
    fn push_now(state: &mut State, mut job: Payload, now_ms: i64) {
        job.enqueued_at = Some(now_ms);
        state
            .queues
            .entry(job.queue.clone())
            .or_default()
            .push_back(job);
    }

    /// Drop every set entry with this jid.
    fn forget(state: &mut State, jid: &str) {
        for entries in [&mut state.schedule, &mut state.retry, &mut state.dead] {
            entries.retain(|entry| entry.job.jid != jid);
        }
    }

    fn entries_mut(state: &mut State, set: Set) -> &mut Vec<Entry> {
        match set {
            Set::Scheduled => &mut state.schedule,
            Set::Retry => &mut state.retry,
            Set::Dead => &mut state.dead,
        }
    }
}

/// Move the due entries out of one set.
fn take_due(entries: &mut Vec<Entry>, now: i128) -> Vec<Payload> {
    let mut due = Vec::new();

    entries.retain(|entry| {
        if entry.score <= now {
            due.push(entry.job.clone());
            false
        } else {
            true
        }
    });

    due
}

#[async_trait]
impl Broker for MemoryBroker {
    async fn push(&self, job: &Payload) -> Result<(), Error> {
        let now = epoch_millis(OffsetDateTime::now_utc());
        Self::push_now(&mut self.lock(), job.clone(), now);
        self.notify.notify_waiters();

        Ok(())
    }

    async fn schedule(&self, job: &Payload, at: OffsetDateTime) -> Result<(), Error> {
        let mut state = self.lock();
        Self::forget(&mut state, &job.jid);

        let mut job = job.clone();
        job.enqueued_at = None;
        state.schedule.push(Entry {
            score: at.unix_timestamp_nanos(),
            job,
        });

        Ok(())
    }

    async fn fetch(&self, queues: &[String], wait: Duration) -> Result<Option<Payload>, Error> {
        let deadline = tokio::time::Instant::now() + wait;

        loop {
            if let Some(job) = self.take(queues) {
                return Ok(Some(job));
            }

            if tokio::time::Instant::now() >= deadline {
                return Ok(None);
            }

            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            // A push between the first check and the registration would be
            // lost, so look again once the waiter is enabled.
            if let Some(job) = self.take(queues) {
                return Ok(Some(job));
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep(remaining) => return Ok(None),
            }
        }
    }

    async fn retry_at(&self, job: &Payload, at: OffsetDateTime) -> Result<(), Error> {
        let mut state = self.lock();
        Self::forget(&mut state, &job.jid);
        state.retry.push(Entry {
            score: at.unix_timestamp_nanos(),
            job: job.clone(),
        });

        Ok(())
    }

    async fn dead(&self, job: &Payload) -> Result<(), Error> {
        let mut state = self.lock();
        Self::forget(&mut state, &job.jid);
        state.dead.push(Entry {
            score: OffsetDateTime::now_utc().unix_timestamp_nanos(),
            job: job.clone(),
        });

        Ok(())
    }

    async fn promote_due(&self, now: OffsetDateTime) -> Result<u64, Error> {
        let now_nanos = now.unix_timestamp_nanos();
        let now_ms = epoch_millis(now);
        let moved;

        {
            let mut state = self.lock();
            let mut due = take_due(&mut state.schedule, now_nanos);
            due.extend(take_due(&mut state.retry, now_nanos));
            moved = due.len() as u64;

            for job in due {
                Self::push_now(&mut state, job, now_ms);
            }
        }

        if moved > 0 {
            self.notify.notify_waiters();
        }

        Ok(moved)
    }

    async fn stats(&self) -> Result<Stats, Error> {
        let state = self.lock();

        Ok(Stats {
            processed: state.processed,
            failed: state.failed,
            queues: state
                .queues
                .iter()
                .map(|(name, queue)| (name.clone(), queue.len() as u64))
                .collect(),
            scheduled: state.schedule.len() as u64,
            retrying: state.retry.len() as u64,
            dead: state.dead.len() as u64,
        })
    }

    async fn list(&self, set: Set, offset: usize, limit: usize) -> Result<Vec<Payload>, Error> {
        let mut state = self.lock();
        let entries = Self::entries_mut(&mut state, set);
        let mut sorted: Vec<&Entry> = entries.iter().collect();

        sorted.sort_by(|left, right| {
            right
                .score
                .cmp(&left.score)
                .then_with(|| left.job.jid.cmp(&right.job.jid))
        });

        Ok(sorted
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|entry| entry.job.clone())
            .collect())
    }

    async fn remove(&self, set: Set, job: &Payload) -> Result<bool, Error> {
        let mut state = self.lock();
        let entries = Self::entries_mut(&mut state, set);
        let before = entries.len();

        entries.retain(|entry| entry.job.jid != job.jid);

        Ok(entries.len() != before)
    }

    async fn requeue(&self, job: &Payload) -> Result<(), Error> {
        let now = epoch_millis(OffsetDateTime::now_utc());
        let mut state = self.lock();

        Self::forget(&mut state, &job.jid);
        Self::push_now(&mut state, job.clone(), now);
        drop(state);
        self.notify.notify_waiters();

        Ok(())
    }

    async fn bump(&self, counter: Counter) -> Result<(), Error> {
        let mut state = self.lock();

        match counter {
            Counter::Processed => state.processed += 1,
            Counter::Failed => state.failed += 1,
        }

        Ok(())
    }
}
