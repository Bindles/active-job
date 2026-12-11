use serde_json::{Map, Value};

use crate::Jid;

/// A Sidekiq job payload, field for field.
///
/// Card J1 owns this file and the JSON mapping in `codec.rs`.
#[derive(Debug, Clone, PartialEq)]
pub struct Payload {
    /// The Sidekiq `class`.
    pub class: String,
    /// Exactly one element: the serialized job.
    pub args: Vec<Value>,
    /// The queue name, without the `queue:` prefix.
    pub queue: String,
    /// 24 lower-case hex chars.
    pub jid: Jid,
    /// Epoch milliseconds.
    pub created_at: i64,
    /// Epoch milliseconds; absent while the job is scheduled.
    pub enqueued_at: Option<i64>,
    /// `true`, `false` or an attempt count.
    pub retry: RetryField,
    /// Set after the first failure.
    pub retry_count: Option<u32>,
    /// Epoch milliseconds of the first failure.
    pub failed_at: Option<i64>,
    /// Epoch milliseconds of the last retry.
    pub retried_at: Option<i64>,
    /// The last error message, at most 1 KiB.
    pub error_message: Option<String>,
    /// The last error class.
    pub error_class: Option<String>,
    /// Where retries go; defaults to `queue`.
    pub retry_queue: Option<String>,
    /// Fields this crate does not know, kept so they survive a round trip.
    pub extra: Map<String, Value>,
}

/// The `retry` field: a flag or an attempt count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryField {
    /// Retry or not.
    Flag(bool),
    /// Retry at most this many times.
    Count(u32),
}

impl Payload {
    /// The queue a retry uses.
    pub fn retry_queue(&self) -> &str {
        self.retry_queue.as_deref().unwrap_or(&self.queue)
    }
}
