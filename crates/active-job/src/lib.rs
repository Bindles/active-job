//! ActiveJob-shaped jobs for Rust, on [Sidekiq]'s Redis protocol.
//!
//! A job is data plus [`Job::perform`]. It crosses a process boundary as the
//! Sidekiq job JSON, so a Rust worker and a Ruby Sidekiq worker can share the
//! same queues.
//!
//! | Rails ActiveJob | active-job |
//! |---|---|
//! | `MyJob.perform_later(a)` | [`Client::enqueue`] |
//! | `MyJob.set(wait: 5.minutes)` | [`Client::enqueue_in`] |
//! | `queue_as :mailers` | [`Job::queue`] |
//! | `retry_on Error, attempts: 5` | [`Job::retry`] with [`Retry::Times`] |
//! | `MyJob.perform_now(a)` | [`Job::perform`] |
//!
//! [Sidekiq]: https://sidekiq.org

mod broker;
mod client;
mod codec;
mod error;
mod job;
mod memory;
mod payload;
mod registry;
mod worker;

pub use broker::{Broker, Counter, Set, Stats};
pub use client::{Client, Pending};
pub use codec::{decode, encode, epoch_millis, new_jid, payload_for, MAX_PAYLOAD_BYTES};
pub use error::Error;
pub use job::{Jid, Job, JobContext, Retry, Services};
pub use memory::MemoryBroker;
pub use payload::{Payload, RetryField};
pub use registry::Registry;
pub use worker::{retry_delay, Worker, WorkerConfig};
