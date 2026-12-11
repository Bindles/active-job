use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};

use crate::Error;

/// A Sidekiq job id: 24 lower-case hex chars.
pub type Jid = String;

/// How many times a failed job is retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Retry {
    /// Sidekiq's default: 25 attempts.
    #[default]
    Default,
    /// Never retry; a failure is final.
    Never,
    /// Retry at most this many times.
    Times(u32),
}

impl Retry {
    /// The attempt limit, or `None` for no retries.
    pub fn attempts(self) -> Option<u32> {
        match self {
            Self::Default => Some(25),
            Self::Never => None,
            Self::Times(times) => Some(times),
        }
    }
}

/// One unit of work.
///
/// A job is data only. Dependencies arrive through [`Services`], so the job can
/// be serialized and a worker in another process can run it.
#[async_trait]
pub trait Job: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The Sidekiq `class` this job is stored as.
    ///
    /// Renaming the struct is fine; renaming `KIND` breaks queued jobs.
    const KIND: &'static str;

    /// The queue name, without the `queue:` prefix.
    fn queue(&self) -> &'static str {
        "default"
    }

    /// The retry policy for a failure.
    fn retry(&self) -> Retry {
        Retry::Default
    }

    /// Do the work.
    async fn perform(&self, ctx: &JobContext) -> Result<(), Error>;
}

/// What a running job can see about itself.
#[derive(Clone)]
pub struct JobContext {
    jid: Jid,
    class: String,
    queue: String,
    attempt: u32,
    services: Services,
}

impl JobContext {
    /// Build a context. The worker calls this; tests may call it directly for
    /// an ActiveJob-style `perform_now`.
    pub fn new(
        jid: impl Into<Jid>,
        class: impl Into<String>,
        queue: impl Into<String>,
        attempt: u32,
        services: Services,
    ) -> Self {
        Self {
            jid: jid.into(),
            class: class.into(),
            queue: queue.into(),
            attempt,
            services,
        }
    }

    /// The job id.
    pub fn jid(&self) -> &str {
        &self.jid
    }

    /// The Sidekiq `class`.
    pub fn class(&self) -> &str {
        &self.class
    }

    /// The queue the job came from.
    pub fn queue(&self) -> &str {
        &self.queue
    }

    /// The attempt number, starting at 1.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// A dependency registered on the worker.
    pub fn service<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.services.get::<T>()
    }
}

/// Typed dependencies a job can ask for.
#[derive(Clone, Default)]
pub struct Services {
    map: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl Services {
    /// No services yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register one value, keyed by its type.
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) -> &mut Self {
        self.map.insert(TypeId::of::<T>(), Arc::new(value));
        self
    }

    /// The value of type `T`, if it is registered.
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.map
            .get(&TypeId::of::<T>())
            .cloned()
            .and_then(|value| value.downcast::<T>().ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_attempts_match_sidekiq() {
        assert_eq!(Retry::Default.attempts(), Some(25));
        assert_eq!(Retry::Never.attempts(), None);
        assert_eq!(Retry::Times(3).attempts(), Some(3));
    }

    #[test]
    fn services_are_keyed_by_type() {
        let mut services = Services::new();
        services.insert(41u32);

        assert_eq!(services.get::<u32>().map(|value| *value), Some(41));
        assert!(services.get::<String>().is_none());
    }

    #[test]
    fn a_context_exposes_the_attempt() {
        let ctx = JobContext::new("a".repeat(24), "Mailer", "default", 2, Services::new());

        assert_eq!(ctx.attempt(), 2);
        assert_eq!(ctx.queue(), "default");
        assert!(ctx.service::<u32>().is_none());
    }
}
