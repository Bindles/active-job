use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;

use crate::{Error, Job, JobContext};

type RunFuture = Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>;
type Runner = Arc<dyn Fn(Value, JobContext) -> RunFuture + Send + Sync>;

/// The jobs a worker can run, keyed by `KIND`.
///
/// A registry is cheap to clone; the runners are shared behind an [`Arc`].
#[derive(Clone, Default)]
pub struct Registry {
    runners: HashMap<&'static str, Runner>,
}

impl Registry {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Make `J` runnable.
    pub fn register<J: Job>(&mut self) -> &mut Self {
        self.runners.insert(
            J::KIND,
            Arc::new(|value: Value, ctx: JobContext| -> RunFuture {
                Box::pin(async move {
                    let job: J = serde_json::from_value(value)?;
                    job.perform(&ctx).await
                })
            }),
        );
        self
    }

    /// Is this `class` registered?
    pub fn contains(&self, kind: &str) -> bool {
        self.runners.contains_key(kind)
    }

    pub(crate) fn runner(&self, kind: &str) -> Option<Runner> {
        self.runners.get(kind).cloned()
    }
}
