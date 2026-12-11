use thiserror::Error;

/// What can go wrong while enqueuing or running a job.
#[derive(Debug, Error)]
pub enum Error {
    /// No job is registered for this `class`.
    #[error("unknown job class: {0}")]
    UnknownJob(String),

    /// The broker could not read or write its data.
    #[error("broker error: {0}")]
    Broker(String),

    /// The job payload is not valid JSON, or the job did not deserialize.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    /// The job's own `perform` failed.
    #[error("job failed: {0}")]
    Job(String),

    /// A payload above the 1 MiB cap.
    #[error("the job payload is too large")]
    TooLarge,

    /// A jid must be 24 lower-case hex chars.
    #[error("a jid must be 24 lower-case hex chars")]
    Jid,

    /// A value the caller passed is not valid.
    #[error("invalid value: {0}")]
    Invalid(String),
}
