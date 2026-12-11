# active-job

ActiveJob-shaped jobs for Rust, on Sidekiq's Redis protocol. This is the core
crate: job trait, client, worker, registry and an in-memory broker. It has no
Redis dependency.

```rust
use active_job::{Client, Error, Job, JobContext, MemoryBroker};

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Ping;

#[async_trait::async_trait]
impl Job for Ping {
    const KIND: &'static str = "Ping";
    async fn perform(&self, _ctx: &JobContext) -> Result<(), Error> { Ok(()) }
}

# #[tokio::main]
# async fn main() {
let client = Client::new(MemoryBroker::new());
let jid = client.enqueue(&Ping).await.unwrap();
assert_eq!(jid.len(), 24);
# }
```

## Pieces

- `Job`: `KIND` (the Sidekiq `class`), `queue`, `retry`, `perform`.
- `Client`: `enqueue`, `enqueue_in`, `enqueue_at`, `pending` (`set`).
- `Worker`: fetches, runs, retries with Sidekiq's backoff, moves to `dead`.
- `Registry`: maps `KIND` to a typed job.
- `MemoryBroker`: queues and sets in memory, for tests and demos.
- `Payload` and `codec`: the Sidekiq JSON, byte for byte.

## Retry

`Job::retry` returns `Retry::Default` (25 attempts), `Retry::Never`, or
`Retry::Times(n)`. A failure sets `retry_count`, `failed_at`, `retried_at`,
`error_message` and `error_class`, then schedules the next attempt with
`retry_delay(retry_count, jitter)` (Sidekiq's formula, capped at one hour).

An unknown `class` goes to `dead` with no retry, so a deploy skew does not burn
attempts. A panic is a failure too.

## ActiveJob mapping

| ActiveJob | active-job |
|---|---|
| `perform_later` | `Client::enqueue` |
| `set(wait:)` | `Client::enqueue_in` |
| `set(wait_until:)` | `Client::enqueue_at` |
| `queue_as` | `Job::queue` |
| `retry_on` | `Job::retry` |
| `perform_now` | `Job::perform` |

MSRV 1.89, edition 2021, MIT.
