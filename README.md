# active-job

[![CI](https://github.com/Bindles/active-job/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Bindles/active-job/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/active-job.svg)](https://crates.io/crates/active-job)

ActiveJob-shaped jobs for Rust, on [Sidekiq](https://sidekiq.org)'s Redis
protocol.

[Website](https://bindles-rust-ports-qr8ppo.freebuff.site/active-job) ·
[Source](https://github.com/Bindles/active-job) ·
[Blog: the Sidekiq wire format](https://bindles-rust-ports-qr8ppo.freebuff.site/blog/sidekiq-wire-format)

A job is data plus a `perform` method. It crosses a process boundary as the
Sidekiq job JSON, so a Rust worker and a Ruby Sidekiq worker can share the same
queues. One job carries one argument (`args` has one value); a payload with
more args goes to `dead` instead of running the wrong argument.

| Rails ActiveJob | active-job |
|---|---|
| `MyJob.perform_later(a)` | `client.enqueue(&MyJob { a })` |
| `MyJob.set(wait: 5.minutes).perform_later(a)` | `client.enqueue_in(&job, delay)` |
| `queue_as :mailers` | `Job::queue` |
| `retry_on Error, attempts: 5` | `Job::retry` returns `Retry::Times(5)` |
| `MyJob.perform_now(a)` | `job.perform(&ctx).await` |

## Quick start

```rust
use active_job::{Client, Error, Job, JobContext, MemoryBroker, Registry, Worker};

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct SendEmail { to: String }

#[async_trait::async_trait]
impl Job for SendEmail {
    const KIND: &'static str = "SendEmail";

    fn queue(&self) -> &'static str { "mailers" }

    async fn perform(&self, _ctx: &JobContext) -> Result<(), Error> {
        println!("sending to {}", self.to);
        Ok(())
    }
}

#[tokio::main]
async fn main() {
    let broker = MemoryBroker::new();
    let client = Client::new(broker.clone());

    let mut registry = Registry::new();
    registry.register::<SendEmail>();

    client.enqueue(&SendEmail { to: "you@example.com".to_owned() }).await.unwrap();
    println!("{:?}", Worker::new(broker, registry).tick().await);
}
```

## Sidekiq compatibility

The payload is the Sidekiq job JSON, field for field:

```json
{"class":"SendEmail","args":[{"to":"you@example.com"}],"queue":"mailers",
 "jid":"b4a577edbccf1d805744efa9","created_at":1765459200000,
 "enqueued_at":1765459200000,"retry":true}
```

- `jid` is 24 lower-case hex chars.
- `created_at` and `enqueued_at` are epoch milliseconds.
- `retry` is `true` (25 attempts), `false`, or an attempt count.
- Unknown fields survive a round trip, so tags and worker options are kept.

Keys: `queue:{name}` (list), `queues` (set), `schedule`, `retry` and `dead`
(sorted sets, score = epoch seconds), `stat:processed` and `stat:failed`.

Retries use Sidekiq's backoff: `n^4 + 15 + jitter * (n + 1)` seconds, with
`n = retry_count`, capped at one hour. After the limit a job moves to `dead`.

## Crates

| Crate | What it adds |
|---|---|
| [`active-job`](crates/active-job) | Job trait, client, worker, memory broker |
| [`active-job-redis`](crates/active-job-redis) | Sidekiq keys on Redis |
| [`active-job-axum`](crates/active-job-axum) | Sidekiq-style dashboard |

iron mounts the dashboard router with `Application::mount`. There is no iron
crate: one function would be below the card floor.

## What is not in 0.1.0

- Ruby ActiveJob wrapper payloads (`ActiveJob::...::JobWrapper`). A job here is
  `class` plus one serialized argument.
- Cron, batches, unique jobs, rate limits, Sidekiq Pro features.
- Exactly-once delivery. The contract is at-least-once; make jobs idempotent.
- A laravel-rust queue driver. Its driver trait is not public, and a second
  queue would split state.

## Status

0.1.0. Core, memory broker, retry/dead handling, Redis store, dashboard and a
demo. 51 tests; the 8 Redis tests skip without a server. Format and clippy
clean. MSRV 1.89, edition 2021, MIT.

Known gaps in 0.1.0:

- `retry_count` starts at 1 after the first failure, where Sidekiq writes 0.
  The wait between attempts is unchanged.
- Older Sidekiq clients wrote float timestamps. `created_at` must be integer
  epoch milliseconds here.
- Retry and delete in the Redis store write the exact stored member back. A
  job written by Ruby with a different key order can miss its `ZREM`.
- Promotion `ZREM`s before `LPUSH`; a crash between the two loses that job.
- Ruby ActiveJob wrapper payloads are not read. See the list above.

Run the demo:

```sh
cargo run -p axum-sidekiq
curl -X POST http://127.0.0.1:3000/jobs -H 'content-type: application/json' \
  -d '{"to":"you@example.com"}'
```

## License

MIT.
