# active-job

[![CI](https://github.com/Bindles/active-job/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Bindles/active-job/actions/workflows/ci.yml)
ActiveJob-shaped background jobs for Rust, on [Sidekiq](https://sidekiq.org)'s
Redis wire format.

A job is data plus `perform`. It crosses a process boundary as the Sidekiq job
JSON, so a Rust worker and a Ruby Sidekiq worker can share the same queues. You
get Rails' job model without a Rails process.

Part of [#rustports](https://github.com/Bindles/bindles#rust-ports).

**Status:** 0.1.0. 58 tests plus one doc test. Format and clippy clean. Redis
tests skip when no server is running.

**Not on crates.io yet.** Until the first publish, depend on the git
repository. The snippets below use git dependencies.

- [Why](#why)
- [Features](#features)
- [Install](#install)
- [Quick start](#quick-start)
- [Crates](#crates)
- [ActiveJob mapping](#activejob-mapping)
- [API](#api)
- [Retry policy](#retry-policy)
- [The wire format](#the-wire-format)
- [Redis keys](#redis-keys)
- [Dashboard](#dashboard)
- [Demo](#demo)
- [Testing](#testing)
- [Production notes](#production-notes)
- [Limits](#limits)
- [License](#license)

## Why

Rails apps get `perform_later`, named queues, retries, a scheduled set and a
dashboard from ActiveJob and Sidekiq. A Rust service that wants the same shape
usually gets a fresh queue library with its own format, its own retry rules and
no shared tooling.

This crate keeps the shape and the format:

- **The job is the data.** `Job` is `Serialize + DeserializeOwned`, so the same
  struct moves between processes.
- **The payload is Sidekiq's JSON.** `class`, `args`, `queue`, `jid`,
  `retry`, `enqueued_at`, `retry_count`, `failed_at`. A Ruby producer and a Rust
  consumer can share a queue.
- **Retries follow Sidekiq.** `retry_count` starts at 0, the delay is
  `n^4 + 15 + jitter` seconds capped at one hour, and 25 attempts is the
  default.
- **The dashboard reads the same keys.** No second database, no exporter
  process.

## Features

- `Job` trait with `KIND`, `queue`, `retry` and `perform`.
- `Client` with `enqueue`, `enqueue_in` and `enqueue_at`, plus a `Pending`
  builder for a per-job queue and wait.
- Worker with a queue priority list, concurrency, blocking fetch, shutdown
  token and a single-pass `tick` for tests.
- Typed dependencies through `Services`; a job asks for `Arc<T>` by type.
- `MemoryBroker` for tests and examples; `RedisStore` for Sidekiq's keys.
- Retry set, dead set, scheduled set and promotion.
- Dashboard router (HTML and JSON) with bearer or basic auth.
- Errors that tell you which side failed: encode, fetch, decode or perform.

Not in 0.1.0: cron, batches, unique jobs, middleware, Ruby class
interoperability for `ActiveJob::Base` subclasses, and a job runner binary.
See [Limits](#limits).

## Install

```toml
[dependencies]
active-job = { git = "https://github.com/Bindles/active-job" }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
tokio-util = "0.7"
time = "0.3"
async-trait = "0.1"
serde = { version = "1", features = ["derive"] }

# Pick one store.
active-job-redis = { git = "https://github.com/Bindles/active-job" }  # Sidekiq's Redis protocol

# Optional dashboard.
active-job-axum = { git = "https://github.com/Bindles/active-job" }
```

> **When the crate is published.** On crates.io the same dependency takes a version:
> `active-job = "0.1.0"` instead of `git = "..."`. The exact
> lines to change are in the
> [release checklist](https://github.com/Bindles/bindles/blob/main/RELEASE.md).

MSRV: Rust 1.89. Edition 2024.

## Quick start

```rust
use active_job::{Client, Job, JobContext, Retry, Services, Worker, WorkerConfig};
use active_job_redis::RedisStore;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Serialize, Deserialize)]
struct Welcome {
    user_id: u64,
    email: String,
}

#[async_trait::async_trait]
impl Job for Welcome {
    const KIND: &'static str = "Welcome";

    fn queue(&self) -> &'static str {
        "mailers"
    }

    fn retry(&self) -> Retry {
        Retry::Times(5)
    }

    async fn perform(&self, ctx: &JobContext) -> Result<(), active_job::Error> {
        // A real job would send the mail. The dependency is registered below.
        let mailer = ctx.service::<Mailer>().expect("mailer registered");
        mailer.send(&self.email, &self.user_id);
        Ok(())
    }
}

#[derive(Clone)]
struct Mailer;

impl Mailer {
    fn send(&self, email: &str, user_id: &u64) {
        println!("welcome {user_id} to {email}");
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = RedisStore::connect("redis://127.0.0.1/").await?;
    let client = Client::new(store.clone());

    let mut registry = active_job::Registry::new();
    registry.register::<Welcome>();

    let mut services = Services::new();
    services.insert(Mailer);

    let mut worker = Worker::new(store, registry);
    worker.services(services);
    worker.config(WorkerConfig {
        queues: vec!["mailers".into(), "default".into()],
        concurrency: 8,
        ..WorkerConfig::default()
    });

    let jid = client
        .enqueue(&Welcome { user_id: 7, email: "ada@example.com".into() })
        .await?;
    println!("queued {jid}");

    let shutdown = tokio_util::sync::CancellationToken::new();
    worker.run(shutdown).await?;
    Ok(())
}
```

A delayed job:

```rust
let jid = client
    .enqueue_in(&Welcome { user_id: 7, email: "ada@example.com".into() }, Duration::from_secs(300))
    .await?;
```

A per-job queue, without changing `Job::queue`:

```rust
client.pending(&job).queue("bulk").wait(Duration::from_secs(60)).enqueue().await?;
```

## Crates

| Crate | What it gives you |
|---|---|
| [`active-job`](crates/active-job) | `Job`, `Client`, `Worker`, `MemoryBroker`, retry policy, codec. No I/O beyond tokio. |
| [`active-job-redis`](crates/active-job-redis) | `RedisStore` on Sidekiq's `queue:*`, `schedule`, `retry`, `dead` and `stat:*` keys. |
| [`active-job-axum`](crates/active-job-axum) | Dashboard router for axum 0.8: HTML pages and JSON. |

The Redis crate is optional. `MemoryBroker` is enough for tests and demos, and
a different store can implement `Broker`.

## ActiveJob mapping

| Rails ActiveJob | active-job | Notes |
|---|---|---|
| `class WelcomeJob < ApplicationJob` | `impl Job for Welcome` | Rust struct, not a class. |
| `WelcomeJob.perform_later(user)` | `client.enqueue(&Welcome { .. }).await?` | Returns a `Jid`. |
| `WelcomeJob.set(wait: 5.minutes).perform_later` | `client.enqueue_in(&job, Dur).await?` | Goes to `schedule`. |
| `WelcomeJob.set(wait_until: at).perform_later` | `client.enqueue_at(&job, at).await?` | `time::OffsetDateTime`. |
| `queue_as :mailers` | `fn queue(&self) -> &'static str { "mailers" }` | The queue key is `queue:mailers`. |
| `retry_on Error, attempts: 5` | `Retry::Times(5)` | `Retry::Never` is `retry: false`. |
| `discard_on` | Return `Ok(())` and log | No discard hook yet. |
| `MyJob.perform_now(a)` | `job.perform(&ctx).await` | Build a `JobContext` in tests. |
| `ActiveJob::Base.queue_adapter` | `Client::new(store)` | The store decides where jobs live. |

The `class` string is `Job::KIND`. Renaming the Rust struct is safe; renaming
`KIND` makes queued jobs unknown to the worker.

## API

| Item | Signature | What it does |
|---|---|---|
| `Job::KIND` | `const KIND: &'static str` | Sidekiq `class`. Stable across releases. |
| `Job::queue` | `fn queue(&self) -> &'static str` | Default queue is `default`. |
| `Job::retry` | `fn retry(&self) -> Retry` | `Default` (25), `Never`, `Times(n)`. |
| `Job::perform` | `async fn perform(&self, &JobContext) -> Result<(), Error>` | The work. |
| `Client::enqueue` | `async fn enqueue<J: Job>(&self, &J) -> Result<Jid, Error>` | Ready queue now. |
| `Client::enqueue_in` | `async fn enqueue_in<J>(&self, &J, Duration)` | Schedule after a delay. |
| `Client::enqueue_at` | `async fn enqueue_at<J>(&self, &J, OffsetDateTime)` | Schedule at a time. |
| `Pending::queue` | `fn queue(self, &str) -> Self` | Override the queue for one job. |
| `Pending::wait` | `fn wait(self, Duration) -> Self` | Delay one job. |
| `Pending::enqueue` | `async fn enqueue(self) -> Result<Jid, Error>` | Send it. |
| `Worker::new` | `fn new(store, Registry) -> Self` | Bind a store and a job set. |
| `Worker::services` | `fn services(&mut self, Services) -> &mut Self` | Register dependencies. |
| `Worker::config` | `fn config(&mut self, WorkerConfig) -> &mut Self` | Queues, concurrency, timing. |
| `Worker::run` | `async fn run(self, CancellationToken) -> Result<(), Error>` | Loop until shutdown. |
| `Worker::tick` | `async fn tick(&self) -> Result<usize, Error>` | One pass; returns jobs run. |
| `JobContext::service` | `fn service<T>(&self) -> Option<Arc<T>>` | A dependency by type. |
| `JobContext::attempt` | `fn attempt(&self) -> u32` | Starts at 1. |
| `JobContext::jid` | `fn jid(&self) -> &str` | 24 lower-case hex chars. |
| `Registry::register` | `fn register<J: Job>(&mut self) -> &mut Self` | Teach the worker a job. |
| `MemoryBroker::new` | `fn new() -> Self` | Test store. Clone it to share. |
| `retry_delay` | `fn retry_delay(n: u32, jitter: u32) -> Duration` | Sidekiq's formula, testable. |

`WorkerConfig`:

| Field | Default | Meaning |
|---|---|---|
| `queues` | `["default"]` | Read order. The first name wins when both have work. |
| `concurrency` | `4` | Jobs in flight. |
| `poll_wait` | `2s` | Blocking fetch timeout. |
| `promote_every` | `1s` | How often due scheduled and retry jobs move to a queue. |

## Retry policy

A failed job goes to the `retry` set with `retry_count` set. Sidekiq's delay:

```text
seconds = retry_count^4 + 15 + jitter
jitter  = random 0..=10 * (retry_count + 1)
delay   = min(seconds, 3600)
```

| Attempt that failed (`retry_count`) | Delay before the next try |
|---|---|
| 0 | 15–25 s |
| 1 | 16–36 s |
| 2 | 31–61 s |
| 3 | 96–136 s |
| 5 | 640–700 s |
| 9 | 1 h (capped) |

Rules:

- `Retry::Default` allows 25 attempts. After the last one the job goes to the
  `dead` set.
- `Retry::Never` sends the first failure straight to `dead`.
- The attempt number in `JobContext` starts at 1. `retry_count` in the payload
  starts at 0, as Sidekiq expects.
- A panic is caught and treated as a failure, so one job cannot kill the
  worker.
- An unknown `class` goes to `dead` with an error. It is never retried forever.
- A payload with more than one argument is rejected at decode time and goes to
  `dead`. 0.1.0 jobs take exactly one argument, the serialized struct.

## The wire format

A queued job is one JSON object, the same shape Sidekiq uses:

```json
{
  "class": "Welcome",
  "args": [{ "user_id": 7, "email": "ada@example.com" }],
  "queue": "mailers",
  "jid": "9f2c1a4b6d8e0f3a5c7b9d1e",
  "retry": 5,
  "enqueued_at": 1765497600.123,
  "retry_count": 0,
  "failed_at": null
}
```

| Field | Type | Notes |
|---|---|---|
| `class` | string | `Job::KIND`. |
| `args` | array | Exactly one element: the job struct as JSON. |
| `queue` | string | No `queue:` prefix in the JSON. |
| `jid` | string | 24 lower-case hex chars. |
| `retry` | `true`, `false` or number | `Retry` mapping. |
| `enqueued_at` | float seconds | Unix epoch. |
| `retry_count` | number | Added on the first failure. |
| `failed_at` | float or null | Last failure time. |

`MAX_PAYLOAD_BYTES` limits one job. Keep arguments small: ids and flags, not
file bodies. Put the body in object storage and pass the key.

## Redis keys

`RedisStore::connect` uses Sidekiq's keys with no prefix:

| Key | Type | Contents |
|---|---|---|
| `queue:{name}` | list | Ready jobs, LPUSH / BRPOP. |
| `queues` | set | Known queue names. |
| `schedule` | sorted set | Jobs with a future `enqueued_at`; score is the time. |
| `retry` | sorted set | Failed jobs waiting for the next attempt. |
| `dead` | sorted set | Jobs that used every attempt. |
| `stat:processed` | counter | Successes. |
| `stat:failed` | counter | Failures. |

`RedisStore::with_namespace(url, "myapp")` prefixes every key with `myapp:`,
so two apps can share one Redis server without sharing queues.

Removal from `retry` and `dead` is by exact member, so two jobs with the same
`jid` cannot remove each other. Promotion moves every due member atomically
per member.

## Dashboard

```rust
use active_job::MemoryBroker;
use active_job_axum::{Auth, Dashboard};

let dashboard = Dashboard::new(MemoryBroker::new(), Auth::Bearer("change-me".into()));
let app = dashboard.router();
```

| Route | Auth | What it shows |
|---|---|---|
| `GET /` | none | Read-only HTML page: counters, queue sizes and the sets. |
| `GET /stats` | bearer | JSON: `processed`, `failed`, `queues`, `scheduled`, `retrying`, `dead`. |
| `GET /queues` | bearer | JSON queue sizes. |
| `GET /scheduled`, `GET /retries`, `GET /dead` | bearer | JSON page of one set. |
| `POST /retries/{jid}/retry` | bearer | Move one retry to its queue now. |
| `DELETE /retries/{jid}`, `DELETE /dead/{jid}` | bearer | Remove one job. |

`Auth::Bearer(token)` checks `Authorization: Bearer <token>`. `Auth::Open`
skips the check and logs a warning. Only `/` is public. Put the router behind
TLS and a reverse proxy; the dashboard has no CSRF token and no user accounts.
See the [axum crate README](crates/active-job-axum/README.md).

## Demo

The workspace has a demo binary with an in-memory store:

```sh
cargo run -p demo
```

It queues one job, runs one tick, and prints the JSON stats. Use it to see the
flow without Redis. With a Redis server:

```sh
docker run --rm -p 6379:6379 redis:7
ACTIVE_JOB_REDIS_URL=redis://127.0.0.1/ cargo run -p demo
```

## Testing

```sh
cargo test --workspace          # 58 tests + 1 doc test
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
```

Eight Redis tests need a server. Set `ACTIVE_JOB_TEST_REDIS`:

```sh
docker run --rm -p 6379:6379 redis:7
ACTIVE_JOB_TEST_REDIS=redis://127.0.0.1/ cargo test --workspace
```

Without the variable they print `skipped` and pass. CI runs a Redis 7 service,
so a skip fails the job.

The Sidekiq compatibility test drives a real Sidekiq client and server. It
needs Ruby and the sidekiq gem:

```sh
gem install sidekiq
ACTIVE_JOB_TEST_REDIS=redis://127.0.0.1:6379/15 ACTIVE_JOB_TEST_SIDEKIQ=1 \
  cargo test -p active-job-redis --test sidekiq_compat -- --nocapture --test-threads=1
```

CI runs it against Sidekiq 7.3 and Sidekiq 8.1.

Tests cover the codec, the retry policy, promotion, the retry and dead sets,
the exact-member removal, the dashboard routes and a full enqueue-run-retry
loop.

## Production notes

- **At-least-once.** A worker crash after `perform` but before the ack can run
  the job twice. Make jobs idempotent. Use `ctx.jid()` as a dedupe key.
- **One argument.** Split work by job type, not by arity. A multi-arg payload
  is not accepted.
- **Queue priority is polling order.** The worker asks each queue in turn. It
  is not a strict priority scheduler.
- **Clock.** Scheduling uses `OffsetDateTime::now_utc()`. Keep worker clocks
  in sync (NTP). A skewed clock delays or advances promotion.
- **Redis persistence.** Retry and dead sets are only as durable as Redis.
  Enable AOF or RDB if those sets matter.
- **Shutdown.** Cancel the token and let `run` return. In-flight jobs finish;
  queued jobs stay for the next worker.
- **Monitoring.** Poll `/api/stats`. Alert on a growing `dead` set and a
  growing `retries` set.

## Limits

| Not in 0.1.0 | Workaround |
|---|---|
| Cron and periodic jobs | Queue with `enqueue_at` from your scheduler. |
| Unique jobs | Dedupe in `perform` by `ctx.jid()` or a key you choose. |
| Batches and callbacks | Chain jobs; enqueue the next one at the end. |
| Middleware | Wrap `perform` yourself, or use `Services`. |
| Multiple arguments | One struct with named fields. |
| Ruby `ActiveJob` subclasses | A Rust `Job` maps to a Sidekiq worker, not to a Ruby class. |
| Web UI parity with Sidekiq | The dashboard shows counters and sets; it does not edit job arguments. |
| Publish to crates.io | Not published yet. Build from git or path. |

The plan for 0.2: cron, a unique-job key, and a `retry`/`dead` edit API.

## License

MIT. See [LICENSE](LICENSE).
