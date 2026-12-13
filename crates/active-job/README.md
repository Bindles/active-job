# active-job

ActiveJob-shaped jobs for Rust, with no store built in.

This crate holds the job trait, the client, the worker, the retry policy, the
payload and the in-memory broker. Add [`active-job-redis`](https://github.com/Bindles/active-job#crates)
for Sidekiq's Redis protocol, or implement `Broker` for your own store.

Part of [#rustports](https://github.com/Bindles/bindles#rust-ports).

- [Model](#model)
- [Install](#install)
- [A job](#a-job)
- [Enqueue](#enqueue)
- [Run](#run)
- [Dependencies](#dependencies)
- [Retry](#retry)
- [Stores](#stores)
- [Wire format](#wire-format)
- [Errors](#errors)
- [Tests](#tests)
- [Limits](#limits)

## Model

| Part | Type | Lives in |
|---|---|---|
| The work | `Job` | Your crate. |
| A queued job | `Payload` | Bytes on the queue. |
| Send side | `Client<B>` | Producer process. |
| Consume side | `Worker<B>` | Worker process. |
| The store | `Broker` | `MemoryBroker`, Redis, or yours. |
| Job ids | `Jid` | 24 lower-case hex chars. |

`Job` has no reference to a store. That is what lets a Ruby producer and a Rust
worker share one queue: the payload is the contract.

## Install

```toml
[dependencies]
active-job = { git = "https://github.com/Bindles/active-job" }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
async-trait = "0.1"
serde = { version = "1", features = ["derive"] }
```

> **When the crate is published.** On crates.io the same dependency takes a version:
> `active-job = "0.1.0"` instead of `git = "..."`. The exact
> lines to change are in the
> [release checklist](https://github.com/Bindles/bindles/blob/main/RELEASE.md).

Not on crates.io yet. Use the git dependency above.

No default features are needed. The crate uses tokio for time and tasks,
`serde_json` for the codec, and `thiserror` for errors.

## A job

```rust
use active_job::{Job, JobContext};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct ResizeImage {
    pub key: String,
    pub width: u32,
}

#[async_trait::async_trait]
impl Job for ResizeImage {
    const KIND: &'static str = "ResizeImage";

    fn queue(&self) -> &'static str {
        "images"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<(), active_job::Error> {
        println!("{} attempt {} for {}", ctx.jid(), ctx.attempt(), self.key);
        // Do the work. Return Err to retry.
        Ok(())
    }
}
```

`KIND` is the Sidekiq `class`. Keep it stable. Renaming the Rust type is fine;
renaming `KIND` makes jobs already in Redis unknown.

`perform` is `async fn` in the trait, so the implementation returns a future.
The trait is `Send + Sync + 'static` and the struct must be
`Serialize + DeserializeOwned`.

### Test a job without a queue

```rust
let ctx = JobContext::new(
    "000000000000000000000000",
    ResizeImage::KIND,
    "images",
    1,
    Services::new(),
);
job.perform(&ctx).await.unwrap();
```

## Enqueue

```rust
let store = RedisStore::connect("redis://127.0.0.1/").await?;
let client = Client::new(store);

let job = ResizeImage { key: "a.jpg".into(), width: 800 };

let jid = client.enqueue(&job).await?;                       // now
let jid = client.enqueue_in(&job, Duration::from_secs(60)).await?;
let jid = client.enqueue_at(&job, OffsetDateTime::now_utc() + Duration::minutes(5)).await?;
```

`Pending` changes the queue or the wait for one job:

```rust
let jid = client
    .pending(&job)
    .queue("bulk")
    .wait(Duration::from_secs(30))
    .enqueue()
    .await?;
```

The `Jid` is generated client-side, so you can log it before the job runs.

| Call | Goes to | When it runs |
|---|---|---|
| `enqueue` | `queue:{queue}` | As soon as a worker fetches. |
| `enqueue_in` | `schedule` | After the delay, when a worker promotes. |
| `enqueue_at` | `schedule` | At that time, when a worker promotes. |

## Run

```rust
use active_job::{Registry, Worker, WorkerConfig, Services};

let mut registry = Registry::new();
registry.register::<ResizeImage>();

let mut worker = Worker::new(store, registry);
worker.config(WorkerConfig {
    queues: vec!["images".into(), "default".into()],
    concurrency: 4,
    poll_wait: std::time::Duration::from_secs(2),
    promote_every: std::time::Duration::from_secs(1),
});

let shutdown = tokio_util::sync::CancellationToken::new();
worker.run(shutdown).await?;
```

`run` loops until the token is cancelled:

1. Promote due jobs from `schedule` and `retry`.
2. Fetch up to `concurrency` jobs from the queue list.
3. Run them on the tokio runtime.
4. Apply the retry policy on failure.
5. Wait up to `promote_every`, then repeat.

`tick` is one pass. It returns how many jobs ran. A test can call `tick` twice
and assert the result.

If you run more than one worker, every worker promotes. Promotion is idempotent
per member, so a job moves once.

## Dependencies

Jobs receive dependencies by type. This keeps the struct serializable:

```rust
let mut services = Services::new();
services.insert(Mailer);

// In perform:
let mailer: Arc<Mailer> = ctx.service::<Mailer>().expect("mailer");
```

One value per type. For two of the same type, wrap them in newtypes, for
example `struct PrimaryDb(Pool);` and `struct ReplicaDb(Pool);`.

## Retry

```rust
fn retry(&self) -> active_job::Retry {
    active_job::Retry::Times(3)
}
```

| Value | Attempts | On the last failure |
|---|---|---|
| `Retry::Default` | 25 | `dead` |
| `Retry::Times(n)` | n | `dead` |
| `Retry::Never` | 0 | `dead` at once |

The delay is Sidekiq's: `n^4 + 15 + jitter` seconds, capped at one hour, with
`n` = `retry_count` starting at 0. Use `retry_delay(n, jitter)` to see the
value without a worker.

`rescue` and `discard` do not exist. Return `Ok(())` to drop a job, or use
`Retry::Never`.

## Stores

### MemoryBroker

For tests and demos. Clone it to share one store between a client and a worker.

```rust
use active_job::{Client, MemoryBroker};

let store = MemoryBroker::new();
let client = Client::new(store.clone());
```

No persistence. A drop loses every job.

### Your own store

Implement `Broker`:

| Method | Contract |
|---|---|
| `push` | Put a payload on its ready queue. |
| `schedule` | Put it in the scheduled set at a time. |
| `fetch` | Block up to `wait`, return one job, prefer earlier queues. |
| `retry_at` | Put a failed job in the retry set. |
| `dead` | Put a final failure in the dead set. |
| `promote_due` | Move due scheduled and retry jobs to queues; return a count. |
| `stats` | Counters and sizes for the dashboard. |
| `list` | One page of a set, newest first. |
| `remove` | Remove one exact payload; return whether it was there. |
| `requeue` | Move a retry or dead job to its queue now. |
| `bump` | Increment `processed` or `failed`. |

The trait is async and `Send + Sync + Clone`. Keep `fetch` fair across queues.

## Wire format

`encode` writes one JSON object; `decode` reads it. Both are public, so you can
inspect a queue without a worker.

```rust
let payload = active_job::payload_for(&job, "images").unwrap();
let bytes = active_job::encode(&payload)?;
let payload = active_job::decode(&bytes)?;
```

`MAX_PAYLOAD_BYTES` is the ceiling for one job. An oversized job fails at
`encode`, before it reaches the store.

Fields: `class`, `args` (one element), `queue`, `jid`, `retry`, `enqueued_at`,
and after a failure `retry_count` and `failed_at`. The exact keys are the
Sidekiq keys. A payload with zero or two args is rejected.

## Errors

`active_job::Error` has seven variants:

| Variant | Cause |
|---|---|
| `UnknownJob(String)` | No job is registered for that `class`; the job goes to `dead`. |
| `Broker(String)` | The store failed. |
| `Json` | The payload is not valid JSON, or the job did not deserialize. |
| `Job(String)` | The job's own `perform` failed. |
| `TooLarge` | The payload is over the 1 MiB cap. |
| `Jid` | A jid is not 24 lower-case hex chars. |
| `Invalid(String)` | A value the caller passed is not valid. |

A job failure is `Error::Job`, not a separate type. Put the detail in the
message: `Error::Job(format!("resize failed: {error}"))`. The worker treats
`Job`, `Broker`, `Json` and `UnknownJob` as failures; `TooLarge`, `Jid` and
`Invalid` are local validation errors.

## Tests

```sh
cargo test -p active-job
cargo clippy -p active-job --all-targets -- -D warnings
```

The crate's tests do not need Redis. They cover the codec round trip, bad
payloads, the retry delay table, `MemoryBroker` ordering, `Registry` lookups
and the worker's retry and dead transitions.

## Limits

- One argument per job.
- No cron, batches, uniqueness or middleware.
- No structured error payload from a job; only the message.
- `fetch` blocks with a timeout; a store that cannot block returns `None`.

## License

MIT.
