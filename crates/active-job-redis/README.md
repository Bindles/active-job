# active-job-redis

The Sidekiq-compatible Redis store for [`active-job`](https://crates.io/crates/active-job).

```rust
use active_job::{Broker, Client};
use active_job_redis::RedisStore;

# #[tokio::main]
# async fn main() {
let broker = RedisStore::connect("redis://127.0.0.1/").await.unwrap();
let client = Client::new(broker);
// client.enqueue(&job).await?;
# }
```

## Keys

| Key | Type | Use |
|---|---|---|
| `queue:{name}` | list | `LPUSH` on enqueue, `BRPOP` on fetch |
| `queues` | set | every queue name |
| `schedule` | zset | jobs with a future `enqueued_at` |
| `retry` | zset | jobs waiting for their next attempt |
| `dead` | zset | jobs that used every attempt |
| `stat:processed`, `stat:failed` | counter | `INCR` after a run |

Scores are epoch seconds with millisecond precision. A promotion `ZREM`s the
member before it `LPUSH`es it, so two workers cannot promote the same job
twice.

Use `RedisStore::with_namespace(url, "app")` to prefix every key with
`app:`. The default namespace is empty, which matches Sidekiq.

## Tests

The suite needs a Redis server:

```sh
ACTIVE_JOB_TEST_REDIS=redis://127.0.0.1/ cargo test -p active-job-redis
```

Without the variable every test prints `skipped` and passes, so the workspace
gate needs no server.

MSRV 1.89 (redis 1.8; redis 2.0 needs rustc 1.96), edition 2021, MIT.
