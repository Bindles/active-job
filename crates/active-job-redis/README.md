# active-job-redis

The Sidekiq-compatible Redis store for [`active-job`](https://github.com/Bindles/active-job).

Jobs live under the same keys Sidekiq uses, so a Rust worker can take work from
a queue that a Ruby producer filled, and the Sidekiq dashboard can read the
sets your Rust worker writes.

Part of [#rustports](https://github.com/Bindles/bindles#rust-ports).

- [Install](#install)
- [Connect](#connect)
- [Keys](#keys)
- [Operations](#operations)
- [Promotion](#promotion)
- [Retry and dead](#retry-and-dead)
- [Dashboard](#dashboard)
- [Two apps on one server](#two-apps-on-one-server)
- [Tests](#tests)
- [Production notes](#production-notes)
- [Limits](#limits)

## Install

```toml
[dependencies]
active-job = { git = "https://github.com/Bindles/active-job" }
active-job-redis = { git = "https://github.com/Bindles/active-job" }
```

> **When the crate is published.** On crates.io the same dependency takes a version:
> `active-job-redis = "0.1.0"` instead of `git = "..."`. The exact
> lines to change are in the
> [release checklist](https://github.com/Bindles/bindles/blob/main/RELEASE.md).

Not on crates.io yet. Use the git dependency above.

The crate uses `redis` 0.27 with tokio and a connection manager. No Redis
server is needed to compile or to run the unit tests.

## Connect

```rust
use active_job::Client;
use active_job_redis::RedisStore;

let store = RedisStore::connect("redis://127.0.0.1/").await?;
let client = Client::new(store);
```

`RedisStore` is `Clone`. Each clone shares the connection manager, so cloning
is cheap and a client and a worker can use the same value.

URL forms:

| URL | Meaning |
|---|---|
| `redis://127.0.0.1/` | Local server, database 0. |
| `redis://127.0.0.1:6380/2` | Port 6380, database 2. |
| `rediss://user:pass@host/0` | TLS, with credentials. |

`connect` does not ping. The first command reports a bad server.

## Keys

No prefix by default, to match Sidekiq:

| Key | Redis type | Written by | Read by |
|---|---|---|---|
| `queue:{name}` | list | `push` | `fetch` |
| `queues` | set | `push` | Sidekiq dashboard, your ops |
| `schedule` | sorted set | `schedule` | `promote_due` |
| `retry` | sorted set | `retry_at` | `promote_due`, `list` |
| `dead` | sorted set | `dead` | `list`, `requeue` |
| `stat:processed` | string counter | `bump` | `stats` |
| `stat:failed` | string counter | `bump` | `stats` |

The score in `schedule`, `retry` and `dead` is the Unix time when the job is
due, in seconds with a fractional part.

## Operations

| Method | Redis command | Notes |
|---|---|---|
| `push` | `LPUSH queue:{q}`, `SADD queues q` | The `queues` set feeds Sidekiq's UI. |
| `fetch` | `BRPOP q1 q2 ... timeout` | Blocks up to `wait`; first queue has priority. |
| `schedule` | `ZADD schedule at json` | Exact `at`. |
| `retry_at` | `ZADD retry at json` | Exact `at`. |
| `dead` | `ZADD dead now json` | Newest last score. |
| `promote_due` | `ZRANGEBYSCORE` + `ZREM` + `LPUSH` | Due members only. |
| `stats` | `LLEN`, `ZCARD`, `GET` | One round trip per number. |
| `list` | `ZREVRANGE` | Newest score first. |
| `remove` | `ZREM` exact member | By full JSON, not by jid alone. |
| `requeue` | `ZREM` + `LPUSH` | For a retry or dead job. |

Removal uses the exact member bytes. Two jobs with the same `jid` in one set
cannot remove each other. This was a bug in early builds; the test
`removes_only_the_exact_member` guards it.

## Promotion

`promote_due(now)`:

1. Read members of `schedule` with score <= now.
2. For each member, remove it and push it to its queue.
3. Do the same for `retry`.
4. Return how many jobs moved.

Each job moves at most once per call. If two workers promote at the same
moment, the loser's `ZREM` removes nothing and it does not push a second copy.
A job that was already fetched stays fetched.

Promotion runs on every worker tick by default: once per second. With many
workers this is a repeated read of two small sorted sets. Tune
`promote_every` if the sets are large.

## Retry and dead

The worker computes the delay and calls `retry_at`. The store does not decide
the policy; it only stores the set.

- `retry_count` starts at 0 on the first failure, as Sidekiq expects.
- The 25th failure goes to `dead`.
- `Retry::Never` goes to `dead` on the first failure.
- An unknown class goes to `dead`, not to `retry`.

See the [active-job README](https://github.com/Bindles/active-job#retry-policy)
for the delay table.

## Dashboard

`active-job-axum` reads `stats`, `list` and `requeue` from this store, so the
dashboard shows the same numbers Sidekiq would.

```rust
use active_job_axum::{Auth, Dashboard};

let app = Dashboard::new(store.clone(), Auth::Bearer("token".into())).router();
```

## Two apps on one server

Use a namespace:

```rust
let store = RedisStore::with_namespace("redis://127.0.0.1/", "billing").await?;
```

Every key becomes `billing:queue:default`, `billing:retry`, and so on. The
namespace is not visible to Sidekiq's dashboard unless you point it at the same
prefix. Two apps that both use the default prefix share queues and counters.

Pick one:

- Same prefix: shared queues. Good for a Ruby-to-Rust migration.
- Different prefixes: separate queues on one server.

Do not change the prefix while jobs are queued; the old keys become invisible.

## Tests

```sh
cargo test -p active-job-redis
```

Eight tests need a server. Set `ACTIVE_JOB_TEST_REDIS`:

```sh
docker run --rm -p 6379:6379 redis:7
ACTIVE_JOB_TEST_REDIS=redis://127.0.0.1/ cargo test -p active-job-redis
```

Without the variable they print `skipped` and pass. CI runs a Redis 7 service,
so a skip fails the job.

The wire compatibility test uses a real Sidekiq client and server:

```sh
gem install sidekiq
ACTIVE_JOB_TEST_REDIS=redis://127.0.0.1:6379/15 ACTIVE_JOB_TEST_SIDEKIQ=1 \
  cargo test -p active-job-redis --test sidekiq_compat -- --nocapture
```

CI runs it against Sidekiq 7.3 and 8.1.

They cover push and fetch order, schedule and promotion, retry and dead moves,
exact-member removal, counters and namespacing. Use a dedicated database or a
throwaway server: the tests write real keys.

## Production notes

- **At-least-once.** `fetch` removes the job from the queue before `perform`.
  A crash after the fetch loses the running job unless your process supervisor
  requeues it. Sidekiq has a private working set for this; 0.1.0 does not.
- **Visibility.** Jobs in flight are not visible in the dashboard.
- **Persistence.** Enable AOF with `appendfsync everysec` if retry and dead sets
  matter. Without it, a restart loses recent failures.
- **Memory.** Each queued job is one JSON string. Keep payloads small; use a
  pointer to a blob for large data.
- **Blocking.** `fetch` uses `BRPOP` with a timeout. One fetch holds one
  connection. With concurrency N, the worker needs up to N connections from the
  pool, plus one for promotion.
- **Clock.** Promotion compares Redis scores to the worker's clock. Keep hosts
  on NTP.
- **Counters.** `stat:processed` and `stat:failed` grow forever. They are
  counters, not rates. Reset them from your ops tool if needed.

## Limits

- No working set, no orphan reaper.
- No Redis Cluster sharding across keys; one logical database.
- No Lua scripts. Promotion is a pipeline, not one transaction.
- `stats` issues several commands; it is not a snapshot.
- No authentication beyond the URL.

## License

MIT.
