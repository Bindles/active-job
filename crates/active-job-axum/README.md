# active-job-axum

A Sidekiq-style dashboard for [`active-job`](https://github.com/Bindles/active-job),
as an axum 0.8 router.

It reads any `Broker`: the in-memory store in tests, Redis in production. One
public HTML page shows the counters and the sets. JSON routes read the sets and
repair them, behind a bearer token.

Part of [#rustports](https://github.com/Bindles/bindles#rust-ports).

- [Install](#install)
- [Mount](#mount)
- [Routes](#routes)
- [Auth](#auth)
- [HTML page](#html-page)
- [Repair actions](#repair-actions)
- [Examples](#examples)
- [Security](#security)
- [Tests](#tests)
- [Limits](#limits)

## Install

```toml
[dependencies]
active-job = { git = "https://github.com/Bindles/active-job" }
active-job-axum = { git = "https://github.com/Bindles/active-job" }
axum = "0.8"
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

> **When the crate is published.** On crates.io the same dependency takes a version:
> `active-job-axum = "0.1.0"` instead of `git = "..."`. The exact
> lines to change are in the
> [release checklist](https://github.com/Bindles/bindles/blob/main/RELEASE.md).

Not on crates.io yet. Use the git dependency above.

For a real deployment, add `tower-http` for TLS, compression and request
tracing.

## Mount

```rust
use active_job::MemoryBroker;
use active_job_axum::{Auth, Dashboard};

let dashboard = Dashboard::new(MemoryBroker::new(), Auth::Bearer("change-me".into()));
let app = dashboard.router();
```

The router has its own state. Mount it at the root or nest it:

```rust
let app = axum::Router::new()
    .nest("/jobs", dashboard.router());
```

With the nest, the public page is `/jobs/`, and `/jobs/stats` needs the token.

The broker must be `Broker + 'static`. `MemoryBroker` is `Clone`, and so is
`RedisStore`, so the dashboard can share a store with the worker.

## Routes

| Method | Path | Auth | Response |
|---|---|---|---|
| GET | `/` | none | HTML page with counters, queues and set sizes. |
| GET | `/stats` | bearer | JSON `Stats`. |
| GET | `/queues` | bearer | JSON map of queue name to size. |
| GET | `/scheduled` | bearer | JSON page from the scheduled set. |
| GET | `/retries` | bearer | JSON page from the retry set. |
| GET | `/dead` | bearer | JSON page from the dead set. |
| POST | `/retries/{jid}/retry` | bearer | Requeue that retry now. |
| DELETE | `/retries/{jid}` | bearer | Remove that retry. |
| DELETE | `/dead/{jid}` | bearer | Remove that job from dead. |

A `jid` that is not in the set answers `404`. A store failure answers `500`.
The body limit is 16 KiB; these routes take no body.

Example:

```sh
curl -H 'Authorization: Bearer change-me' http://127.0.0.1:3000/stats
```

```json
{
  "processed": 128,
  "failed": 3,
  "queues": { "default": 4, "mailers": 0 },
  "scheduled": 2,
  "retrying": 1,
  "dead": 0
}
```

## Auth

`Auth` has two values:

| Value | Effect |
|---|---|
| `Auth::Bearer(token)` | Every route except `/` needs `Authorization: Bearer <token>`. |
| `Auth::Open` | No check. A warning is logged at startup. |

There is no basic auth and no user table. The token is compared in constant
time. If you need several users, put an auth proxy in front.

`/` is public on purpose: it shows counts, not job payloads. If the counts are
sensitive, mount the whole router behind your own auth layer instead.

## HTML page

`/` renders one page with:

- `processed`, `failed`, `scheduled`, `retrying` and `dead` counters.
- A row per queue with its ready size.
- The five most recent retry jobs, with class, queue and jid.
- A refresh link and a note that the page is read-only.

No JavaScript, no external assets. It works behind a strict content security
policy and in a text browser.

## Repair actions

A retry that will never succeed, or a dead job you want to run again, is one
call:

```sh
# Run the retry now, on its own queue.
curl -X POST -H 'Authorization: Bearer change-me' \
  http://127.0.0.1:3000/retries/9f2c1a4b6d8e0f3a5c7b9d1e/retry

# Drop a dead job for good.
curl -X DELETE -H 'Authorization: Bearer change-me' \
  http://127.0.0.1:3000/dead/9f2c1a4b6d8e0f3a5c7b9d1e
```

The remove is exact-member: it finds the payload with that jid in the set and
removes that payload. It does not remove a different job with the same jid.

## Examples

A worker and a dashboard in one process:

```rust
use active_job::{Client, MemoryBroker, Registry, Worker};
use active_job_axum::{Auth, Dashboard};
use tokio_util::sync::CancellationToken;

let store = MemoryBroker::new();

let mut registry = Registry::new();
registry.register::<Welcome>();

let worker = Worker::new(store.clone(), registry);
let dashboard = Dashboard::new(store.clone(), Auth::Open).router();

let app = axum::Router::new()
    .merge(dashboard)
    .route("/health", axum::routing::get(|| async { "ok" }));

let shutdown = CancellationToken::new();
let server = axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3000").await?, app)
    .with_graceful_shutdown(shutdown.clone().cancelled_owned());

tokio::select! {
    _ = server => {},
    _ = worker.run(shutdown.clone()) => {},
}
```

Do not expose `Auth::Open` on a public address.

## Security

- Use `Auth::Bearer` with a random token of at least 32 bytes.
- Terminate TLS in a proxy. This crate does not do TLS.
- Rate limit the repair routes. Each call is one Redis write.
- The HTML page escapes every field. Do not add raw job arguments to it.
- The dashboard does not show job arguments. Keep secrets out of the payload
  anyway, because Sidekiq's own UI and Redis show them.

## Tests

```sh
cargo test -p active-job-axum
```

The tests build a `MemoryBroker`, seed jobs, and call the router with
`tower::ServiceExt::oneshot`. They check:

- `/` is public and shows the counters.
- A guarded route without a token answers `401`.
- A wrong token answers `401`.
- `/stats` returns the JSON shape.
- A repair action moves or removes the right job.
- An unknown jid answers `404`.

## Limits

- Read-only HTML; no forms.
- No pagination controls; JSON routes return one page.
- No scheduled-job editing.
- No Sidekiq UI parity: no process list, no history charts.
- No CSRF protection; use a token and a trusted network.

## License

MIT.
