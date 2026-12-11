# active-job-axum

A Sidekiq-style dashboard for [`active-job`](https://crates.io/crates/active-job).

```rust
use active_job::MemoryBroker;
use active_job_axum::{Auth, Dashboard};

let dashboard = Dashboard::new(MemoryBroker::new(), Auth::Bearer("token".to_owned()));
let app = dashboard.router();
# let _ = app;
```

## Routes

| Method | Path | Answer |
|---|---|---|
| GET | `/stats` | processed, failed, queue sizes |
| GET | `/queues` | queue names and sizes |
| GET | `/scheduled` | 50 per page |
| GET | `/retries` | 50 per page |
| GET | `/dead` | 50 per page |
| POST | `/retries/{jid}/retry` | `204`, moves the job to its queue |
| DELETE | `/retries/{jid}` | `204` |
| DELETE | `/dead/{jid}` | `204` |
| GET | `/` | HTML: stats, queues, retries, dead |

Every JSON route needs `Authorization: Bearer <token>`, compared in constant
time with `subtle`. `/` embeds no secret and shows no token. `Auth::Open` is
explicit and logs one warning.

All HTML is escaped by hand; job classes, ids and error messages are untrusted.
The POST body cap is 16 KiB.

## iron

```rust,ignore
let mut app = iron::Application::new("jobs");
app.mount(dashboard.router());
```

MSRV 1.89, edition 2021, MIT.
