//! The wire format against a real Sidekiq process in Ruby.
//!
//! Sidekiq pushes a job and a Rust worker runs it. Then a Rust client pushes a
//! job and the `sidekiq` command runs it. Both need Redis and Ruby with the
//! sidekiq gem installed:
//!
//! ```sh
//! gem install sidekiq
//! ACTIVE_JOB_TEST_REDIS=redis://127.0.0.1:6379/15 ACTIVE_JOB_TEST_SIDEKIQ=1 \
//!   cargo test -p active-job-redis --test sidekiq_compat -- --nocapture --test-threads=1
//! ```
//!
//! Without `ACTIVE_JOB_TEST_SIDEKIQ` each test prints `skipped` and passes. CI
//! runs them against Sidekiq 7 and against Sidekiq 8.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use active_job::{Broker, Error, Job, JobContext, Registry, Worker, WorkerConfig};
use active_job_redis::RedisStore;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

static RAN: Mutex<Vec<(String, i64, String)>> = Mutex::new(Vec::new());

#[derive(Debug, Serialize, Deserialize)]
struct WireWorker {
    n: i64,
    note: String,
}

#[async_trait]
impl Job for WireWorker {
    const KIND: &'static str = "WireWorker";

    async fn perform(&self, ctx: &JobContext) -> Result<(), Error> {
        RAN.lock()
            .unwrap()
            .push((ctx.jid().to_owned(), self.n, self.note.clone()));
        Ok(())
    }
}

/// One test's own queue on the shared Redis server.
struct Sidekiq {
    url: String,
    queue: String,
    dir: PathBuf,
}

impl Sidekiq {
    fn start(test: &str) -> Option<Self> {
        if std::env::var("ACTIVE_JOB_TEST_SIDEKIQ").is_err() {
            println!("skipped: ACTIVE_JOB_TEST_SIDEKIQ is not set");
            return None;
        }

        let url = std::env::var("ACTIVE_JOB_TEST_REDIS")
            .expect("ACTIVE_JOB_TEST_SIDEKIQ needs ACTIVE_JOB_TEST_REDIS");
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let queue = format!("wire-{test}-{}-{stamp}", std::process::id());
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sidekiq");

        Some(Self { url, queue, dir })
    }

    /// Run one Ruby helper with this test's Redis and queue.
    fn ruby(&self, script: &str, env: &[(&str, &str)]) -> String {
        let output = Command::new("ruby")
            .arg(self.dir.join(script))
            .current_dir(&self.dir)
            .env("REDIS_URL", &self.url)
            .env("WIRE_QUEUE", &self.queue)
            .envs(env.iter().copied())
            .output()
            .expect("ruby should start; the module docs say how to install it");

        if !output.status.success() {
            panic!(
                "ruby {script} failed: {}\nstderr: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
        }

        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }

    /// Remove this test's queue and marker, so a rerun starts clean.
    async fn clean(&self) {
        let Ok(client) = redis::Client::open(self.url.as_str()) else {
            return;
        };
        let Ok(mut connection) = client.get_multiplexed_async_connection().await else {
            return;
        };

        let _: Result<u64, _> = redis::cmd("DEL")
            .arg(format!("queue:{}", self.queue))
            .query_async(&mut connection)
            .await;
        let _: Result<u64, _> = redis::cmd("SREM")
            .arg("queues")
            .arg(&self.queue)
            .query_async(&mut connection)
            .await;
        let _: Result<u64, _> = redis::cmd("DEL")
            .arg(format!("{}:done", self.queue))
            .query_async(&mut connection)
            .await;
    }
}

/// The jid from `push.rb`. A gem may print a banner first, so read the last
/// line that is a JSON object.
fn pushed_jid(output: &str) -> String {
    output
        .lines()
        .rev()
        .find_map(|line| {
            let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
            value["jid"].as_str().map(str::to_owned)
        })
        .unwrap_or_else(|| panic!("push.rb did not print a jid. Output:\n{output}"))
}

#[tokio::test]
async fn a_sidekiq_job_runs_on_a_rust_worker() {
    let Some(sidekiq) = Sidekiq::start("ruby-to-rust") else {
        return;
    };
    sidekiq.clean().await;

    // A real Sidekiq client writes the job with its own encoder.
    let pushed = sidekiq.ruby("push.rb", &[("WIRE_ARGS", r#"{"n":7,"note":"ruby"}"#)]);
    let jid = pushed_jid(&pushed);

    let store = RedisStore::connect(&sidekiq.url).await.expect("connect");
    let mut registry = Registry::new();
    registry.register::<WireWorker>();

    let mut worker = Worker::new(store, registry);
    worker.config(WorkerConfig {
        queues: vec![sidekiq.queue.clone()],
        concurrency: 1,
        poll_wait: Duration::ZERO,
        promote_every: Duration::ZERO,
    });

    assert_eq!(
        worker.tick().await.unwrap(),
        1,
        "the Ruby job should be ready on the queue"
    );

    {
        let ran = RAN.lock().unwrap();
        let job = ran
            .iter()
            .find(|(ran_jid, ..)| *ran_jid == jid)
            .expect("the Ruby job should run on the Rust worker");
        assert_eq!(job.1, 7);
        assert_eq!(job.2, "ruby");
    }

    sidekiq.clean().await;
}

#[tokio::test]
async fn sidekiq_runs_a_rust_job() {
    let Some(sidekiq) = Sidekiq::start("rust-to-ruby") else {
        return;
    };
    sidekiq.clean().await;

    // A Rust client writes the job with this crate's encoder.
    let store = RedisStore::connect(&sidekiq.url).await.expect("connect");
    let job = WireWorker {
        n: 11,
        note: "rust".to_owned(),
    };
    let payload = active_job::payload_for(&job, &sidekiq.queue, OffsetDateTime::now_utc()).unwrap();
    store.push(&payload).await.unwrap();

    let done = format!("{}:done", sidekiq.queue);
    let log = std::env::temp_dir().join(format!("{}-sidekiq.log", sidekiq.queue));
    let file = fs::File::create(&log).unwrap();

    // The real Sidekiq CLI, one thread, one queue. REDIS_URL is Sidekiq's
    // documented way to pick the server.
    let mut child = Command::new("sidekiq")
        .args(["-r", "./worker.rb", "-q", sidekiq.queue.as_str(), "-c", "1"])
        .current_dir(&sidekiq.dir)
        .env("REDIS_URL", &sidekiq.url)
        .env("WIRE_DONE_KEY", &done)
        .stdout(Stdio::from(file.try_clone().unwrap()))
        .stderr(Stdio::from(file))
        .spawn()
        .expect("the sidekiq command should start; the module docs say how to install it");

    let client = redis::Client::open(sidekiq.url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(90);

    let seen = loop {
        let value: Option<String> = redis::cmd("GET")
            .arg(&done)
            .query_async(&mut connection)
            .await
            .unwrap();

        if let Some(value) = value {
            break value;
        }

        if Instant::now() > deadline {
            let _ = child.kill();
            let text = fs::read_to_string(&log).unwrap_or_default();
            panic!("Sidekiq did not run the Rust job in 90 seconds. Log:\n{text}");
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    };

    let _ = child.kill();
    let _ = child.wait();

    let seen: serde_json::Value = serde_json::from_str(&seen).expect("worker.rb writes JSON");
    assert_eq!(seen["jid"], payload.jid);
    assert_eq!(seen["arg"]["n"], 11);
    assert_eq!(seen["arg"]["note"], "rust");

    sidekiq.clean().await;
}
