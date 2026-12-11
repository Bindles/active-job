//! The dashboard, exercised with `tower`'s `oneshot` and a fake broker.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use active_job::{Broker, Counter, Error, Payload, RetryField, Set, Stats};
use active_job_axum::{Auth, Dashboard};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use time::OffsetDateTime;
use tower::ServiceExt;

#[derive(Clone, Default)]
struct Fake {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    queues: HashMap<String, VecDeque<Payload>>,
    scheduled: Vec<Payload>,
    retry: Vec<Payload>,
    dead: Vec<Payload>,
    processed: u64,
    failed: u64,
}

fn job(jid: &str, class: &str) -> Payload {
    Payload {
        class: class.to_owned(),
        args: vec![serde_json::json!({ "hello": "world" })],
        queue: "default".to_owned(),
        jid: jid.to_owned(),
        created_at: 0,
        enqueued_at: Some(0),
        retry: RetryField::Flag(true),
        retry_count: None,
        failed_at: None,
        retried_at: None,
        error_message: None,
        error_class: None,
        retry_queue: None,
        extra: serde_json::Map::new(),
    }
}

impl Fake {
    fn with_retry(self, payload: Payload) -> Self {
        self.state.lock().unwrap().retry.push(payload);
        self
    }

    fn with_dead(self, payload: Payload) -> Self {
        self.state.lock().unwrap().dead.push(payload);
        self
    }

    fn with_processed(self, count: u64) -> Self {
        self.state.lock().unwrap().processed = count;
        self
    }

    fn with_queued(self, payload: Payload) -> Self {
        {
            let mut state = self.state.lock().unwrap();
            state
                .queues
                .entry(payload.queue.clone())
                .or_default()
                .push_back(payload);
        }

        self
    }

    fn queue_len(&self, queue: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .queues
            .get(queue)
            .map_or(0, VecDeque::len)
    }

    fn retry_len(&self) -> usize {
        self.state.lock().unwrap().retry.len()
    }

    fn dead_len(&self) -> usize {
        self.state.lock().unwrap().dead.len()
    }
}

#[async_trait]
impl Broker for Fake {
    async fn push(&self, job: &Payload) -> Result<(), Error> {
        let mut state = self.state.lock().unwrap();
        state
            .queues
            .entry(job.queue.clone())
            .or_default()
            .push_back(job.clone());
        Ok(())
    }

    async fn schedule(&self, job: &Payload, _at: OffsetDateTime) -> Result<(), Error> {
        self.state.lock().unwrap().scheduled.push(job.clone());
        Ok(())
    }

    async fn fetch(&self, queues: &[String], _wait: Duration) -> Result<Option<Payload>, Error> {
        let mut state = self.state.lock().unwrap();

        for queue in queues {
            if let Some(job) = state.queues.get_mut(queue).and_then(VecDeque::pop_front) {
                return Ok(Some(job));
            }
        }

        Ok(None)
    }

    async fn retry_at(&self, job: &Payload, _at: OffsetDateTime) -> Result<(), Error> {
        self.state.lock().unwrap().retry.push(job.clone());
        Ok(())
    }

    async fn dead(&self, job: &Payload) -> Result<(), Error> {
        self.state.lock().unwrap().dead.push(job.clone());
        Ok(())
    }

    async fn promote_due(&self, _now: OffsetDateTime) -> Result<u64, Error> {
        Ok(0)
    }

    async fn stats(&self) -> Result<Stats, Error> {
        let state = self.state.lock().unwrap();

        Ok(Stats {
            processed: state.processed,
            failed: state.failed,
            queues: state
                .queues
                .iter()
                .map(|(name, jobs)| (name.clone(), jobs.len() as u64))
                .collect::<BTreeMap<_, _>>(),
            scheduled: state.scheduled.len() as u64,
            retrying: state.retry.len() as u64,
            dead: state.dead.len() as u64,
        })
    }

    async fn list(&self, set: Set, offset: usize, limit: usize) -> Result<Vec<Payload>, Error> {
        let state = self.state.lock().unwrap();
        let jobs = match set {
            Set::Scheduled => &state.scheduled,
            Set::Retry => &state.retry,
            Set::Dead => &state.dead,
        };

        Ok(jobs.iter().skip(offset).take(limit).cloned().collect())
    }

    async fn remove(&self, set: Set, job: &Payload) -> Result<bool, Error> {
        let mut state = self.state.lock().unwrap();
        let jobs = match set {
            Set::Scheduled => &mut state.scheduled,
            Set::Retry => &mut state.retry,
            Set::Dead => &mut state.dead,
        };

        let before = jobs.len();
        jobs.retain(|other| other.jid != job.jid);

        Ok(jobs.len() != before)
    }

    async fn requeue(&self, job: &Payload) -> Result<(), Error> {
        {
            let mut state = self.state.lock().unwrap();
            state.retry.retain(|other| other.jid != job.jid);
            state.dead.retain(|other| other.jid != job.jid);
        }

        self.push(job).await
    }

    async fn bump(&self, counter: Counter) -> Result<(), Error> {
        let mut state = self.state.lock().unwrap();

        match counter {
            Counter::Processed => state.processed += 1,
            Counter::Failed => state.failed += 1,
        }

        Ok(())
    }
}

fn app(fake: Fake) -> axum::Router {
    Dashboard::new(fake, Auth::Bearer("secret".into())).router()
}

async fn body(response: axum::response::Response) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn get(path: &str) -> Request<Body> {
    Request::get(path)
        .header("authorization", "Bearer secret")
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn stats_are_json() {
    let fake = Fake::default()
        .with_processed(3)
        .with_queued(job("a".repeat(24).as_str(), "Mailer"));
    let response = app(fake).oneshot(get("/stats")).await.unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = body(response).await;
    assert!(body.contains("\"processed\":3"), "{body}");
    assert!(body.contains("\"default\":1"), "{body}");
}

#[tokio::test]
async fn a_missing_token_is_401() {
    let response = app(Fake::default())
        .oneshot(Request::get("/stats").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let body = body(response).await;
    assert!(body.contains("unauthorized"), "{body}");
}

#[tokio::test]
async fn a_wrong_token_is_401() {
    let response = app(Fake::default())
        .oneshot(
            Request::get("/stats")
                .header("authorization", "Bearer nope")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn open_auth_allows_a_token_free_read() {
    let app = Dashboard::new(Fake::default(), Auth::Open).router();

    let response = app
        .oneshot(Request::get("/stats").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_retry_moves_the_job_to_its_queue() {
    let jid = "b".repeat(24);
    let fake = Fake::default().with_retry(job(&jid, "Mailer"));
    let app = fake.clone();

    let response = app_router(app)
        .oneshot(
            Request::post(format!("/retries/{jid}/retry"))
                .header("authorization", "Bearer secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(fake.retry_len(), 0);
    assert_eq!(fake.queue_len("default"), 1);
}

#[tokio::test]
async fn a_dead_job_can_be_deleted() {
    let jid = "c".repeat(24);
    let fake = Fake::default().with_dead(job(&jid, "Mailer"));
    let app = fake.clone();

    let response = app_router(app)
        .oneshot(
            Request::delete(format!("/dead/{jid}"))
                .header("authorization", "Bearer secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(fake.dead_len(), 0);
}

#[tokio::test]
async fn an_unknown_jid_is_404() {
    let response = app(Fake::default())
        .oneshot(
            Request::delete(format!("/dead/{}", "d".repeat(24)))
                .header("authorization", "Bearer secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_page_escapes_job_text() {
    let mut payload = job(&"e".repeat(24), "Mailer");
    payload.error_message = Some("<script>alert(1)</script>".to_owned());

    let response = app(Fake::default().with_dead(payload))
        .oneshot(Request::get("/").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = body(response).await;
    assert!(!body.contains("<script>"), "{body}");
    assert!(body.contains("&lt;script&gt;"), "{body}");
    assert!(body.contains("Mailer"), "{body}");
}

fn app_router(fake: Fake) -> axum::Router {
    app(fake)
}
