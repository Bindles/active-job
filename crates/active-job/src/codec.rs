//! The JSON boundary. Card J1 owns `encode` and `decode`.

use serde_json::{Map, Value};
use time::OffsetDateTime;

use crate::{Error, Jid, Job, Payload, Retry, RetryField};

/// The payload cap: 1 MiB of JSON.
pub const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;

/// Every key this crate writes itself.
const KNOWN_KEYS: [&str; 13] = [
    "class",
    "args",
    "queue",
    "jid",
    "created_at",
    "enqueued_at",
    "retry",
    "retry_count",
    "failed_at",
    "retried_at",
    "error_message",
    "error_class",
    "retry_queue",
];

/// Turn a payload into the Sidekiq JSON object.
///
/// Keys this crate does not know are kept. A known key always wins over an
/// extra with the same name, so a payload cannot carry two values for one
/// field.
pub fn encode(payload: &Payload) -> Result<String, Error> {
    let mut map: Map<String, Value> = payload.extra.clone();

    for key in KNOWN_KEYS {
        map.remove(key);
    }

    map.insert("class".to_owned(), Value::String(payload.class.clone()));
    map.insert("args".to_owned(), Value::Array(payload.args.clone()));
    map.insert("queue".to_owned(), Value::String(payload.queue.clone()));
    map.insert("jid".to_owned(), Value::String(payload.jid.clone()));
    map.insert("created_at".to_owned(), Value::from(payload.created_at));

    if let Some(enqueued_at) = payload.enqueued_at {
        map.insert("enqueued_at".to_owned(), Value::from(enqueued_at));
    }

    map.insert(
        "retry".to_owned(),
        match payload.retry {
            RetryField::Flag(flag) => Value::Bool(flag),
            RetryField::Count(count) => Value::from(count),
        },
    );

    if let Some(retry_count) = payload.retry_count {
        map.insert("retry_count".to_owned(), Value::from(retry_count));
    }

    if let Some(failed_at) = payload.failed_at {
        map.insert("failed_at".to_owned(), Value::from(failed_at));
    }

    if let Some(retried_at) = payload.retried_at {
        map.insert("retried_at".to_owned(), Value::from(retried_at));
    }

    if let Some(message) = &payload.error_message {
        map.insert("error_message".to_owned(), Value::String(message.clone()));
    }

    if let Some(class) = &payload.error_class {
        map.insert("error_class".to_owned(), Value::String(class.clone()));
    }

    if let Some(queue) = &payload.retry_queue {
        map.insert("retry_queue".to_owned(), Value::String(queue.clone()));
    }

    let text = serde_json::to_string(&map)?;

    if text.len() > MAX_PAYLOAD_BYTES {
        return Err(Error::TooLarge);
    }

    Ok(text)
}

/// Read the Sidekiq JSON object into a payload.
///
/// `class`, `args`, `queue`, `jid` and `created_at` are required, as they are
/// in Sidekiq. A missing `retry` means `true`, the Sidekiq default.
pub fn decode(json: &str) -> Result<Payload, Error> {
    let value: Value = serde_json::from_str(json)?;

    let Value::Object(mut map) = value else {
        return Err(Error::Invalid(
            "a job payload must be a JSON object".to_owned(),
        ));
    };

    let class = take_string(&mut map, "class")?;

    let args = match map.remove("args") {
        Some(Value::Array(args)) if !args.is_empty() => args,
        Some(Value::Array(_)) => {
            return Err(Error::Invalid(
                "`args` must have at least one element".to_owned(),
            ));
        }
        Some(_) => return Err(Error::Invalid("`args` must be an array".to_owned())),
        None => return Err(Error::Invalid("missing `args`".to_owned())),
    };

    let queue = take_string(&mut map, "queue")?;
    let jid = take_string(&mut map, "jid")?;

    if !is_jid(&jid) {
        return Err(Error::Jid);
    }

    let created_at = take_millis(&mut map, "created_at")?;
    let enqueued_at = take_opt_millis(&mut map, "enqueued_at")?;
    let retry = take_retry(&mut map)?;
    let retry_count = take_opt_u32(&mut map, "retry_count")?;
    let failed_at = take_opt_millis(&mut map, "failed_at")?;
    let retried_at = take_opt_millis(&mut map, "retried_at")?;
    let error_message = take_opt_string(&mut map, "error_message")?;
    let error_class = take_opt_string(&mut map, "error_class")?;
    let retry_queue = take_opt_string(&mut map, "retry_queue")?;

    Ok(Payload {
        class,
        args,
        queue,
        jid,
        created_at,
        enqueued_at,
        retry,
        retry_count,
        failed_at,
        retried_at,
        error_message,
        error_class,
        retry_queue,
        extra: map,
    })
}

/// Epoch milliseconds, the Sidekiq timestamp unit.
pub fn epoch_millis(at: OffsetDateTime) -> i64 {
    (at.unix_timestamp_nanos() / 1_000_000) as i64
}

/// A Sidekiq jid: 12 random bytes as 24 lower-case hex chars.
pub fn new_jid() -> Jid {
    let bytes: [u8; 12] = rand::random();
    let mut jid = String::with_capacity(24);

    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(jid, "{byte:02x}");
    }

    jid
}

/// Build the payload for `job`, ready to enqueue.
///
/// `args` holds exactly one element: the serialized job. The queue is the
/// caller's choice, so ActiveJob's `set(queue:)` can override it.
pub fn payload_for<J: Job>(job: &J, queue: &str, now: OffsetDateTime) -> Result<Payload, Error> {
    let value = serde_json::to_value(job)?;
    let size = serde_json::to_string(&value)?.len();

    if size > MAX_PAYLOAD_BYTES {
        return Err(Error::TooLarge);
    }

    let retry = match job.retry() {
        Retry::Default => RetryField::Flag(true),
        Retry::Never => RetryField::Flag(false),
        Retry::Times(times) => RetryField::Count(times),
    };

    Ok(Payload {
        class: J::KIND.to_owned(),
        args: vec![value],
        queue: queue.to_owned(),
        jid: new_jid(),
        created_at: epoch_millis(now),
        enqueued_at: None,
        retry,
        retry_count: None,
        failed_at: None,
        retried_at: None,
        error_message: None,
        error_class: None,
        retry_queue: None,
        extra: serde_json::Map::<String, Value>::new(),
    })
}

/// Is this a Sidekiq jid?
pub(crate) fn is_jid(jid: &str) -> bool {
    jid.len() == 24
        && jid
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn take_string(map: &mut Map<String, Value>, key: &str) -> Result<String, Error> {
    match map.remove(key) {
        Some(Value::String(value)) => Ok(value),
        Some(_) => Err(Error::Invalid(format!("`{key}` must be a string"))),
        None => Err(Error::Invalid(format!("missing `{key}`"))),
    }
}

fn take_opt_string(map: &mut Map<String, Value>, key: &str) -> Result<Option<String>, Error> {
    match map.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(Error::Invalid(format!("`{key}` must be a string"))),
    }
}

fn take_millis(map: &mut Map<String, Value>, key: &str) -> Result<i64, Error> {
    match map.remove(key) {
        Some(Value::Number(number)) => number
            .as_i64()
            .ok_or_else(|| Error::Invalid(format!("`{key}` must be epoch milliseconds"))),
        Some(_) => Err(Error::Invalid(format!(
            "`{key}` must be epoch milliseconds"
        ))),
        None => Err(Error::Invalid(format!("missing `{key}`"))),
    }
}

fn take_opt_millis(map: &mut Map<String, Value>, key: &str) -> Result<Option<i64>, Error> {
    match map.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => number
            .as_i64()
            .map(Some)
            .ok_or_else(|| Error::Invalid(format!("`{key}` must be epoch milliseconds"))),
        Some(_) => Err(Error::Invalid(format!(
            "`{key}` must be epoch milliseconds"
        ))),
    }
}

fn take_opt_u32(map: &mut Map<String, Value>, key: &str) -> Result<Option<u32>, Error> {
    match map.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => number
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .map(Some)
            .ok_or_else(|| Error::Invalid(format!("`{key}` must be a small count"))),
        Some(_) => Err(Error::Invalid(format!("`{key}` must be a small count"))),
    }
}

fn take_retry(map: &mut Map<String, Value>) -> Result<RetryField, Error> {
    match map.remove("retry") {
        None => Ok(RetryField::Flag(true)),
        Some(Value::Bool(flag)) => Ok(RetryField::Flag(flag)),
        Some(Value::Number(number)) => number
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .map(RetryField::Count)
            .ok_or_else(|| Error::Invalid("`retry` must be a boolean or a count".to_owned())),
        Some(_) => Err(Error::Invalid(
            "`retry` must be a boolean or a count".to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JobContext;
    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    struct Mail {
        to: String,
    }

    #[async_trait]
    impl Job for Mail {
        const KIND: &'static str = "Mail";

        fn retry(&self) -> Retry {
            Retry::Times(3)
        }

        async fn perform(&self, _ctx: &JobContext) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test]
    fn payload_for_sets_the_wire_fields() {
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let payload = payload_for(&Mail { to: "a@b".into() }, "mailers", now).unwrap();

        assert_eq!(payload.class, "Mail");
        assert_eq!(payload.queue, "mailers");
        assert_eq!(payload.created_at, 1_700_000_000_000);
        assert_eq!(payload.enqueued_at, None);
        assert_eq!(payload.retry, RetryField::Count(3));
        assert_eq!(payload.args.len(), 1);
        assert!(is_jid(&payload.jid));
    }

    #[test]
    fn a_huge_job_is_too_large() {
        let huge = Mail {
            to: "x".repeat(MAX_PAYLOAD_BYTES),
        };
        let now = OffsetDateTime::now_utc();

        assert!(matches!(
            payload_for(&huge, "default", now),
            Err(Error::TooLarge)
        ));
    }

    #[test]
    fn the_jid_check_is_strict() {
        assert!(is_jid("0123456789abcdef01234567"));
        assert!(!is_jid("0123456789abcdef0123456"));
        assert!(!is_jid("0123456789ABCDEF01234567"));
        assert!(!is_jid("0123456789abcdef0123456g"));
    }
}
