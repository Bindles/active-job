//! The Sidekiq JSON boundary, exercised through the public API only.

use active_job::{decode, encode, new_jid, Error, Payload, RetryField};

const JOB: &str = r#"{
  "class": "Mailer",
  "args": [{"to": "a@example.com"}],
  "queue": "mailers",
  "jid": "0123456789abcdef01234567",
  "created_at": 1700000000000,
  "enqueued_at": 1700000000100,
  "retry": true
}"#;

fn payload(json: &str) -> Payload {
    decode(json).unwrap_or_else(|error| panic!("{json} should decode: {error}"))
}

#[test]
fn decode_reads_the_sidekiq_fields() {
    let job = payload(JOB);

    assert_eq!(job.class, "Mailer");
    assert_eq!(job.args.len(), 1);
    assert_eq!(job.queue, "mailers");
    assert_eq!(job.jid, "0123456789abcdef01234567");
    assert_eq!(job.created_at, 1_700_000_000_000);
    assert_eq!(job.enqueued_at, Some(1_700_000_000_100));
    assert_eq!(job.retry, RetryField::Flag(true));
    assert_eq!(job.retry_count, None);
    assert_eq!(job.failed_at, None);
    assert!(job.extra.is_empty());
}

#[test]
fn encode_writes_the_sidekiq_keys() {
    let job = payload(JOB);
    let text = encode(&job).expect("a payload should encode");

    assert!(text.contains("\"class\":\"Mailer\""), "{text}");
    assert!(text.contains("\"queue\":\"mailers\""), "{text}");
    assert!(
        text.contains("\"jid\":\"0123456789abcdef01234567\""),
        "{text}"
    );
    assert!(text.contains("\"created_at\":1700000000.0"), "{text}");
    assert!(text.contains("\"enqueued_at\":1700000000.1"), "{text}");
    assert!(text.contains("\"retry\":true"), "{text}");
    assert!(text.contains("\"args\":[{"), "{text}");
}

#[test]
fn decode_reads_sidekiq_seven_float_seconds() {
    let json = JOB
        .replace("1700000000000", "1700000000.25")
        .replace("1700000000100", "1700000000.5");
    let job = payload(&json);

    assert_eq!(job.created_at, 1_700_000_000_250);
    assert_eq!(job.enqueued_at, Some(1_700_000_000_500));
}

#[test]
fn decode_reads_a_whole_second_from_an_older_writer() {
    let json = JOB
        .replace("1700000000000", "1700000000")
        .replace("1700000000100", "1700000001");
    let job = payload(&json);

    assert_eq!(job.created_at, 1_700_000_000_000);
    assert_eq!(job.enqueued_at, Some(1_700_000_001_000));
}

#[test]
fn encode_writes_seconds_that_both_sidekiq_versions_read() {
    let job = payload(JOB);
    let text = encode(&job).unwrap();

    // Sidekiq 7 reads float seconds; Sidekiq 8 reads a float as old-format
    // seconds. Integer milliseconds would be the year 57921 in Sidekiq 7.
    assert!(text.contains("\"created_at\":1700000000.0"), "{text}");
    assert!(text.contains("\"enqueued_at\":1700000000.1"), "{text}");
}

#[test]
fn a_scheduled_job_has_no_enqueued_at() {
    let json = JOB.replace(",\n  \"enqueued_at\": 1700000000100", "");
    let job = payload(&json);
    let text = encode(&job).expect("a payload should encode");

    assert_eq!(job.enqueued_at, None);
    assert!(!text.contains("enqueued_at"), "{text}");
}

#[test]
fn retry_is_a_flag_or_a_count() {
    let off = payload(&JOB.replace("\"retry\": true", "\"retry\": false"));
    assert_eq!(off.retry, RetryField::Flag(false));

    let count = payload(&JOB.replace("\"retry\": true", "\"retry\": 3"));
    assert_eq!(count.retry, RetryField::Count(3));

    let missing = payload(&JOB.replace(",\n  \"retry\": true", ""));
    assert_eq!(missing.retry, RetryField::Flag(true));
}

#[test]
fn a_bad_jid_is_rejected() {
    for jid in [
        "0123456789abcdef0123456",
        "0123456789ABCDEF01234567",
        "0123456789abcdef0123456g",
    ] {
        let json = JOB.replace("0123456789abcdef01234567", jid);
        assert!(
            matches!(decode(&json), Err(Error::Jid)),
            "{jid} should be rejected"
        );
    }
}

#[test]
fn unknown_fields_survive_a_round_trip() {
    let json = JOB.replace(
        "\"retry\": true",
        "\"retry\": true, \"tags\": [\"billing\"], \"backtrace\": true",
    );
    let job = payload(&json);

    assert_eq!(job.extra.len(), 2);

    let text = encode(&job).expect("a payload should encode");
    assert!(text.contains("\"tags\":[\"billing\"]"), "{text}");
    assert!(text.contains("\"backtrace\":true"), "{text}");

    let again = decode(&text).expect("the encoded payload should decode");
    assert_eq!(again, job);
    assert_eq!(again.extra.len(), 2);
}

#[test]
fn the_round_trip_is_stable() {
    let job = payload(JOB);
    let text = encode(&job).unwrap();
    let again = decode(&text).unwrap();

    assert_eq!(again, job);
    assert_eq!(encode(&again).unwrap(), text);
}

#[test]
fn jids_are_24_lower_hex() {
    for _ in 0..100 {
        let jid = new_jid();
        assert_eq!(jid.len(), 24);
        assert!(jid
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    }
}

#[test]
fn a_payload_without_a_class_is_rejected() {
    let json = r#"{"args":[{"to":"a@example.com"}],"queue":"default","jid":"0123456789abcdef01234567","created_at":0}"#;

    assert!(matches!(decode(json), Err(Error::Invalid(_))));
}

#[test]
fn a_payload_without_args_is_rejected() {
    let json = r#"{"class":"Mailer","args":[],"queue":"default","jid":"0123456789abcdef01234567","created_at":0}"#;

    assert!(matches!(decode(json), Err(Error::Invalid(_))));
}

#[test]
fn a_non_object_payload_is_rejected() {
    assert!(matches!(decode("[]"), Err(Error::Invalid(_))));
    assert!(matches!(decode("not json"), Err(Error::Json(_))));
}
