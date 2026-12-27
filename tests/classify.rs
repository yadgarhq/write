//! The classification table (plan "Classification (by gRPC code, never by
//! text)") and the backoff, as pure functions of the sink's answer.
//!
//! The drain's own tests (`tests/drain.rs`) prove the same table end to end
//! against stub servers; these prove every row and every code once, cheaply.

use tonic::{Code, Status};

use yadgar_write::classify::{classify, Backoff};
use yadgar_write::pb::yadgar::queue::v1::{SettleKind, WriteOutcome};

const BACKOFF: Backoff = Backoff {
    base_seconds: 30,
    max_seconds: 3600,
};

fn outcome(attempts: u32, answer: Result<(), &Status>) -> WriteOutcome {
    classify("yadgar:write-job:j1", attempts, answer, BACKOFF).outcome
}

#[test]
fn ok_settles_applied_with_no_reason() {
    let classified = classify("yadgar:write-job:j1", 1, Ok(()), BACKOFF);
    assert_eq!(classified.outcome.kind, SettleKind::Applied as i32);
    assert_eq!(classified.outcome.job_id, "yadgar:write-job:j1");
    assert_eq!(classified.outcome.reason, "");
    assert_eq!(classified.outcome.detail, "");
    assert_eq!(classified.outcome.target_urn, None);
    assert!(!classified.target_down);
    assert!(!classified.misconfigured);
}

#[test]
fn each_refusal_code_settles_refused_with_its_name_and_message() {
    let codes = [
        (Code::InvalidArgument, "INVALID_ARGUMENT"),
        (Code::FailedPrecondition, "FAILED_PRECONDITION"),
        (Code::NotFound, "NOT_FOUND"),
        (Code::AlreadyExists, "ALREADY_EXISTS"),
        (Code::OutOfRange, "OUT_OF_RANGE"),
    ];
    for (code, name) in codes {
        let status = Status::new(code, "m");
        let got = outcome(3, Err(&status));
        assert_eq!(got.kind, SettleKind::Refused as i32, "{name}");
        assert_eq!(got.reason, name, "{name}");
        assert_eq!(got.detail, "m", "{name}");
        assert_eq!(got.retry_after_seconds, 0, "{name}: a refusal has no retry");
        assert_eq!(got.target_urn, None, "{name}: no trailer, no urn");
    }
}

#[test]
fn a_refusal_carries_the_target_urn_trailer() {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("yadgar-target-urn", "yadgar:memory:x".parse().unwrap());
    let status = Status::with_metadata(Code::FailedPrecondition, "m", metadata);
    let got = outcome(1, Err(&status));
    assert_eq!(got.kind, SettleKind::Refused as i32);
    assert_eq!(got.target_urn.as_deref(), Some("yadgar:memory:x"));
}

#[test]
fn a_retry_never_carries_the_target_urn_trailer() {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("yadgar-target-urn", "yadgar:memory:x".parse().unwrap());
    let status = Status::with_metadata(Code::Internal, "m", metadata);
    let got = outcome(1, Err(&status));
    assert_eq!(got.kind, SettleKind::Retry as i32);
    assert_eq!(got.target_urn, None, "the proto says REFUSED only");
}

#[test]
fn each_transient_code_retries_on_the_backoff() {
    let codes = [
        (Code::DeadlineExceeded, "DEADLINE_EXCEEDED"),
        (Code::Aborted, "ABORTED"),
        (Code::ResourceExhausted, "RESOURCE_EXHAUSTED"),
        (Code::Internal, "INTERNAL"),
        (Code::Unknown, "UNKNOWN"),
        (Code::Cancelled, "CANCELLED"),
        (Code::DataLoss, "DATA_LOSS"),
    ];
    for (code, name) in codes {
        for (attempts, want) in [(1, 30), (2, 60), (3, 120), (7, 1920), (8, 3600), (20, 3600)] {
            let status = Status::new(code, "m");
            let classified = classify("j", attempts, Err(&status), BACKOFF);
            let got = classified.outcome;
            assert_eq!(got.kind, SettleKind::Retry as i32, "{name} at {attempts}");
            assert_eq!(got.reason, name, "{name}");
            assert_eq!(got.detail, "m", "{name}");
            assert_eq!(
                got.retry_after_seconds, want,
                "{name} at attempt {attempts}: min(30 * 2^(attempts - 1), 3600)"
            );
            assert!(
                !classified.misconfigured,
                "{name} is not the operator's fault"
            );
            assert!(
                !classified.target_down,
                "{name} is not an outage of the target"
            );
        }
    }
}

#[test]
fn each_misconfiguration_code_retries_and_is_counted() {
    let codes = [
        (Code::Unimplemented, "UNIMPLEMENTED"),
        (Code::PermissionDenied, "PERMISSION_DENIED"),
        (Code::Unauthenticated, "UNAUTHENTICATED"),
    ];
    for (code, name) in codes {
        let status = Status::new(code, "m");
        let classified = classify("j", 2, Err(&status), BACKOFF);
        assert_eq!(classified.outcome.kind, SettleKind::Retry as i32, "{name}");
        assert_eq!(classified.outcome.reason, name);
        assert_eq!(classified.outcome.retry_after_seconds, 60, "{name}");
        assert!(classified.misconfigured, "{name} must raise the counter");
        assert!(!classified.target_down, "{name}");
    }
}

#[test]
fn unavailable_retries_and_marks_the_target_down() {
    let status = Status::unavailable("m");
    let classified = classify("j", 1, Err(&status), BACKOFF);
    assert_eq!(classified.outcome.kind, SettleKind::Retry as i32);
    assert_eq!(classified.outcome.reason, "UNAVAILABLE");
    assert_eq!(classified.outcome.retry_after_seconds, 30);
    assert!(classified.target_down);
    assert!(!classified.misconfigured);
}

#[test]
fn the_backoff_saturates_rather_than_overflowing() {
    assert_eq!(BACKOFF.after(0), 30, "attempts 0 is read as the first");
    assert_eq!(BACKOFF.after(40), 3600);
    assert_eq!(BACKOFF.after(u32::MAX), 3600);
    let tiny = Backoff {
        base_seconds: 1,
        max_seconds: 3600,
    };
    assert_eq!(tiny.after(1), 1);
    assert_eq!(tiny.after(13), 3600);
}

#[test]
fn a_status_with_an_error_source_keeps_only_its_code_and_a_fixed_text() {
    let source = std::io::Error::new(
        std::io::ErrorKind::ConnectionRefused,
        "tcp connect error: 10.1.2.3:50051: Connection refused (os error 111)",
    );
    let mut status =
        Status::unavailable("tcp connect error: 10.1.2.3:50051: Connection refused (os error 111)");
    status.set_source(std::sync::Arc::new(source));
    let got = outcome(1, Err(&status));
    assert_eq!(got.kind, SettleKind::Retry as i32);
    assert!(got.detail.starts_with("UNAVAILABLE"), "{}", got.detail);
    assert!(!got.detail.contains("10.1.2.3"), "{}", got.detail);
    assert!(!got.detail.contains("os error"), "{}", got.detail);
    assert!(!got.detail.contains("Connection refused"), "{}", got.detail);
}
