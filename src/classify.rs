//! The classification table (plan "Classification (by gRPC code, never by
//! text)"): a sink's answer becomes one `WriteOutcome`.
//!
//! **By code, never by text.** The message of a status is read only as the
//! `detail` a notice carries, never to decide the settle. A status with an
//! error source (a connect, hyper or h2 failure) is recorded as its code and a
//! fixed text: its message names the sink's address and the OS error, and
//! `detail` becomes a caller-visible `GAVE_UP` notice (plan "Behaviour
//! (`write`)", #452).

use tonic::{Code, Status};

use crate::pb::yadgar::queue::v1::{SettleKind, WriteOutcome};

/// The trailer a sink names the colliding record in (QU1 README row).
pub const TARGET_URN_TRAILER: &str = "yadgar-target-urn";

/// The text that replaces a transport error's own message in `detail`.
pub const TRANSPORT_DETAIL: &str = "the sink could not be reached";

/// `drain.backoffBaseSeconds` and `drain.backoffMaxSeconds`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Backoff {
    pub base_seconds: u32,
    pub max_seconds: u32,
}

impl Backoff {
    /// `min(base * 2^(attempts - 1), max)`. `attempts` counts this claim, so
    /// the first try waits `base`. Saturates rather than overflowing; an
    /// `attempts` of 0 reads as the first.
    pub fn after(&self, attempts: u32) -> u32 {
        let doublings = attempts.saturating_sub(1).min(31);
        let wait = u64::from(self.base_seconds) << doublings;
        wait.min(u64::from(self.max_seconds)) as u32
    }
}

/// One classified answer: the outcome to settle, and what the drain must do
/// besides settling it.
#[derive(Clone, Debug, PartialEq)]
pub struct Classified {
    pub outcome: WriteOutcome,
    /// `UNAVAILABLE`: defer the rest of this target's jobs in the pass (plan
    /// "No head of line", rule 4).
    pub target_down: bool,
    /// Deploy skew or a caller gate refusing `write`: add 1 to
    /// `yadgar_write_misconfigured_total`.
    pub misconfigured: bool,
}

/// What the table says about one code.
enum Row {
    Refused,
    Retry,
    Unavailable,
    Misconfigured,
}

fn row(code: Code) -> Row {
    match code {
        Code::InvalidArgument
        | Code::FailedPrecondition
        | Code::NotFound
        | Code::AlreadyExists
        | Code::OutOfRange => Row::Refused,
        Code::Unavailable => Row::Unavailable,
        Code::Unimplemented | Code::PermissionDenied | Code::Unauthenticated => Row::Misconfigured,
        // DEADLINE_EXCEEDED, ABORTED, RESOURCE_EXHAUSTED, INTERNAL, UNKNOWN,
        // CANCELLED, DATA_LOSS — and OK, which never arrives as a Status. A
        // code nobody listed retries: transient or unknown is never the
        // caller's fault.
        _ => Row::Retry,
    }
}

/// The gRPC code name, as the proto's `reason` names it. All seventeen,
/// written here because `yadgar_telemetry::grpc::status_name` folds
/// `OUT_OF_RANGE` and `DATA_LOSS` into `UNKNOWN`, and both are rows of the
/// table.
pub fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

/// The `detail` of a failed answer: the sink's message, or the code and a
/// fixed text when the status carries an error source.
fn detail(status: &Status) -> String {
    if std::error::Error::source(status).is_some() {
        format!("{}: {TRANSPORT_DETAIL}", code_name(status.code()))
    } else {
        status.message().to_string()
    }
}

fn target_urn(status: &Status) -> Option<String> {
    status
        .metadata()
        .get(TARGET_URN_TRAILER)
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty())
        .map(str::to_string)
}

/// Classify the sink's answer for the job `job_id`, claimed with `attempts`.
pub fn classify(
    job_id: &str,
    attempts: u32,
    answer: Result<(), &Status>,
    backoff: Backoff,
) -> Classified {
    let status = match answer {
        Ok(()) => {
            return Classified {
                outcome: WriteOutcome {
                    job_id: job_id.to_string(),
                    kind: SettleKind::Applied as i32,
                    ..Default::default()
                },
                target_down: false,
                misconfigured: false,
            }
        }
        Err(status) => status,
    };
    let reason = code_name(status.code()).to_string();
    let detail = detail(status);
    let row = row(status.code());
    if matches!(row, Row::Refused) {
        return Classified {
            outcome: WriteOutcome {
                job_id: job_id.to_string(),
                kind: SettleKind::Refused as i32,
                reason,
                detail,
                target_urn: target_urn(status),
                retry_after_seconds: 0,
            },
            target_down: false,
            misconfigured: false,
        };
    }
    Classified {
        outcome: retry(job_id, attempts, reason, detail, backoff),
        target_down: matches!(row, Row::Unavailable),
        misconfigured: matches!(row, Row::Misconfigured),
    }
}

/// A `RETRY` outcome on the backoff. `queue-db` turns it into `GAVE_UP` at
/// `max_attempts`.
pub fn retry(
    job_id: &str,
    attempts: u32,
    reason: String,
    detail: String,
    backoff: Backoff,
) -> WriteOutcome {
    WriteOutcome {
        job_id: job_id.to_string(),
        kind: SettleKind::Retry as i32,
        reason,
        detail,
        target_urn: None,
        retry_after_seconds: backoff.after(attempts),
    }
}

/// A `DEFERRED` outcome: the job was not sent, and its attempt is refunded.
pub fn deferred(job_id: &str, retry_after_seconds: u32) -> WriteOutcome {
    WriteOutcome {
        job_id: job_id.to_string(),
        kind: SettleKind::Deferred as i32,
        retry_after_seconds,
        ..Default::default()
    }
}
