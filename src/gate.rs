//! The gate seam (plan "The gate seam"): one function between the claim and
//! the apply.

use crate::pb::yadgar::queue::v1::WriteJob;

/// What the gate decided about one job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Apply the job.
    Pass,
    /// Do not apply it: settle `REFUSED` with these fields, so it becomes a
    /// notice to the job's `(user, project)`.
    Refuse {
        reason: String,
        detail: String,
        target_urn: Option<String>,
    },
}

/// The gate could not decide. The drain settles `RETRY`, never `Pass`: the
/// engine's fail-open branch (plan F4) is the mistake this type exists to
/// make impossible. Its text is for the log only and never reaches a notice.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct GateError(pub String);

/// The shape of a gate: the drain holds one, and a test replaces it.
pub type Gate = fn(&WriteJob) -> Result<Verdict, GateError>;

/// The slice-1 gate. It passes every job.
pub fn check(job: &WriteJob) -> Result<Verdict, GateError> {
    // writegate plugs in here (D41). writegate's own plan decides what it calls.
    let _ = job;
    Ok(Verdict::Pass)
}
