//! The drain (plan "Behaviour (`write`)", "No head of line"): claim, gate,
//! apply, classify, and settle each outcome at once (ADR-1703 QQ12).
//!
//! **Nothing here logs a job's payload, its `Scope`, its key or a sink's
//! message (#1247).** A log line carries the job id, the target, the settle
//! kind and a gRPC code name: none of them is user content.

use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use tonic::transport::Channel;
use tonic::{Request, Status};
use yadgar_dial::Deadline;

use crate::classify::{self, code_name, Classified};
use crate::config::DrainConfig;
use crate::gate::{self, Gate, Verdict};
use crate::pb::yadgar::queue::v1::{WriteJob, WriteOutcome};
use crate::pb::yadgar::queueapi::v1::queue_service_client::QueueServiceClient;
use crate::pb::yadgar::queueapi::v1::{ClaimWritesRequest, SettleWritesRequest};
use crate::sinks::Sinks;

/// Deploy skew or a caller gate refusing `write` (plan "Classification").
pub const MISCONFIGURED: &str = "yadgar_write_misconfigured_total";

/// The payload bound of one job: the gRPC message limit (plan "Schema",
/// `WriteJob.payload`).
pub const PAYLOAD_MAX_BYTES: usize = 4_194_304;

/// What one job adds to a claim answer besides its payload, at most: its id,
/// `Scope`, key, seal and timestamp, each bounded by `queue-db` far below
/// this. Generous on purpose: an allowance too small refuses a claim.
pub const JOB_ENVELOPE_BYTES: usize = 65_536;

/// The largest `ClaimWritesResponse` a claim of `batch` jobs can be (#1241
/// item 2). One job at the payload bound plus its envelope is already above
/// tonic's default 4 MiB decode limit, so no batch size keeps a claim under
/// it: the client's limit is raised to the plan's own bound instead.
pub fn claim_decode_limit(batch: u32) -> usize {
    batch as usize * (PAYLOAD_MAX_BYTES + JOB_ENVELOPE_BYTES) + JOB_ENVELOPE_BYTES
}

/// One replica's drain loop.
pub struct Drain {
    queue: QueueServiceClient<Channel>,
    queue_timeout: Duration,
    sinks: Sinks,
    config: DrainConfig,
    gate: Gate,
}

/// Why a job in a pass was not sent to its sink.
enum Unsent {
    /// Half the lease has passed (or the drain is stopping): retry in 1 s.
    LeaseHalfGone,
    /// Its target answered `UNAVAILABLE` earlier in this pass.
    TargetDown,
}

impl Drain {
    /// A drain over `queue`, each call bounded by `queue_timeout`
    /// (`queue.requestTimeoutSeconds`), applying through `sinks`.
    pub fn new(queue: Channel, queue_timeout: Duration, sinks: Sinks, config: DrainConfig) -> Self {
        let queue = QueueServiceClient::new(queue)
            .max_decoding_message_size(claim_decode_limit(config.batch));
        Self {
            queue,
            queue_timeout,
            sinks,
            config,
            gate: gate::check,
        }
    }

    /// Replace the gate. Tests use it; the binary keeps the slice-1 gate.
    pub fn with_gate(mut self, gate: Gate) -> Self {
        self.gate = gate;
        self
    }

    /// Run passes until `stop` turns true: a pass that claimed `drain.batch`
    /// jobs starts the next at once; any other pass, or a failed claim,
    /// sleeps `drain.pollMilliseconds` first.
    pub async fn run(mut self, mut stop: watch::Receiver<bool>) {
        while !*stop.borrow() {
            let full = match self.pass_until(&stop).await {
                Ok(claimed) => claimed >= self.config.batch as usize,
                Err(status) => {
                    tracing::warn!(code = code_name(status.code()), "the claim failed");
                    false
                }
            };
            if full {
                continue;
            }
            tokio::select! {
                () = tokio::time::sleep(self.config.poll) => {}
                _ = stop.changed() => {}
            }
        }
    }

    /// One pass: claim, then each job in claim order. Returns how many jobs
    /// the claim held.
    ///
    /// # Errors
    ///
    /// The claim's status when `ClaimWrites` fails. Nothing was claimed.
    pub async fn pass(&mut self) -> Result<usize, Status> {
        let (_, never) = watch::channel(false);
        self.pass_until(&never).await
    }

    async fn pass_until(&mut self, stop: &watch::Receiver<bool>) -> Result<usize, Status> {
        // The lease runs from the claim's commit, so the clock starts before
        // the claim is sent: half the lease is measured conservatively.
        let started = Instant::now();
        let half_lease = Duration::from_secs(u64::from(self.config.lease_seconds)) / 2;
        let claim = self.claim().await?;
        let mut down: Vec<i32> = Vec::new();
        for job in &claim.jobs {
            let unsent = if started.elapsed() >= half_lease || *stop.borrow() {
                Some(Unsent::LeaseHalfGone)
            } else if down.contains(&job.target) {
                Some(Unsent::TargetDown)
            } else {
                None
            };
            let outcome = match unsent {
                Some(Unsent::LeaseHalfGone) => classify::deferred(&job.id, 1),
                Some(Unsent::TargetDown) => {
                    classify::deferred(&job.id, self.config.backoff.base_seconds)
                }
                None => {
                    let classified = self.process(job).await;
                    if classified.target_down {
                        down.push(job.target);
                    }
                    classified.outcome
                }
            };
            self.settle(&claim.claim_id, outcome).await;
        }
        Ok(claim.jobs.len())
    }

    async fn claim(
        &mut self,
    ) -> Result<crate::pb::yadgar::queueapi::v1::ClaimWritesResponse, Status> {
        let request = ClaimWritesRequest {
            limit: self.config.batch,
            lease_seconds: self.config.lease_seconds,
            max_attempts: self.config.max_attempts,
        };
        let queue = &mut self.queue;
        Deadline::none()
            .call(self.queue_timeout, Request::new(request), |r| {
                queue.claim_writes(r)
            })
            .await
            .map(tonic::Response::into_inner)
    }

    /// Gate, apply and classify one job.
    async fn process(&self, job: &WriteJob) -> Classified {
        let backoff = self.config.backoff;
        let retry = |reason: &str, detail: &str| Classified {
            outcome: classify::retry(&job.id, job.attempts, reason.into(), detail.into(), backoff),
            target_down: false,
            misconfigured: false,
        };
        let classified = match (self.gate)(job) {
            // The gate's own text is not logged: it may quote the job (#1247).
            Err(_) => {
                tracing::error!(job_id = %job.id, "the write gate failed");
                retry("INTERNAL", "the write gate could not decide")
            }
            Ok(Verdict::Refuse {
                reason,
                detail,
                target_urn,
            }) => Classified {
                outcome: WriteOutcome {
                    job_id: job.id.clone(),
                    kind: crate::pb::yadgar::queue::v1::SettleKind::Refused as i32,
                    reason,
                    detail,
                    target_urn,
                    retry_after_seconds: 0,
                },
                target_down: false,
                misconfigured: false,
            },
            Ok(Verdict::Pass) => match self.sinks.route(job.target) {
                None => Classified {
                    misconfigured: true,
                    ..retry("UNIMPLEMENTED", "write has no sink for this job's target")
                },
                Some(sink) => {
                    let answer = sink.apply(job).await;
                    classify::classify(&job.id, job.attempts, answer.as_ref().map(|_| ()), backoff)
                }
            },
        };
        if classified.misconfigured {
            metrics::counter!(MISCONFIGURED).increment(1);
        }
        classified
    }

    /// Settle one outcome, alone, before the next job is sent. A failed
    /// settle leaves the job leased: it returns as a suspect once the lease
    /// lapses (plan "No head of line", rule 6), so it is logged, not retried.
    async fn settle(&mut self, claim_id: &str, outcome: WriteOutcome) {
        let job_id = outcome.job_id.clone();
        let kind = outcome.kind;
        let request = SettleWritesRequest {
            claim_id: claim_id.to_string(),
            outcomes: vec![outcome],
            max_attempts: self.config.max_attempts,
        };
        let queue = &mut self.queue;
        let settled = Deadline::none()
            .call(self.queue_timeout, Request::new(request), |r| {
                queue.settle_writes(r)
            })
            .await;
        match settled {
            Ok(_) => tracing::debug!(%job_id, kind, "settled"),
            Err(status) => tracing::warn!(
                %job_id,
                kind,
                code = code_name(status.code()),
                "the settle failed; the job returns when its lease lapses"
            ),
        }
    }
}
