//! A scripted `queue` and scripted sinks on loopback, for the drain's tests.
//!
//! Both stubs write to ONE event log, in arrival order, so a test can assert
//! the order of sink calls and settles across the two servers (ADR-1703 QQ12:
//! each outcome is settled before the next job's sink call starts). Each stub
//! also records the `grpc-timeout` header it received: the deadline tests read
//! the header, not the wall clock (#1245).

// Each test target compiles its own copy of this module and uses a subset of it.
#![allow(dead_code)]

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Response, Status};

use yadgar_lifecycle::serve_tls::{caller_common_name, ServerTls};
use yadgar_write::classify::Backoff;
use yadgar_write::config::DrainConfig;
use yadgar_write::drain::Drain;
use yadgar_write::pb::yadgar::common::v1::{Idempotency, Scope};
use yadgar_write::pb::yadgar::queue::v1::{WriteJob, WriteOutcome, WriteTarget};
use yadgar_write::pb::yadgar::queueapi::v1::queue_service_server::{
    QueueService, QueueServiceServer,
};
use yadgar_write::pb::yadgar::queueapi::v1::write_sink_service_server::{
    WriteSinkService, WriteSinkServiceServer,
};
use yadgar_write::pb::yadgar::queueapi::v1::{
    ApplyQueuedWriteRequest, ApplyQueuedWriteResponse, ClaimWritesRequest, ClaimWritesResponse,
    DeliverNoticesRequest, DeliverNoticesResponse, EnqueueWriteRequest, EnqueueWriteResponse,
    SettleWritesRequest, SettleWritesResponse,
};
use yadgar_write::sinks::{Sink, Sinks};

/// The stub sinks' own decode limit: above one job at the payload bound.
pub const SINK_DECODE_LIMIT: usize = 8 * 1024 * 1024;

/// The claim id every scripted claim answers with.
pub const CLAIM: &str = "yadgar:write-claim:c1";

/// One event, in the order the two stubs saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Claim,
    Sink(&'static str, String),
    Settle(String),
}

pub type Log = Arc<Mutex<Vec<Event>>>;

/// What the stub `queue` received.
#[derive(Default)]
pub struct QueueSeen {
    pub claims: Vec<ClaimWritesRequest>,
    pub settles: Vec<SettleWritesRequest>,
    pub settle_timeouts: Vec<Option<String>>,
}

impl QueueSeen {
    /// Every outcome, in the order the settles arrived.
    pub fn outcomes(&self) -> Vec<WriteOutcome> {
        self.settles
            .iter()
            .flat_map(|s| s.outcomes.iter().cloned())
            .collect()
    }
}

struct QueueStub {
    claims: Mutex<VecDeque<Vec<WriteJob>>>,
    seen: Arc<Mutex<QueueSeen>>,
    log: Log,
}

#[tonic::async_trait]
impl QueueService for QueueStub {
    async fn enqueue_write(
        &self,
        _: Request<EnqueueWriteRequest>,
    ) -> Result<Response<EnqueueWriteResponse>, Status> {
        Err(Status::unimplemented("write never enqueues"))
    }

    async fn claim_writes(
        &self,
        request: Request<ClaimWritesRequest>,
    ) -> Result<Response<ClaimWritesResponse>, Status> {
        self.log.lock().unwrap().push(Event::Claim);
        self.seen.lock().unwrap().claims.push(request.into_inner());
        let jobs = self.claims.lock().unwrap().pop_front().unwrap_or_default();
        Ok(Response::new(ClaimWritesResponse {
            claim_id: CLAIM.to_string(),
            ready: jobs.len() as u64,
            jobs,
            oldest_ready_age_seconds: 0,
        }))
    }

    async fn settle_writes(
        &self,
        request: Request<SettleWritesRequest>,
    ) -> Result<Response<SettleWritesResponse>, Status> {
        let timeout = header(&request, "grpc-timeout");
        let request = request.into_inner();
        {
            let mut log = self.log.lock().unwrap();
            for outcome in &request.outcomes {
                log.push(Event::Settle(outcome.job_id.clone()));
            }
        }
        let mut seen = self.seen.lock().unwrap();
        seen.settle_timeouts.push(timeout);
        let settled = request.outcomes.len() as u32;
        seen.settles.push(request);
        Ok(Response::new(SettleWritesResponse {
            settled,
            stale: 0,
            notices: 0,
        }))
    }

    async fn deliver_notices(
        &self,
        _: Request<DeliverNoticesRequest>,
    ) -> Result<Response<DeliverNoticesResponse>, Status> {
        Err(Status::unimplemented("write never delivers notices"))
    }
}

/// How a stub sink answers one call: after `delay`, with `result`.
#[derive(Clone)]
pub struct Answer {
    pub delay: Duration,
    pub result: Result<(), Status>,
}

impl Answer {
    pub fn ok() -> Self {
        Self {
            delay: Duration::ZERO,
            result: Ok(()),
        }
    }

    pub fn status(code: Code, message: &str) -> Self {
        Self {
            delay: Duration::ZERO,
            result: Err(Status::new(code, message)),
        }
    }

    pub fn after(delay: Duration) -> Self {
        Self {
            delay,
            result: Ok(()),
        }
    }
}

/// The script: the answer for the n-th call (0-based) a sink receives.
pub type Script = Arc<dyn Fn(usize) -> Answer + Send + Sync>;

/// Every call answers the same.
pub fn always(answer: Answer) -> Script {
    Arc::new(move |_| answer.clone())
}

/// What a stub sink received.
#[derive(Default)]
pub struct SinkSeen {
    pub requests: Vec<ApplyQueuedWriteRequest>,
    pub timeouts: Vec<Option<String>>,
    /// The client-certificate common name each call carried (none in
    /// cleartext).
    pub callers: Vec<Option<String>>,
}

struct SinkStub {
    name: &'static str,
    script: Script,
    seen: Arc<Mutex<SinkSeen>>,
    log: Log,
    arrived: Arc<Notify>,
}

#[tonic::async_trait]
impl WriteSinkService for SinkStub {
    async fn apply_queued_write(
        &self,
        request: Request<ApplyQueuedWriteRequest>,
    ) -> Result<Response<ApplyQueuedWriteResponse>, Status> {
        let timeout = header(&request, "grpc-timeout");
        let caller = caller_common_name(&request);
        let request = request.into_inner();
        self.log
            .lock()
            .unwrap()
            .push(Event::Sink(self.name, request.job_id.clone()));
        let n = {
            let mut seen = self.seen.lock().unwrap();
            seen.timeouts.push(timeout);
            seen.callers.push(caller);
            seen.requests.push(request);
            seen.requests.len() - 1
        };
        self.arrived.notify_one();
        let answer = (self.script)(n);
        tokio::time::sleep(answer.delay).await;
        answer
            .result
            .map(|()| Response::new(ApplyQueuedWriteResponse {}))
    }
}

fn header<T>(request: &Request<T>, name: &str) -> Option<String> {
    request
        .metadata()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

/// Bind a loopback port FIRST, then serve the bound listener: picking a port
/// and reopening it leaves a window in which something else takes it.
async fn bind() -> (u16, TcpListenerStream) {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    (port, TcpListenerStream::new(listener))
}

/// A lazy channel to loopback at `port`, as `upstream::connect` dials.
pub async fn channel(port: u16) -> Channel {
    yadgar_write::upstream::connect("127.0.0.1", port, None, Duration::from_secs(59))
        .await
        .expect("a lazy dial to loopback cannot fail")
}

/// A port nothing listens on.
pub fn closed_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The stub `queue`, answering each claim with the next batch of `claims`
/// (and an empty claim once they run out).
pub async fn queue(claims: Vec<Vec<WriteJob>>, log: &Log) -> (u16, Arc<Mutex<QueueSeen>>) {
    let seen = Arc::new(Mutex::new(QueueSeen::default()));
    let stub = QueueStub {
        claims: Mutex::new(claims.into()),
        seen: seen.clone(),
        log: log.clone(),
    };
    let (port, incoming) = bind().await;
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(QueueServiceServer::new(stub))
            .serve_with_incoming(incoming)
            .await;
    });
    (port, seen)
}

/// One stub sink and what it saw.
pub struct StubSink {
    pub port: u16,
    pub seen: Arc<Mutex<SinkSeen>>,
    pub arrived: Arc<Notify>,
}

pub async fn sink(name: &'static str, script: Script, log: &Log) -> StubSink {
    sink_over(name, script, log, None).await
}

/// A stub sink behind `tls` (the real listener construction,
/// `serve::builder`), or in cleartext with `None`.
pub async fn sink_over(
    name: &'static str,
    script: Script,
    log: &Log,
    tls: Option<&ServerTls>,
) -> StubSink {
    let seen = Arc::new(Mutex::new(SinkSeen::default()));
    let arrived = Arc::new(Notify::new());
    let stub = SinkStub {
        name,
        script,
        seen: seen.clone(),
        log: log.clone(),
        arrived: arrived.clone(),
    };
    let (port, incoming) = bind().await;
    let router = yadgar_write::serve::builder(tls, &limits())
        .expect("the stub listener's identity is usable")
        // RAISED so a job at the 4 MiB payload bound reaches the stub: the
        // claim decode limit is what `tests/drain.rs` holds, not this one.
        .add_service(
            WriteSinkServiceServer::new(stub).max_decoding_message_size(SINK_DECODE_LIMIT),
        );
    tokio::spawn(async move {
        let _ = router.serve_with_incoming(incoming).await;
    });
    StubSink {
        port,
        seen,
        arrived,
    }
}

/// The plan's values: poll 500 ms, batch 20, lease 120 s, 20 attempts, backoff
/// 30 s to 3,600 s.
pub fn config() -> DrainConfig {
    DrainConfig {
        poll: Duration::from_millis(500),
        batch: 20,
        lease_seconds: 120,
        max_attempts: 20,
        backoff: Backoff {
            base_seconds: 30,
            max_seconds: 3600,
        },
    }
}

/// The sink timeout the plan's values state (`sinks.*.requestTimeoutSeconds`).
pub const SINK_TIMEOUT: Duration = Duration::from_secs(14);

/// A drain against the stub `queue` at `queue_port` and the two sinks.
pub async fn drain(
    queue_port: u16,
    memory_port: u16,
    wiki_port: u16,
    config: DrainConfig,
) -> Drain {
    let sinks = Sinks {
        memory: Sink::new(channel(memory_port).await, SINK_TIMEOUT),
        wiki: Some(Sink::new(channel(wiki_port).await, SINK_TIMEOUT)),
    };
    Drain::new(channel(queue_port).await, SINK_TIMEOUT, sinks, config)
}

/// A drain whose wiki sink is disabled (`SINKS_WIKI_ENABLED=false`).
pub async fn drain_without_wiki(queue_port: u16, memory_port: u16, config: DrainConfig) -> Drain {
    let sinks = Sinks {
        memory: Sink::new(channel(memory_port).await, SINK_TIMEOUT),
        wiki: None,
    };
    Drain::new(channel(queue_port).await, SINK_TIMEOUT, sinks, config)
}

/// A job as `queue-db` hands one out: user `u1`, project `p1`, key `k1`.
pub fn job(id: &str, target: WriteTarget, attempts: u32) -> WriteJob {
    WriteJob {
        id: id.to_string(),
        target: target as i32,
        scope: Some(Scope {
            user_id: "u1".to_string(),
            project_id: "p1".to_string(),
            team_ids: vec!["t1".to_string(), "t2".to_string()],
            instance_id: "i1".to_string(),
            request_id: "r1".to_string(),
            ..Default::default()
        }),
        idempotency: Some(Idempotency {
            key: format!("k1-{id}"),
        }),
        payload: vec![1, 2, 3, 0, 255],
        attempts,
        enqueued_at: None,
        seal: vec![9; 32],
    }
}

/// A status carrying the `yadgar-target-urn` trailer.
pub fn with_target_urn(code: Code, message: &str, urn: &str) -> Status {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(
        "yadgar-target-urn",
        MetadataValue::try_from(urn).expect("an ASCII urn"),
    );
    Status::with_metadata(code, message, metadata)
}

pub fn new_log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

/// The chart's shipped `server.limits` (ADR-1006).
pub fn limits() -> yadgar_write::serve::ServerLimits {
    yadgar_write::serve::limits_from_lookup(|key| {
        match key {
            "LISTEN_MAX_CONCURRENT_STREAMS" => Some("256"),
            "LISTEN_KEEPALIVE_INTERVAL_SECS" => Some("30"),
            "LISTEN_KEEPALIVE_TIMEOUT_SECS" => Some("10"),
            "LISTEN_MAX_HEADER_LIST_BYTES" => Some("16384"),
            "LISTEN_MAX_CONNECTION_AGE_SECS" => Some("1800"),
            _ => None,
        }
        .map(str::to_string)
    })
    .expect("the chart's shipped limits are in range")
}
