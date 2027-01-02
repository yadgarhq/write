//! The closed sink map (plan "Behaviour (`write`)"): which module applies a
//! job, and the call that asks it to.

use std::time::Duration;

use tonic::transport::Channel;
use tonic::{Request, Status};
use yadgar_dial::Deadline;

use crate::config::SinksConfig;
use crate::pb::yadgar::queue::v1::{WriteJob, WriteTarget};
use crate::pb::yadgar::queueapi::v1::write_sink_service_client::WriteSinkServiceClient;
use crate::pb::yadgar::queueapi::v1::ApplyQueuedWriteRequest;
use crate::upstream::{self, UpstreamTls};

/// One sink module's `WriteSinkService`, bounded by its
/// `sinks.<sink>.requestTimeoutSeconds`.
#[derive(Clone)]
pub struct Sink {
    client: WriteSinkServiceClient<Channel>,
    timeout: Duration,
}

impl Sink {
    /// `ApplyQueuedWriteResponse` is empty (D48), so tonic's default 4 MiB
    /// decode limit stays. The request is not limited on this side: a job at
    /// the payload bound is above 4 MiB, and the sink's own server must read
    /// it (QU7, QU11).
    pub fn new(channel: Channel, timeout: Duration) -> Self {
        Self {
            client: WriteSinkServiceClient::new(channel),
            timeout,
        }
    }

    /// Ask the sink to apply `job`. The call carries `grpc-timeout` and is cut
    /// off at the bound wherever it waits, as `DEADLINE_EXCEEDED`
    /// (`yadgar_dial::Deadline::call`, ADR-1019). The status IS the outcome:
    /// `crate::classify` reads it.
    pub async fn apply(&self, job: &WriteJob) -> Result<(), Status> {
        let mut client = self.client.clone();
        Deadline::none()
            .call(
                self.timeout,
                Request::new(apply_request(job)),
                |request| async move { client.apply_queued_write(request).await },
            )
            .await
            .map(drop)
    }
}

/// The sink request for `job`: every field the job carries, unchanged. The
/// sink verifies the seal over the `Scope`, the key and the payload (ADR-1703
/// QQ13), so `write` must not touch any of them.
pub fn apply_request(job: &WriteJob) -> ApplyQueuedWriteRequest {
    ApplyQueuedWriteRequest {
        idempotency: job.idempotency.clone(),
        scope: job.scope.clone(),
        job_id: job.id.clone(),
        target: job.target,
        payload: job.payload.clone(),
        seal: job.seal.clone(),
    }
}

/// `sinks.memory.*` and `sinks.wiki.*`. `sinks.graph.*` comes with QU15.
#[derive(Clone)]
pub struct Sinks {
    pub memory: Sink,
    /// `None` when `sinks.wiki.enabled` is false: a `WIKI_CREATE` then has no
    /// sink, as a target the map does not know has none.
    pub wiki: Option<Sink>,
}

impl Sinks {
    /// The sink for `target`, or `None` for a target with no sink in the map
    /// (`GRAPH_INDEX` and `GRAPH_FORGET` before QU15, `UNSPECIFIED`, or a
    /// value this build does not know).
    pub fn route(&self, target: i32) -> Option<&Sink> {
        match WriteTarget::try_from(target) {
            Ok(WriteTarget::MemoryCreate) => Some(&self.memory),
            Ok(WriteTarget::WikiCreate) => self.wiki.as_ref(),
            _ => None,
        }
    }
}

/// Dial each enabled sink, lazily (ADR-0532): a sink that is not up yet costs a
/// `RETRY`, not a boot.
///
/// **THE SINKS TAKE THE QUEUE HOP'S TRUST ANCHOR AND CLIENT IDENTITY.** One
/// `write-caller` leaf is presented to `queue`, `memory` and `wiki` alike
/// (#855), verified against one authority. Each sink is verified against its
/// OWN host, so the queue hop's `TLS_DOMAIN` is dropped for them
/// ([`UpstreamTls::without_domain`]).
///
/// # Errors
///
/// What `upstream::connect` refuses before any dial: an unusable CA bundle or
/// client identity.
pub async fn connect(
    config: &SinksConfig,
    queue_tls: Option<&UpstreamTls>,
) -> Result<Sinks, yadgar_dial::BalanceError> {
    let tls = queue_tls.map(UpstreamTls::without_domain);
    let dial = |sink: &crate::config::SinkConfig| {
        let tls = tls.clone();
        let sink = sink.clone();
        async move {
            let channel =
                upstream::connect(&sink.host, sink.port, tls.as_ref(), sink.request_timeout)
                    .await?;
            Ok::<_, yadgar_dial::BalanceError>(Sink::new(channel, sink.request_timeout))
        }
    };
    let wiki = match &config.wiki {
        Some(wiki) => Some(dial(wiki).await?),
        // NOT DIALLED: a host that never resolves makes `yadgar_dial` log an
        // ERROR every tick (yaadgaar 1546).
        None => None,
    };
    Ok(Sinks {
        memory: dial(&config.memory).await?,
        wiki,
    })
}
