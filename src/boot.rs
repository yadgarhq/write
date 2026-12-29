//! The two stretches of boot that are not `main`'s wiring: installing the
//! logging subscriber, and running the server until it has drained.
//!
//! **A BINARY-ONLY MODULE, and that is the point of the file rather than an
//! accident of where it sits.** `lib.rs` does not declare it, so nothing here
//! joins `yadgar_write`'s public surface; `main.rs` reaches it as `mod boot;`
//! and the crate root's own `env_required` reaches back the other way.
//!
//! **WHY NOT IN `main.rs`.** Extracting into the same file would have taken
//! that file across the 500-line ceiling it passes today — an extraction only
//! ever adds lines to the file it lands in. Nor into `serve.rs`, which would
//! have needed a new `pub fn` on a published module to hold something no
//! caller outside this binary may use.
//!
//! Nothing here changed on the way over. Every line runs in the order it ran
//! in, including the order in which a misconfigured deployment is refused.

use std::net::SocketAddr;

use tonic::transport::Server;
use yadgar_lifecycle::{drain_within, shutdown, Drain, DRAIN_BUDGET};
use yadgar_write::drain::Drain as WriteDrain;
use yadgar_write::rotate::{self, Inputs, Schedule};
use yadgar_write::serve::{ClientAuth, ServerTls};

use crate::{env_required, refusal};

/// The JSON subscriber, installed before anything else can want to log.
pub fn install_logging() {
    tracing_subscriber::fmt()
        .json()
        // A DEFAULT, because from_default_env() with RUST_LOG unset enables
        // NOTHING — the service runs silently and its boot sequence, its
        // capability probe result and its errors all vanish. Found by deploying:
        // two replicas were Running and `kubectl logs` returned nothing at all,
        // so the only way to see why one had restarted was the previous
        // container's exit output.
        //
        // A service nobody can observe is one D67 cannot measure either.
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")), // ADR-0569-EXCEPTION(LIB): the log level is observability, not behaviour (965 census row B8).
        )
        .init();
}

/// BOUND BEFORE THE LINE IS LOGGED, so "write listening" is true when a reader
/// sees it: a client (or a test) that connects the moment it reads the line
/// must not be refused. The server task only ACCEPTS on this listener. A bind
/// failure (the address held by another process) is named here, with the
/// wording the server's own error used to carry.
async fn bind(addr: SocketAddr) -> Result<tokio::net::TcpListener, String> {
    tokio::net::TcpListener::bind(addr).await.map_err(|e| {
        format!(
            "the gRPC server on LISTEN={addr} stopped with an error: {}",
            refusal(&e)
        )
    })
}

/// EVERYTHING AFTER THE UPSTREAM CHANNELS EXIST: the metrics exporter, the
/// listener, the write drain, and the bounded shutdown.
///
/// One helper rather than several, because this is one stretch of a sequence
/// whose ORDER is the behaviour. The exporter is installed before the gauge
/// that feeds it, the signal handlers are armed before the server is spawned,
/// and the drain's budget starts when shutdown is requested. Cutting between
/// those steps would produce parts that cannot be read — or reordered — apart.
///
/// The two remaining `env_required` reads stay HERE, at the point in the
/// sequence they were always at, rather than moving up beside the others: a
/// deployment with a bad `METRICS_LISTEN` must still be refused where it was
/// refused before.
pub async fn serve_until_drained(
    mut server: Server,
    tls: Option<ServerTls>,
    drain: WriteDrain,
    watch_inputs: Inputs,
    schedule: Schedule,
) -> Result<(), Box<dyn std::error::Error>> {
    // The BINARY installs the exporter, never the library — a library that
    // installs one picks the backend for every service linking it. A failure here
    // is logged and ignored: a service that cannot export metrics should still
    // serve traffic, which is D67's rule applied to the metrics path too.
    // Named on the way out, for the reason given on QUEUE_PORT above.
    let metrics_addr: SocketAddr = env_required("METRICS_LISTEN")?
        .parse()
        .map_err(|e| format!("METRICS_LISTEN is not a host:port address: {e}"))?;
    if let Err(e) = yadgar_telemetry::metrics::install_prometheus(metrics_addr) {
        tracing::warn!(error = %e, "metrics endpoint unavailable; continuing without it");
    }

    // AFTER THE EXPORTER, NEVER BEFORE IT. A value recorded before there is a
    // recorder is a value nobody ever sees.
    watch_inputs.export_not_after();

    // Named on the way out, for the reason given on QUEUE_PORT above.
    let addr: SocketAddr = env_required("LISTEN")?
        .parse()
        .map_err(|e| format!("LISTEN is not a host:port address: {e}"))?;

    // ARMED BEFORE THE SERVER IS SPAWNED, and that ordering is the fix rather
    // than an accident of where the line sits. `yadgar_lifecycle::shutdown`
    // installs both signal handlers when it is CALLED — a SIGTERM arriving between here and
    // the first poll of the future would otherwise take the process's default
    // disposition and kill it outright.
    let signals = shutdown().map_err(|e| {
        format!("the SIGTERM and SIGINT handlers could not be installed: {e}. Refusing to start: a server that cannot hear SIGTERM cannot drain, and Kubernetes ends every pod with one")
    })?;

    let listener = bind(addr).await?;

    tracing::info!(
        %addr,
        tls = tls.is_some(),
        client_auth = %tls.as_ref().map_or(ClientAuth::Off, |t| t.client_auth()),
        watching = watch_inputs.watched().len(),
        rotation_poll_secs = schedule.poll().as_secs(),
        rotation_splay_max_secs = schedule.splay_max().as_secs(),
        drain_budget_secs = DRAIN_BUDGET.as_secs(),
        "write listening"
    );

    // THE SERVER IS SPAWNED AND ASKED TO STOP THROUGH A CHANNEL, rather than
    // handed the shutdown future directly, because the drain has to be BOUNDED
    // and a budget's clock must start when shutdown is REQUESTED. A `timeout`
    // around the serving future itself would bound the server's whole life
    // instead, and end the process one budget after boot, on every boot.
    // NO SERVICE IS MOUNTED, and that is the design (plan "Behaviour
    // (`write`)": "no public RPC. It serves health only"). The listener exists
    // for the readiness probe, a `tcpSocket` on this port, and answers every
    // RPC `UNIMPLEMENTED` (`tests/boot.rs`).
    let routes = tonic::service::Routes::default();

    // THE DRAIN RUNS BESIDE THE LISTENER and stops when shutdown is requested:
    // it finishes the job in flight, settles the jobs it has not sent
    // `DEFERRED`, and ends (`yadgar_write::drain`).
    let (halt, halted) = tokio::sync::watch::channel(false);
    let draining = tokio::spawn(drain.run(halted));

    let (ask_to_stop, stop_requested) = tokio::sync::oneshot::channel();
    let serving = tokio::spawn(server.add_routes(routes).serve_with_incoming_shutdown(
        tokio_stream::wrappers::TcpListenerStream::new(listener),
        async {
            let _ = stop_requested.await;
        },
    ));
    let stop = async {
        tokio::select! {
            () = signals => {}
            () = rotate::watch(watch_inputs, schedule) => {}
        }
        let _ = halt.send(true);
    };
    match drain_within(serving, ask_to_stop, stop, DRAIN_BUDGET).await {
        // NAMED, not a bare `?` (ledger 1333). `serve_with_incoming_shutdown`'s error
        // is `tonic::transport::Error`, whose entire `Display` is the two
        // words "transport error" — the bind collision or listener failure
        // underneath it sits one `source()` hop down, reachable only by the
        // same chain walk `main`'s own refusal already takes. Without this,
        // an operator staring at a CrashLoopBackOff for a `LISTEN` already
        // held by another process reads "Error: transport error" and learns
        // neither which address nor why.
        Drain::Finished(result) => result.map_err(|e| {
            format!(
                "the gRPC server on LISTEN={addr} stopped with an error: {}",
                refusal(&e)
            )
        })?,
        Drain::Overran => tracing::error!(
            budget_secs = DRAIN_BUDGET.as_secs(),
            "the drain did not finish within its budget; ending anyway with calls still in \
             flight. A request blocked this long is the thing to look at"
        ),
    }

    // The same budget again, for the job in flight. A drain that overruns it
    // is abandoned: its job keeps its lease and returns as a suspect, charged
    // one attempt (plan "No head of line", rule 6).
    if tokio::time::timeout(DRAIN_BUDGET, draining).await.is_err() {
        tracing::error!(
            budget_secs = DRAIN_BUDGET.as_secs(),
            "the write drain did not stop within its budget; its job returns when the lease lapses"
        );
    }
    Ok(())
}
