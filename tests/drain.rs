//! The drain end to end: the real `Drain` against a stub `queue` and stub
//! sinks on loopback (plan § QU6).

mod stub;

use std::time::{Duration, Instant};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tonic::{Code, Status};

use stub::{always, job, new_log, Answer, Event};
use yadgar_write::drain::MISCONFIGURED;
use yadgar_write::gate::{GateError, Verdict};
use yadgar_write::pb::yadgar::queue::v1::{SettleKind, WriteJob, WriteTarget};

const MEMORY: WriteTarget = WriteTarget::MemoryCreate;

/// One pass of a drain with the plan's values over `jobs`, the memory sink
/// answering by `memory` and the wiki sink OK. Returns the queue's record and
/// both sinks.
async fn one_pass(
    jobs: Vec<WriteJob>,
    memory: stub::Script,
) -> (
    std::sync::Arc<std::sync::Mutex<stub::QueueSeen>>,
    stub::StubSink,
    stub::StubSink,
) {
    let log = new_log();
    let (queue, seen) = stub::queue(vec![jobs], &log).await;
    let memory = stub::sink("memory", memory, &log).await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let mut drain = stub::drain(queue, memory.port, wiki.port, stub::config()).await;
    drain.pass().await.expect("the claim is answered");
    (seen, memory, wiki)
}

/// The value of `yadgar_write_misconfigured_total` after `body` runs on a
/// current-thread runtime under a local recorder.
fn misconfigured_after(body: impl std::future::Future<Output = ()>) -> u64 {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(body)
    });
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .find(|(key, ..)| key.key().name() == MISCONFIGURED)
        .map(|(.., value)| match value {
            DebugValue::Counter(n) => n,
            other => panic!("{MISCONFIGURED} is not a counter: {other:?}"),
        })
        .unwrap_or(0)
}

#[tokio::test]
async fn a_memory_create_answered_ok_settles_applied() {
    let (seen, memory, wiki) = one_pass(vec![job("j1", MEMORY, 1)], always(Answer::ok())).await;
    let outcomes = seen.lock().unwrap().outcomes();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].job_id, "j1");
    assert_eq!(outcomes[0].kind, SettleKind::Applied as i32);
    assert_eq!(memory.seen.lock().unwrap().requests.len(), 1);
    assert_eq!(wiki.seen.lock().unwrap().requests.len(), 0);
}

#[tokio::test]
async fn a_wiki_create_goes_to_the_wiki_sink_only() {
    let jobs = vec![job("j1", WriteTarget::WikiCreate, 1)];
    let (seen, memory, wiki) = one_pass(jobs, always(Answer::ok())).await;
    assert_eq!(memory.seen.lock().unwrap().requests.len(), 0);
    assert_eq!(wiki.seen.lock().unwrap().requests.len(), 1);
    assert_eq!(
        seen.lock().unwrap().outcomes()[0].kind,
        SettleKind::Applied as i32
    );
}

#[test]
fn a_target_with_no_sink_retries_and_counts_a_misconfiguration() {
    for target in [
        WriteTarget::GraphIndex,
        WriteTarget::GraphForget,
        WriteTarget::Unspecified,
    ] {
        let mut outcome = None;
        let counted = misconfigured_after(async {
            let (seen, memory, wiki) =
                one_pass(vec![job("j1", target, 2)], always(Answer::ok())).await;
            assert_eq!(memory.seen.lock().unwrap().requests.len(), 0, "{target:?}");
            assert_eq!(wiki.seen.lock().unwrap().requests.len(), 0, "{target:?}");
            outcome = Some(seen.lock().unwrap().outcomes()[0].clone());
        });
        let outcome = outcome.unwrap();
        assert_eq!(outcome.kind, SettleKind::Retry as i32, "{target:?}");
        assert_eq!(
            outcome.retry_after_seconds, 60,
            "{target:?}: the backoff at attempt 2"
        );
        assert_eq!(counted, 1, "{target:?}: {MISCONFIGURED} rises by 1");
    }
}

#[test]
fn a_misconfiguration_code_from_the_sink_is_counted() {
    for code in [
        Code::Unimplemented,
        Code::PermissionDenied,
        Code::Unauthenticated,
    ] {
        let mut kind = None;
        let counted = misconfigured_after(async {
            let script = always(Answer::status(code, "m"));
            let (seen, ..) = one_pass(vec![job("j1", MEMORY, 1)], script).await;
            kind = Some(seen.lock().unwrap().outcomes()[0].kind);
        });
        assert_eq!(kind, Some(SettleKind::Retry as i32), "{code:?}");
        assert_eq!(counted, 1, "{code:?}: {MISCONFIGURED} rises by 1");
    }
}

#[tokio::test]
async fn a_refusal_with_a_target_urn_trailer_settles_refused_with_it() {
    let answer = Answer {
        delay: Duration::ZERO,
        result: Err(stub::with_target_urn(
            Code::FailedPrecondition,
            "m",
            "yadgar:memory:x",
        )),
    };
    let (seen, ..) = one_pass(vec![job("j1", MEMORY, 1)], always(answer)).await;
    let outcome = seen.lock().unwrap().outcomes()[0].clone();
    assert_eq!(outcome.kind, SettleKind::Refused as i32);
    assert_eq!(outcome.reason, "FAILED_PRECONDITION");
    assert_eq!(outcome.detail, "m");
    assert_eq!(outcome.target_urn.as_deref(), Some("yadgar:memory:x"));
}

#[tokio::test]
async fn an_unavailable_target_defers_the_rest_of_its_jobs_unsent() {
    let jobs = vec![
        job("j1", MEMORY, 1),
        job("j2", MEMORY, 1),
        job("j3", WriteTarget::WikiCreate, 1),
        job("j4", MEMORY, 1),
    ];
    let (seen, memory, wiki) = one_pass(jobs, always(Answer::status(Code::Unavailable, "m"))).await;
    let outcomes = seen.lock().unwrap().outcomes();
    let kinds: Vec<_> = outcomes
        .iter()
        .map(|o| (o.job_id.as_str(), o.kind, o.retry_after_seconds))
        .collect();
    assert_eq!(
        kinds,
        vec![
            ("j1", SettleKind::Retry as i32, 30),
            ("j2", SettleKind::Deferred as i32, 30),
            ("j3", SettleKind::Applied as i32, 0),
            ("j4", SettleKind::Deferred as i32, 30),
        ]
    );
    let sent: Vec<_> = memory
        .seen
        .lock()
        .unwrap()
        .requests
        .iter()
        .map(|r| r.job_id.clone())
        .collect();
    assert_eq!(sent, vec!["j1"], "the deferred jobs are never sent");
    assert_eq!(
        wiki.seen.lock().unwrap().requests.len(),
        1,
        "another target is not deferred"
    );
}

fn failing_gate(_: &WriteJob) -> Result<Verdict, GateError> {
    Err(GateError("the gate's store is down".to_string()))
}

fn refusing_gate(_: &WriteJob) -> Result<Verdict, GateError> {
    Ok(Verdict::Refuse {
        reason: "FAILED_PRECONDITION".to_string(),
        detail: "a duplicate of yadgar:memory:y".to_string(),
        target_urn: Some("yadgar:memory:y".to_string()),
    })
}

#[tokio::test]
async fn a_gate_error_retries_and_never_applies() {
    let log = new_log();
    let (queue, seen) = stub::queue(vec![vec![job("j1", MEMORY, 1)]], &log).await;
    let memory = stub::sink("memory", always(Answer::ok()), &log).await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let mut drain = stub::drain(queue, memory.port, wiki.port, stub::config())
        .await
        .with_gate(failing_gate);
    drain.pass().await.unwrap();
    let outcome = seen.lock().unwrap().outcomes()[0].clone();
    assert_eq!(outcome.kind, SettleKind::Retry as i32);
    assert!(
        !outcome.detail.contains("store is down"),
        "a gate's own text: {}",
        outcome.detail
    );
    assert_eq!(
        memory.seen.lock().unwrap().requests.len(),
        0,
        "a failed gate never applies"
    );
}

#[tokio::test]
async fn a_gate_refusal_settles_refused_with_its_target_urn() {
    let log = new_log();
    let (queue, seen) = stub::queue(vec![vec![job("j1", MEMORY, 1)]], &log).await;
    let memory = stub::sink("memory", always(Answer::ok()), &log).await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let mut drain = stub::drain(queue, memory.port, wiki.port, stub::config())
        .await
        .with_gate(refusing_gate);
    drain.pass().await.unwrap();
    let outcome = seen.lock().unwrap().outcomes()[0].clone();
    assert_eq!(outcome.kind, SettleKind::Refused as i32);
    assert_eq!(outcome.reason, "FAILED_PRECONDITION");
    assert_eq!(outcome.target_urn.as_deref(), Some("yadgar:memory:y"));
    assert_eq!(memory.seen.lock().unwrap().requests.len(), 0);
}

#[tokio::test]
async fn a_sink_slower_than_its_timeout_is_cut_off_and_retried() {
    let started = Instant::now();
    let (seen, memory, _) = one_pass(
        vec![job("j1", MEMORY, 1)],
        always(Answer::after(Duration::from_secs(30))),
    )
    .await;
    let elapsed = started.elapsed();
    let outcome = seen.lock().unwrap().outcomes()[0].clone();
    assert_eq!(outcome.kind, SettleKind::Retry as i32);
    assert_eq!(outcome.reason, "DEADLINE_EXCEEDED");
    assert!(
        elapsed >= Duration::from_secs(14) && elapsed < Duration::from_secs(20),
        "cut off at 14 s, not at 30 s: {elapsed:?}"
    );
    let header = memory.seen.lock().unwrap().timeouts[0]
        .clone()
        .expect("a grpc-timeout header");
    let micros: u64 = header.trim_end_matches('u').parse().unwrap_or_else(|_| {
        let millis: u64 = header.trim_end_matches('m').parse().expect("u or m units");
        millis * 1000
    });
    assert!(
        micros <= 14_000_000 && micros > 13_000_000,
        "grpc-timeout {header}"
    );
}

#[tokio::test]
async fn the_drain_stops_sending_at_half_the_lease() {
    let mut config = stub::config();
    config.lease_seconds = 4;
    let log = new_log();
    let jobs = (1..=5).map(|n| job(&format!("j{n}"), MEMORY, 1)).collect();
    let (queue, seen) = stub::queue(vec![jobs], &log).await;
    let memory = stub::sink(
        "memory",
        always(Answer::after(Duration::from_secs(1))),
        &log,
    )
    .await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let mut drain = stub::drain(queue, memory.port, wiki.port, config).await;
    drain.pass().await.unwrap();
    let outcomes = seen.lock().unwrap().outcomes();
    let kinds: Vec<_> = outcomes
        .iter()
        .map(|o| (o.job_id.as_str(), o.kind, o.retry_after_seconds))
        .collect();
    assert_eq!(
        kinds,
        vec![
            ("j1", SettleKind::Applied as i32, 0),
            ("j2", SettleKind::Applied as i32, 0),
            ("j3", SettleKind::Deferred as i32, 1),
            ("j4", SettleKind::Deferred as i32, 1),
            ("j5", SettleKind::Deferred as i32, 1),
        ]
    );
    assert_eq!(
        memory.seen.lock().unwrap().requests.len(),
        2,
        "nothing is sent after 2 s"
    );
    assert_eq!(
        seen.lock().unwrap().settles.len(),
        5,
        "one call per unsent job"
    );
}

#[tokio::test]
async fn each_outcome_is_settled_alone_before_the_next_sink_call() {
    let log = new_log();
    let jobs = (1..=3).map(|n| job(&format!("j{n}"), MEMORY, 1)).collect();
    let (queue, seen) = stub::queue(vec![jobs], &log).await;
    let memory = stub::sink("memory", always(Answer::ok()), &log).await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let mut drain = stub::drain(queue, memory.port, wiki.port, stub::config()).await;
    drain.pass().await.unwrap();
    let events = log.lock().unwrap().clone();
    let expected = vec![
        Event::Claim,
        Event::Sink("memory", "j1".to_string()),
        Event::Settle("j1".to_string()),
        Event::Sink("memory", "j2".to_string()),
        Event::Settle("j2".to_string()),
        Event::Sink("memory", "j3".to_string()),
        Event::Settle("j3".to_string()),
    ];
    assert_eq!(events, expected);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.settles.len(), 3);
    for settle in &seen.settles {
        assert_eq!(settle.outcomes.len(), 1, "one outcome per SettleWrites");
        assert_eq!(settle.claim_id, stub::CLAIM);
        assert_eq!(settle.max_attempts, 20, "max_attempts = DRAIN_MAX_ATTEMPTS");
    }
    assert!(
        seen.settle_timeouts.iter().all(Option::is_some),
        "every settle carries a deadline"
    );
}

#[tokio::test]
async fn settle_carries_the_configured_max_attempts() {
    let mut config = stub::config();
    config.max_attempts = 7;
    let log = new_log();
    let (queue, seen) = stub::queue(vec![vec![job("j1", MEMORY, 1)]], &log).await;
    let memory = stub::sink("memory", always(Answer::ok()), &log).await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let mut drain = stub::drain(queue, memory.port, wiki.port, config).await;
    drain.pass().await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.claims[0].max_attempts, 7);
    assert_eq!(seen.settles[0].max_attempts, 7);
}

#[tokio::test]
async fn an_aborted_drain_has_settled_only_the_jobs_before_the_one_in_flight() {
    let log = new_log();
    let jobs = (1..=3).map(|n| job(&format!("j{n}"), MEMORY, 1)).collect();
    let (queue, seen) = stub::queue(vec![jobs], &log).await;
    let script: stub::Script = std::sync::Arc::new(|n| {
        if n == 0 {
            Answer::ok()
        } else {
            Answer::after(Duration::from_secs(60))
        }
    });
    let memory = stub::sink("memory", script, &log).await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let mut drain = stub::drain(queue, memory.port, wiki.port, stub::config()).await;
    let running = tokio::spawn(async move { drain.pass().await });
    for call in ["first", "second"] {
        tokio::time::timeout(Duration::from_secs(10), memory.arrived.notified())
            .await
            .unwrap_or_else(|_| panic!("the {call} sink call never arrived"));
    }
    running.abort();
    let _ = running.await;
    let seen = seen.lock().unwrap();
    assert_eq!(seen.settles.len(), 1, "exactly one SettleWrites");
    assert_eq!(seen.settles[0].outcomes[0].job_id, "j1");
}

#[tokio::test]
async fn a_full_claim_starts_the_next_pass_without_the_poll_sleep() {
    let mut config = stub::config();
    config.batch = 1;
    config.poll = Duration::from_secs(60);
    let log = new_log();
    let claims = vec![vec![job("j1", MEMORY, 1)], vec![job("j2", MEMORY, 1)]];
    let (queue, seen) = stub::queue(claims, &log).await;
    let memory = stub::sink("memory", always(Answer::ok()), &log).await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let drain = stub::drain(queue, memory.port, wiki.port, config).await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(drain.run(stopped));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let claims = seen.lock().unwrap().claims.len();
    assert_eq!(
        claims, 3,
        "two full claims, then the third finds nothing and sleeps"
    );
    assert_eq!(
        seen.lock().unwrap().claims[0].limit,
        1,
        "limit = drain.batch"
    );
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("a stopped drain ends during its poll sleep")
        .unwrap();
}

#[tokio::test]
async fn the_sink_call_carries_the_job_unchanged() {
    let sent = job("yadgar:write-job:j1", MEMORY, 4);
    let (_, memory, _) = one_pass(vec![sent.clone()], always(Answer::ok())).await;
    let request = memory.seen.lock().unwrap().requests[0].clone();
    assert_eq!(request.scope, sent.scope);
    assert_eq!(request.idempotency, sent.idempotency);
    assert_eq!(request.job_id, sent.id);
    assert_eq!(request.target, sent.target);
    assert_eq!(request.payload, sent.payload);
    assert_eq!(request.seal, sent.seal);
}

#[tokio::test]
async fn a_refused_connection_retries_with_a_fixed_detail() {
    let log = new_log();
    let (queue, seen) = stub::queue(vec![vec![job("j1", MEMORY, 1)]], &log).await;
    let wiki = stub::sink("wiki", always(Answer::ok()), &log).await;
    let closed = stub::closed_port();
    let mut drain = stub::drain(queue, closed, wiki.port, stub::config()).await;
    drain.pass().await.unwrap();
    let outcome = seen.lock().unwrap().outcomes()[0].clone();
    assert_eq!(outcome.kind, SettleKind::Retry as i32);
    assert!(outcome.detail.starts_with(&outcome.reason), "{outcome:?}");
    assert!(!outcome.detail.contains("127.0.0.1"), "{}", outcome.detail);
    assert!(
        !outcome.detail.contains(&closed.to_string()),
        "{}",
        outcome.detail
    );
    assert!(!outcome.detail.contains("os error"), "{}", outcome.detail);
}

#[tokio::test]
async fn a_failed_claim_is_an_error_and_settles_nothing() {
    let log = new_log();
    let memory = stub::sink("memory", always(Answer::ok()), &log).await;
    let mut drain = stub::drain(
        stub::closed_port(),
        memory.port,
        memory.port,
        stub::config(),
    )
    .await;
    let status: Status = drain.pass().await.expect_err("nothing answers the claim");
    assert_eq!(status.code(), Code::Unavailable);
}

#[test]
fn the_gate_is_one_function_that_passes_in_slice_one() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let gate = std::fs::read_to_string(root.join("gate.rs")).unwrap();
    let body = gate
        .split("pub fn check(")
        .nth(1)
        .expect("src/gate.rs defines `pub fn check(`");
    let body = &body[..body.find("\n}\n").expect("check's body ends")];
    assert!(
        body.contains("Ok(Verdict::Pass)"),
        "slice 1 returns Pass: {body}"
    );
    assert!(gate.contains("D41"), "the seam cites D41");
    assert_eq!(gate.matches("pub fn check(").count(), 1);

    let mut call_sites = 0;
    for entry in std::fs::read_dir(&root).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "rs") {
            call_sites += std::fs::read_to_string(&path)
                .unwrap()
                .matches("gate::check")
                .count();
        }
    }
    assert_eq!(
        call_sites, 1,
        "the drain names `gate::check` in exactly one place"
    );

    let job = job("j1", MEMORY, 1);
    assert_eq!(yadgar_write::gate::check(&job).unwrap(), Verdict::Pass);
}

#[tokio::test]
async fn a_claim_holding_a_job_at_the_payload_bound_is_decoded_and_applied() {
    // #1241 item 2: one job at the 4,194,304-byte payload bound makes a claim
    // answer above tonic's default 4 MiB decode limit.
    let mut big = job("j1", MEMORY, 1);
    big.payload = vec![7; yadgar_write::drain::PAYLOAD_MAX_BYTES];
    let (seen, memory, _) = one_pass(vec![big], always(Answer::ok())).await;
    assert_eq!(
        seen.lock().unwrap().outcomes()[0].kind,
        SettleKind::Applied as i32
    );
    let sent = memory.seen.lock().unwrap().requests[0].payload.len();
    assert_eq!(sent, yadgar_write::drain::PAYLOAD_MAX_BYTES);
}

#[test]
fn the_claim_decode_limit_covers_a_full_batch_at_the_payload_bound() {
    use yadgar_write::drain::{claim_decode_limit, JOB_ENVELOPE_BYTES, PAYLOAD_MAX_BYTES};
    assert_eq!(
        claim_decode_limit(1),
        PAYLOAD_MAX_BYTES + 2 * JOB_ENVELOPE_BYTES
    );
    assert_eq!(claim_decode_limit(20), 20 * (4_194_304 + 65_536) + 65_536);
    assert!(
        claim_decode_limit(1) > 4 * 1024 * 1024,
        "above tonic's default"
    );
}

/// A disabled wiki sink (`SINKS_WIKI_ENABLED=false`, yaadgaar 1546) is not a
/// silent drop: a `WIKI_CREATE` claimed with no wiki sink settles `RETRY`
/// `UNIMPLEMENTED` and adds 1 to `yadgar_write_misconfigured_total`, while a
/// `MEMORY_CREATE` in the same pass is still applied.
#[test]
fn a_wiki_create_with_the_wiki_sink_disabled_retries_loud_and_memory_still_applies() {
    let mut counted = 0;
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let outcomes = metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let log = new_log();
                let jobs = vec![job("w1", WriteTarget::WikiCreate, 1), job("m1", MEMORY, 1)];
                let (queue, seen) = stub::queue(vec![jobs], &log).await;
                let memory = stub::sink("memory", always(Answer::ok()), &log).await;
                let mut drain = stub::drain_without_wiki(queue, memory.port, stub::config()).await;
                drain.pass().await.expect("the claim is answered");
                let outcomes = seen.lock().unwrap().outcomes();
                outcomes
            })
    });
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        if key.key().name() == MISCONFIGURED {
            if let DebugValue::Counter(n) = value {
                counted = n;
            }
        }
    }
    assert_eq!(outcomes.len(), 2, "{outcomes:?}");
    assert_eq!(outcomes[0].job_id, "w1");
    assert_eq!(outcomes[0].kind, SettleKind::Retry as i32, "{outcomes:?}");
    assert_eq!(outcomes[0].reason, "UNIMPLEMENTED");
    assert_eq!(outcomes[1].job_id, "m1");
    assert_eq!(outcomes[1].kind, SettleKind::Applied as i32);
    assert_eq!(counted, 1, "the misconfigured counter");
}
