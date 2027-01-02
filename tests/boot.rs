//! The binary's boot: every drain and sink knob is required, and the listener
//! serves no gRPC service (plan § QU6: "`write` has no store, no broker and no
//! public RPC. It serves health only").

mod support;

use support::{cleartext_env, mountinfo, run_to_exit, Booted};
use tonic::Code;
use yadgar_write::pb::yadgar::queueapi::v1::queue_service_client::QueueServiceClient;
use yadgar_write::pb::yadgar::queueapi::v1::write_sink_service_client::WriteSinkServiceClient;
use yadgar_write::pb::yadgar::queueapi::v1::{ApplyQueuedWriteRequest, ClaimWritesRequest};

/// Every knob the stage names, and the two it implies (the queue's port and
/// its request timeout).
const REQUIRED: [&str; 16] = [
    "QUEUE_HOST",
    "QUEUE_PORT",
    "QUEUE_REQUEST_TIMEOUT_SECONDS",
    "DRAIN_POLL_MILLISECONDS",
    "DRAIN_BATCH",
    "DRAIN_LEASE_SECONDS",
    "DRAIN_MAX_ATTEMPTS",
    "DRAIN_BACKOFF_BASE_SECONDS",
    "DRAIN_BACKOFF_MAX_SECONDS",
    "SINKS_MEMORY_HOST",
    "SINKS_MEMORY_PORT",
    "SINKS_MEMORY_REQUEST_TIMEOUT_SECONDS",
    "SINKS_WIKI_ENABLED",
    "SINKS_WIKI_HOST",
    "SINKS_WIKI_PORT",
    "SINKS_WIKI_REQUEST_TIMEOUT_SECONDS",
];

fn refusal_line(vars: &[(&str, &str)], what: &str) -> String {
    let (status, output) = run_to_exit(vars);
    assert!(!status.success(), "{what}: the boot must refuse");
    output
        .lines()
        .rfind(|l| l.starts_with("Error: "))
        .unwrap_or_else(|| panic!("{what}: no `Error: ` line in {output}"))
        .to_string()
}

#[test]
fn each_drain_and_sink_variable_unset_refuses_the_boot_naming_it() {
    for key in REQUIRED {
        let mut vars = cleartext_env();
        let before = vars.len();
        vars.retain(|(k, _)| *k != key);
        assert_eq!(vars.len(), before - 1, "{key} is in the rig's environment");
        let line = refusal_line(&vars, key);
        assert!(
            line.contains(key),
            "{key} unset: the refusal names it: {line}"
        );
    }
}

#[test]
fn each_out_of_range_drain_value_refuses_the_boot_naming_it() {
    let cases = [
        ("DRAIN_BATCH", "0"),
        ("DRAIN_BATCH", "101"),
        ("DRAIN_LEASE_SECONDS", "301"),
        ("DRAIN_MAX_ATTEMPTS", "51"),
        ("DRAIN_POLL_MILLISECONDS", "0"),
        ("DRAIN_BACKOFF_BASE_SECONDS", "0"),
        ("DRAIN_BACKOFF_MAX_SECONDS", "3601"),
        ("DRAIN_BACKOFF_BASE_SECONDS", "x"),
        ("SINKS_MEMORY_PORT", "70000"),
        ("SINKS_WIKI_REQUEST_TIMEOUT_SECONDS", "13"),
    ];
    for (key, value) in cases {
        let mut vars = cleartext_env();
        vars.retain(|(k, _)| *k != key);
        vars.push((key, value));
        let line = refusal_line(&vars, &format!("{key}={value}"));
        assert!(
            line.contains(key),
            "{key}={value}: the refusal names it: {line}"
        );
    }
}

#[test]
fn a_backoff_base_above_its_maximum_refuses_the_boot() {
    let mut vars = cleartext_env();
    vars.retain(|(k, _)| *k != "DRAIN_BACKOFF_BASE_SECONDS");
    vars.push(("DRAIN_BACKOFF_BASE_SECONDS", "3600"));
    vars.retain(|(k, _)| *k != "DRAIN_BACKOFF_MAX_SECONDS");
    vars.push(("DRAIN_BACKOFF_MAX_SECONDS", "60"));
    let line = refusal_line(&vars, "base above max");
    assert!(line.contains("DRAIN_BACKOFF_BASE_SECONDS"), "{line}");
    assert!(line.contains("DRAIN_BACKOFF_MAX_SECONDS"), "{line}");
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[tokio::test]
async fn the_booted_binary_serves_no_queue_or_sink_rpc() {
    let listen = format!("127.0.0.1:{}", free_port());
    let mut vars = cleartext_env();
    vars.retain(|(k, _)| *k != "LISTEN");
    vars.push(("LISTEN", &listen));
    let mut booted = Booted::start(&vars);
    booted.wait_until_listening();

    let endpoint = format!("http://{listen}");
    let mut queue = QueueServiceClient::connect(endpoint.clone()).await.unwrap();
    let claim = queue
        .claim_writes(ClaimWritesRequest {
            limit: 1,
            lease_seconds: 1,
            max_attempts: 1,
        })
        .await
        .expect_err("write serves no QueueService");
    assert_eq!(claim.code(), Code::Unimplemented, "{claim:?}");

    let mut sink = WriteSinkServiceClient::connect(endpoint).await.unwrap();
    let apply = sink
        .apply_queued_write(ApplyQueuedWriteRequest::default())
        .await
        .expect_err("write serves no WriteSinkService");
    assert_eq!(apply.code(), Code::Unimplemented, "{apply:?}");
    booted.terminate();
}

/// THE LINE MEANS THE PORT IS BOUND. `write listening` used to be logged before
/// the server task was spawned, so a client that connected the moment it read
/// the line could get `ConnectionRefused`. The race is narrow, so one boot
/// proves little: boot repeatedly and connect with NO retry each time.
#[test]
fn the_listening_line_is_never_logged_before_the_port_accepts_a_connection() {
    for round in 0..25 {
        let listen = format!("127.0.0.1:{}", free_port());
        let mut vars = cleartext_env();
        vars.retain(|(k, _)| *k != "LISTEN");
        vars.push(("LISTEN", &listen));
        let mut booted = Booted::start(&vars);
        booted.wait_until_listening();
        let connected = std::net::TcpStream::connect(&listen);
        booted.terminate();
        connected.unwrap_or_else(|e| {
            panic!("round {round}: the line was logged but {listen} refused: {e}")
        });
    }
}

fn with(
    vars: &[(&'static str, &'static str)],
    set: &[(&'static str, &'static str)],
) -> Vec<(&'static str, &'static str)> {
    let mut out: Vec<_> = vars
        .iter()
        .copied()
        .filter(|(k, _)| !set.iter().any(|(s, _)| s == k))
        .collect();
    out.extend_from_slice(set);
    out
}

/// THE LEASE MUST OUTLIVE THE WORST CALL (yaadgaar #1260). The drain sends a
/// job until half the lease has passed (`drain::pass_until`), so the last
/// send starts at `lease / 2`. It can then wait one sink timeout, and its
/// settle one queue timeout. `lease / 2 + sink + queue >= lease` lets another
/// replica reclaim a job its owner is still settling.
#[test]
fn a_lease_no_longer_than_half_a_lease_plus_both_timeouts_refuses_the_boot() {
    // sink 14 + queue 14 = 28: the boundary lease is 56 (28 + 28 = 56).
    let vars = with(&cleartext_env(), &[("DRAIN_LEASE_SECONDS", "56")]);
    let line = refusal_line(&vars, "lease at the boundary");
    for named in [
        "DRAIN_LEASE_SECONDS",
        "SINKS_MEMORY_REQUEST_TIMEOUT_SECONDS",
        "QUEUE_REQUEST_TIMEOUT_SECONDS",
    ] {
        assert!(line.contains(named), "{named} is named: {line}");
    }
    assert!(line.contains("56") && line.contains("14"), "{line}");
    // Well under the boundary refuses too.
    let vars = with(&cleartext_env(), &[("DRAIN_LEASE_SECONDS", "20")]);
    refusal_line(&vars, "a 20 s lease");
}

#[test]
fn the_largest_sink_timeout_sets_the_lease_bound() {
    // wiki 20 + queue 14 = 34: the boundary lease is 68.
    let base = with(
        &cleartext_env(),
        &[("SINKS_WIKI_REQUEST_TIMEOUT_SECONDS", "20")],
    );
    let vars = with(&base, &[("DRAIN_LEASE_SECONDS", "68")]);
    let line = refusal_line(&vars, "lease at the boundary of the larger sink");
    assert!(
        line.contains("SINKS_WIKI_REQUEST_TIMEOUT_SECONDS"),
        "{line}"
    );
    let vars = with(&base, &[("DRAIN_LEASE_SECONDS", "69")]);
    let mut booted = Booted::start(&vars);
    booted.wait_until_listening();
    booted.terminate();
}

#[test]
fn a_lease_one_second_over_the_boundary_boots() {
    let vars = with(&cleartext_env(), &[("DRAIN_LEASE_SECONDS", "57")]);
    let mut booted = Booted::start(&vars);
    booted.wait_until_listening();
    booted.terminate();
}

#[test]
fn the_shipped_defaults_boot() {
    let mut booted = Booted::start(&cleartext_env());
    booted.wait_until_listening();
    booted.terminate();
}

/// THE EXIT OF A BOOT MUST NOT WAIT ON THE HOST'S DISK (yaadgaar 1556, found in
/// recall by 1549). The overlay the rig mounts over `/etc` is flushed to its
/// upper layer's filesystem when the namespace dies, unless it is `volatile`.
/// On a busy CI runner that flush outlasted `BOOT_DEADLINE` and refusing boots
/// failed after printing their `Error: ` line. The flush has no deterministic
/// trigger here, so this holds the mount option that removes it.
#[test]
fn the_rigs_overlay_is_volatile_so_its_teardown_does_not_flush_the_host_disk() {
    let table = mountinfo();
    // The host may itself be an overlay (a container runner): take the mount
    // on `/etc`, the fifth field, which is the rig's.
    let line = table
        .lines()
        .rfind(|l| l.split(' ').nth(4) == Some("/etc") && l.contains(" - overlay overlay "))
        .unwrap_or_else(|| panic!("no overlay mount on /etc in:\n{table}"));
    // Older kernels show the flag as `volatile`, newer ones as `fsync=volatile`.
    let super_options = line.rsplit(" - overlay overlay ").next().unwrap();
    assert!(
        super_options
            .split(',')
            .any(|o| o == "volatile" || o == "fsync=volatile"),
        "the overlay must be mounted `volatile`: {super_options}"
    );
}
