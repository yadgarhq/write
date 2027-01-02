//! The wiki sink is a switch, not a hard dependency (yaadgaar 1546).
//!
//! `yadgar_dial` logs an ERROR on every refresh tick while a host has NEVER
//! resolved, and that line is dial's, so `write` cannot quiet it. An estate
//! with no `wiki` Service yet (wiki P8) therefore has to not dial it at all.
//! `SINKS_WIKI_ENABLED` says so, required with no compiled-in default
//! (ADR-0569): `false` leaves `SINKS_WIKI_HOST`, `_PORT` and
//! `_REQUEST_TIMEOUT_SECONDS` unread and the sink absent from the map.

use std::collections::HashMap;
use std::time::Duration;

use yadgar_write::config::{DrainConfig, SinksConfig};

fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    move |key| map.get(key).cloned()
}

const MEMORY: [(&str, &str); 3] = [
    ("SINKS_MEMORY_HOST", "memory"),
    ("SINKS_MEMORY_PORT", "50052"),
    ("SINKS_MEMORY_REQUEST_TIMEOUT_SECONDS", "14"),
];
const WIKI: [(&str, &str); 3] = [
    ("SINKS_WIKI_HOST", "wiki"),
    ("SINKS_WIKI_PORT", "50052"),
    ("SINKS_WIKI_REQUEST_TIMEOUT_SECONDS", "20"),
];

fn env(enabled: Option<&str>, wiki: bool) -> Vec<(&'static str, &'static str)> {
    let mut vars: Vec<(&str, &str)> = MEMORY.to_vec();
    if let Some(value) = enabled {
        vars.push((
            "SINKS_WIKI_ENABLED",
            Box::leak(value.to_string().into_boxed_str()),
        ));
    }
    if wiki {
        vars.extend_from_slice(&WIKI);
    }
    vars
}

#[test]
fn a_disabled_wiki_sink_is_absent_and_its_dial_knobs_are_not_read() {
    let config = SinksConfig::from_lookup(lookup(&env(Some("false"), false))).unwrap();
    assert!(config.wiki.is_none(), "{config:?}");
    assert_eq!(config.memory.host, "memory");
}

#[test]
fn a_disabled_wiki_sink_ignores_dial_knobs_that_are_set() {
    let config = SinksConfig::from_lookup(lookup(&env(Some("false"), true))).unwrap();
    assert!(config.wiki.is_none(), "{config:?}");
}

#[test]
fn an_enabled_wiki_sink_is_read_as_before() {
    let config = SinksConfig::from_lookup(lookup(&env(Some("true"), true))).unwrap();
    let wiki = config.wiki.expect("enabled");
    assert_eq!(wiki.host, "wiki");
    assert_eq!(wiki.request_timeout, Duration::from_secs(20));
}

#[test]
fn an_enabled_wiki_sink_still_requires_its_host() {
    let err = SinksConfig::from_lookup(lookup(&env(Some("true"), false))).unwrap_err();
    assert!(err.contains("SINKS_WIKI_HOST"), "{err}");
}

#[test]
fn the_switch_has_no_default_and_accepts_only_true_or_false() {
    let err = SinksConfig::from_lookup(lookup(&env(None, true))).unwrap_err();
    assert!(err.contains("SINKS_WIKI_ENABLED"), "{err}");
    for bad in ["", "1", "yes", "TRUE", "False"] {
        let err = SinksConfig::from_lookup(lookup(&env(Some(bad), true))).unwrap_err();
        assert!(err.contains("SINKS_WIKI_ENABLED"), "{bad:?}: {err}");
    }
}

#[test]
fn the_lease_bound_ignores_an_absent_wiki_sink() {
    let drain = DrainConfig::from_lookup(lookup(&[
        ("DRAIN_POLL_MILLISECONDS", "500"),
        ("DRAIN_BATCH", "20"),
        ("DRAIN_LEASE_SECONDS", "57"),
        ("DRAIN_MAX_ATTEMPTS", "20"),
        ("DRAIN_BACKOFF_BASE_SECONDS", "30"),
        ("DRAIN_BACKOFF_MAX_SECONDS", "3600"),
    ]))
    .unwrap();
    let queue = Duration::from_secs(14);
    // memory 14 + queue 14 + 57/2 < 57, so memory alone passes.
    let off = SinksConfig::from_lookup(lookup(&env(Some("false"), false))).unwrap();
    drain.check_lease(&off, queue).unwrap();
    // A 40 s wiki timeout would not, and only when the sink exists.
    let mut vars = env(Some("true"), true);
    vars.retain(|(k, _)| *k != "SINKS_WIKI_REQUEST_TIMEOUT_SECONDS");
    vars.push(("SINKS_WIKI_REQUEST_TIMEOUT_SECONDS", "40"));
    let on = SinksConfig::from_lookup(lookup(&vars)).unwrap();
    let err = drain.check_lease(&on, queue).unwrap_err();
    assert!(err.contains("SINKS_WIKI_REQUEST_TIMEOUT_SECONDS"), "{err}");
}
