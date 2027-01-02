//! The drain's and the sinks' knobs (plan "Behaviour (`write`)" and "Request
//! bounds"), read from the environment the chart renders.
//!
//! **Every knob is required, with no compiled-in default (ADR-0569).** An
//! absent or empty value refuses the boot and names the variable. A value
//! outside the range the proto bounds (`ClaimWritesRequest`,
//! `WriteOutcome.retry_after_seconds`) refuses the boot too: `queue-db` would
//! refuse every claim or settle carrying it, so a drain that booted with it
//! would drain nothing.

use std::time::Duration;

use crate::classify::Backoff;

/// `drain.*`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DrainConfig {
    /// `drain.pollMilliseconds`: the sleep after a pass that claimed fewer
    /// than `batch` jobs.
    pub poll: Duration,
    /// `drain.batch`: `ClaimWritesRequest.limit`, 1..=100.
    pub batch: u32,
    /// `drain.leaseSeconds`: `ClaimWritesRequest.lease_seconds`, 1..=300.
    pub lease_seconds: u32,
    /// `drain.maxAttempts`: `max_attempts` on every claim and settle, 1..=50.
    pub max_attempts: u32,
    /// `drain.backoffBaseSeconds` and `drain.backoffMaxSeconds`, each
    /// 1..=3600 (`retry_after_seconds`), base at most max.
    pub backoff: Backoff,
}

/// `sinks.<sink>.*`: one entry of the closed sink map.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinkConfig {
    pub host: String,
    pub port: u16,
    /// `sinks.<sink>.requestTimeoutSeconds`, bounded 14..=59 by `yadgar_dial`.
    pub request_timeout: Duration,
}

/// The closed sink map: `memory` applies `MEMORY_CREATE`, `wiki` applies
/// `WIKI_CREATE`. `graph` comes with QU15.
///
/// `wiki` is `None` when `SINKS_WIKI_ENABLED` is `false` (`sinks.wiki.enabled`,
/// yaadgaar 1546): an estate with no `wiki` Service yet must not dial one,
/// because `yadgar_dial` logs an ERROR on every refresh tick for a host that
/// has never resolved. A `WIKI_CREATE` job then has no sink and settles
/// `RETRY` `UNIMPLEMENTED`, counted in `yadgar_write_misconfigured_total`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinksConfig {
    pub memory: SinkConfig,
    pub wiki: Option<SinkConfig>,
}

/// The value of `key`, or a refusal naming it.
pub fn required(lookup: &impl Fn(&str) -> Option<String>, key: &str) -> Result<String, String> {
    match lookup(key) {
        Some(value) if !value.trim().is_empty() => Ok(value.trim().to_string()),
        Some(_) => Err(format!(
            "{key} is set but EMPTY. It has no compiled-in default (ADR-0569), so there is \
             nothing to fall back to. The chart renders it."
        )),
        None => Err(format!(
            "{key} is NOT SET. It has no compiled-in default (ADR-0569): this process reads \
             it from the environment alone and refuses to start rather than invent a value. \
             The chart renders it."
        )),
    }
}

/// A whole number in `min..=max`, or a refusal naming `key` and the range.
fn number(
    lookup: &impl Fn(&str) -> Option<String>,
    key: &str,
    min: u64,
    max: u64,
) -> Result<u64, String> {
    let raw = required(lookup, key)?;
    match raw.parse::<u64>() {
        Ok(value) if (min..=max).contains(&value) => Ok(value),
        _ => Err(format!(
            "{key} must be a whole number from {min} to {max} and is {raw:?}"
        )),
    }
}

impl DrainConfig {
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let poll = number(&lookup, "DRAIN_POLL_MILLISECONDS", 1, 3_600_000)?;
        let batch = number(&lookup, "DRAIN_BATCH", 1, 100)?;
        let lease_seconds = number(&lookup, "DRAIN_LEASE_SECONDS", 1, 300)?;
        let max_attempts = number(&lookup, "DRAIN_MAX_ATTEMPTS", 1, 50)?;
        let base = number(&lookup, "DRAIN_BACKOFF_BASE_SECONDS", 1, 3600)?;
        let max = number(&lookup, "DRAIN_BACKOFF_MAX_SECONDS", 1, 3600)?;
        if base > max {
            return Err(format!(
                "DRAIN_BACKOFF_BASE_SECONDS ({base}) is above DRAIN_BACKOFF_MAX_SECONDS \
                 ({max}): the first retry would wait longer than any retry may"
            ));
        }
        Ok(Self {
            poll: Duration::from_millis(poll),
            batch: batch as u32,
            lease_seconds: lease_seconds as u32,
            max_attempts: max_attempts as u32,
            backoff: Backoff {
                base_seconds: base as u32,
                max_seconds: max as u32,
            },
        })
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Refuse a lease the worst call can outlive (yaadgaar #1260).
    ///
    /// `drain::pass_until` sends a job while less than half the lease has
    /// passed, so the last send starts at `lease / 2`. That job can wait one
    /// sink timeout, and its settle one queue timeout. When
    /// `lease / 2 + sink + queue >= lease`, another replica can reclaim the
    /// job as a suspect while its owner still works on it. The largest sink
    /// timeout is the bound, as any sink can take the last send.
    pub fn check_lease(&self, sinks: &SinksConfig, queue_timeout: Duration) -> Result<(), String> {
        let (sink_key, sink) = match &sinks.wiki {
            Some(wiki) if wiki.request_timeout > sinks.memory.request_timeout => {
                ("SINKS_WIKI_REQUEST_TIMEOUT_SECONDS", wiki.request_timeout)
            }
            _ => (
                "SINKS_MEMORY_REQUEST_TIMEOUT_SECONDS",
                sinks.memory.request_timeout,
            ),
        };
        let lease = Duration::from_secs(u64::from(self.lease_seconds));
        let worst = lease / 2 + sink + queue_timeout;
        if worst >= lease {
            return Err(format!(
                "DRAIN_LEASE_SECONDS ({}) is too short: half of it, plus \
                 {sink_key} ({}) and QUEUE_REQUEST_TIMEOUT_SECONDS ({}), is {:.1} s, not below \
                 the lease. The last job sent at half the lease could still be in flight when \
                 another replica reclaims it. Raise drain.leaseSeconds, or lower \
                 sinks.<sink>.requestTimeoutSeconds or queue.requestTimeoutSeconds",
                self.lease_seconds,
                sink.as_secs(),
                queue_timeout.as_secs(),
                worst.as_secs_f64(),
            ));
        }
        Ok(())
    }
}

impl SinkConfig {
    /// `prefix` is `SINKS_MEMORY` or `SINKS_WIKI`; `chart_key` the chart path
    /// a refused timeout names.
    pub fn from_lookup(
        lookup: impl Fn(&str) -> Option<String>,
        prefix: &str,
        chart_key: &str,
    ) -> Result<Self, String> {
        let host = required(&lookup, &format!("{prefix}_HOST"))?;
        let port_key = format!("{prefix}_PORT");
        let port = number(&lookup, &port_key, 1, 65535)? as u16;
        let request_timeout = yadgar_dial::request_timeout_from_lookup(
            &lookup,
            &format!("{prefix}_REQUEST_TIMEOUT_SECONDS"),
            chart_key,
        )
        .map_err(|e| e.to_string())?;
        Ok(Self {
            host,
            port,
            request_timeout,
        })
    }
}

impl SinksConfig {
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        Ok(Self {
            memory: SinkConfig::from_lookup(
                &lookup,
                "SINKS_MEMORY",
                "sinks.memory.requestTimeoutSeconds",
            )?,
            wiki: match required(&lookup, "SINKS_WIKI_ENABLED")?.as_str() {
                "true" => Some(SinkConfig::from_lookup(
                    &lookup,
                    "SINKS_WIKI",
                    "sinks.wiki.requestTimeoutSeconds",
                )?),
                // Its dial knobs are not read: none of them may be required of
                // an estate that has no wiki.
                "false" => None,
                other => {
                    return Err(format!(
                        "SINKS_WIKI_ENABLED must be exactly `true` or `false` and is {other:?}. \
                         The chart renders it from sinks.wiki.enabled"
                    ))
                }
            },
        })
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }
}
