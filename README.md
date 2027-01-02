# write

`write` drains the queued writes in `queue-db` (stage QU6 of
[`plans/the-queue-module.md`](https://github.com/yadgarhq/docs/blob/main/plans/the-queue-module.md),
ADR-1701 QQ2). Each replica runs one loop: it claims jobs from `queue`
(`ClaimWrites`), passes each through the gate seam, sends it to the sink module
its target names (`WriteSinkService.ApplyQueuedWrite`), classifies the answer by
gRPC code, and settles that one outcome back to `queue` (`SettleWrites`) before
the next job's sink call starts (ADR-1703 QQ12).

It has no store, no broker and no public RPC. The listener mounts no service:
it exists for the readiness probe, a `tcpSocket` on the gRPC port, and answers
every RPC `UNIMPLEMENTED`.

Decisions in [`yadgarhq/docs`](https://github.com/yadgarhq/docs): D4 (no store
in a logic service), D23 (client-side balancing), D41 (the gate seam), D70 (how
the protos get here), ADR-1701 to ADR-1704 and D95 (the queue).

## The drain

| step     | what `write` does                                                                                                                                                                                                                                                                                                          |
| -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| claim    | `ClaimWrites(drain.batch, drain.leaseSeconds, drain.maxAttempts)`. A pass that claimed `drain.batch` jobs starts the next at once; any other pass sleeps `drain.pollMilliseconds`.                                                                                                                                         |
| gate     | `gate::check(&job)`, one function (D41). In slice 1 it returns `Pass`. A `Refuse` settles `REFUSED`; a gate error settles `RETRY`, never `Pass`.                                                                                                                                                                           |
| apply    | `MEMORY_CREATE` goes to `sinks.memory`, `WIKI_CREATE` to `sinks.wiki`, each call bounded by its `requestTimeoutSeconds`. The call carries the job's `Scope`, key, id, target, payload and seal unchanged. A target with no sink (`GRAPH_INDEX`, `GRAPH_FORGET` before QU15) settles `RETRY` and counts a misconfiguration. |
| classify | by code, never by text (the table below).                                                                                                                                                                                                                                                                                  |
| settle   | one `SettleWrites` per outcome, carrying `max_attempts` = `drain.maxAttempts`. Once half the lease has passed, the unsent jobs settle `DEFERRED` with a 1 s retry, one call each.                                                                                                                                          |

| sink answer                                                                                           | settle                                                                         |
| ----------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `OK`                                                                                                  | `APPLIED`                                                                      |
| `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `NOT_FOUND`, `ALREADY_EXISTS`, `OUT_OF_RANGE`              | `REFUSED`, with the code name, the message and any `yadgar-target-urn` trailer |
| `UNAVAILABLE`                                                                                         | `RETRY`; the rest of that target's jobs in the pass `DEFERRED`, unsent         |
| `DEADLINE_EXCEEDED`, `ABORTED`, `RESOURCE_EXHAUSTED`, `INTERNAL`, `UNKNOWN`, `CANCELLED`, `DATA_LOSS` | `RETRY`                                                                        |
| `UNIMPLEMENTED`, `PERMISSION_DENIED`, `UNAUTHENTICATED`                                               | `RETRY`, and `yadgar_write_misconfigured_total` rises by 1                     |

`RETRY` waits `min(drain.backoffBaseSeconds * 2^(attempts - 1),
drain.backoffMaxSeconds)`; `queue-db` turns a `RETRY` at `max_attempts` into a
`GAVE_UP` notice. A status with an error source (a connect, hyper or h2
failure) becomes its code and a fixed text, so a notice never carries the
sink's address or the OS error. No log line carries a job's payload, `Scope`,
key or a sink's message (#1247).

**The claim decode limit** is `drain.batch` x (4 MiB + 64 KiB) + 64 KiB. One
job at the 4,194,304-byte payload bound is already above tonic's default 4 MiB,
so no batch size keeps a claim under it (#1241 item 2). The chart's schema caps
`drain.batch` at 45 so two full claims fit `resources.limits.memory` (384Mi) with
about 16 MiB for the process (yaadgaar 1260). The binary itself still accepts 1-100.
Raise `resources.limits.memory` to at least `2 x batch x 4.0625 MiB + 16 MiB`
before raising the cap.

**Scaling** (ADR-1702 QQ7): with `autoscaling.keda.enabled` true (the default)
the chart renders a KEDA `ScaledObject` on
`max(yadgar_queue_oldest_ready_age_seconds)` and no HPA. With it false it
renders a plain `autoscaling/v2` HPA holding `autoscaling.minReplicas`.
`chart/ci/api-versions.txt` declares `keda.sh/v1alpha1` for the offline renders
(ADR-0806).

## It holds no store, and that absence is the design

There is no `sqlx` and no `yadgar-store` in this crate's dependency tree. `write`
reaches `queue-db` only through `queue`, and each record only through the module
that owns it (D4, ADR-1701 QQ2).

`proto-contract-design.md` keeps a per-repo check that the binary has no store
SDK in its dependency tree, for exactly this reason.

## Client-side balancing, and the part that gets forgotten

gRPC holds **one** long-lived HTTP/2 connection. A normal Service balances at
connection time, so a client would open one connection, get one pod, and send
everything there for the life of the process — the other replicas idle while
looking healthy, and D68's autoscaler responding to the latency by adding more
pods that also receive nothing.

So `queue`'s Service is **headless**: DNS returns every pod address and this
service balances across them itself.

**Re-resolution is the half that must not be forgotten**, and it is wired up: a
background task re-resolves every 5s and applies the difference to the channel's
endpoint set. Resolving once at startup would pin the client to whichever pods
existed then — new replicas getting no traffic, and a rolling update leaving it
talking to addresses that no longer exist.

Two things the loop deliberately does not do:

- **It never acts on an empty resolution.** A headless Service briefly returns
  nothing during some rollouts, and removing every endpoint on that basis is a
  self-inflicted outage from a transient DNS answer.
- **It never tears down a working channel because DNS failed.** A blip is not a
  reason to stop using endpoints that currently work.

**The balancing itself is no longer in this repository.** It began here as
`src/balance.rs`; the gateway needed the identical logic, and anything every
service needs is implemented once — so it lives in the
[`yadgar-dial`](https://github.com/yadgarhq/dial) crate, pinned by revision in
`Cargo.toml`. What remains here is `src/upstream.rs`: this service's decision
about which transport to reach `queue` over, handed to `yadgar_dial::connect`
or `yadgar_dial::connect_tls`.

## It does not wait for `queue` to be ready

Deliberately — and this heading was **false until `yadgar-dial` v0.2.0**, which
is worth writing down rather than quietly correcting. The twin gates its own boot
— probe, migrate, then listen (D69) — so a `-db` that is not ready has no
endpoint behind the headless Service; `yadgar_dial::connect` returned
`BalanceError::Dns` for that — CoreDNS answers NXDOMAIN for a headless Service
with no ready endpoint, and the resolver's error was propagated before the
empty-answer branch was ever reached — and `main` propagated it with `?`. This service therefore
DID wait for `queue`, by exiting. ADR-0532 made the boot dial lazy: the name is
seeded into the balancer and dialled until an address answers, so `connect`
returns a channel and the failure moves to the request.

Blocking this service's startup on the twin would turn one module's slow
migration into a cascading outage, and under D68 a pod stuck in startup is one
the autoscaler cannot help. A request that cannot reach the store fails with
`UNAVAILABLE`, which is recoverable; refusing to start is not.

That last sentence is a CONTRACT rather than a description, and `passthrough` in
`src/service.rs` is where it is kept: a `-db` answering `UNAVAILABLE` reaches the
caller as `UNAVAILABLE`, and one answering `DEADLINE_EXCEEDED` reaches it as
`DEADLINE_EXCEEDED`: each code passes through as itself. It used to be folded
into `INTERNAL`, which made the one recoverable storage failure
indistinguishable from a bug.

**What the contract costs now that it is real, said plainly.** The readiness
probe is a `tcpSocket` on the gRPC port, so this pod is Ready as soon as it is
listening — and with `queue` absent it is Ready and answers `UNAVAILABLE` to
every RPC it serves, because this service is a facade over its twin and holds no
state of its own. The probe is deliberately not changed to gate on the upstream,
and the reason is D69's own scope rather than a preference: D69's boot-failure
rule is about a capability of an engine the module OWNS, which is why the
sequence it names is probe, migrate, then listen and why `queue` is where that
sequence lives. This service owns no engine and has nothing to migrate, so the
only thing it could gate on is an RPC asking `queue` whether `queue` is up —
inference by proxy, which D69's first rule refuses by name. The discriminator
that generalises is whether a restart could change the outcome: a permanent gap
(an unusable CA bundle, a missing client certificate, a host that is not a URI
authority) still fails boot, and a transient absence dials lazily.

`yadgar-dial`'s re-resolution loop logs at ERROR on every tick while a host has
NEVER resolved, distinctly from the warning a blip gets. **That line reaches
`kubectl logs` and nothing else today** — `dial` exports no metric for the
never-resolved state, this chart ships no `PrometheusRule`, and nothing ships
logs off the node — so the signal exists and is not yet alertable. That is the
part of the crash loop this change genuinely removes.

## SIGTERM, not SIGINT

Kubernetes ends a pod by sending **SIGTERM**, then waits out
`terminationGracePeriodSeconds` before SIGKILL. It never sends SIGINT. So
`yadgar_lifecycle::shutdown` listens for both, and it installs the handlers when
it is CALLED rather than when the future is first polled — a signal arriving in that
window would otherwise take SIGTERM's default disposition and kill the process
mid-request.

D23 sets the blast radius. Each caller holds ONE long-lived HTTP/2 connection, so
what a skipped drain loses is not a slice of traffic but everything that
connection was carrying.

**The drain is bounded now, because something other than a signal can start
one.** `rotate` ends the serve itself, and nothing outside the process bounds a
drain the process began: `terminationGracePeriodSeconds` never runs for a
self-exit, and tokio keeps its signal handler installed after the rotation arm
wins the `select!`, so a later SIGTERM is swallowed and only SIGKILL is left.
`yadgar_lifecycle::DRAIN_BUDGET` is 25s against the default 30s grace period; on
expiry the process logs an error and ends anyway. Its clock starts when shutdown
is REQUESTED, and the crate's `tests/drain.rs` is the regression that keeps a
budget measuring the server's whole life from coming back.

## A renewed certificate arrives by restart, not by reload

The certificate this service presents is read ONCE, when the listener is built,
and the client certificate it presents to `queue` is read ONCE, inside the
dial. `tonic 0.14` cannot swap a running server's TLS configuration, and nothing
re-reads a dialled channel's identity. cert-manager renews 30 days before expiry
and kubelet refreshes the mounted files — the chart mounts those Secrets as
DIRECTORIES rather than with `subPath` precisely so it does — but nothing would
make the process read them again (ADR-0523).

So `rotate` hashes the files `main` opened, one digest per file, as each is read:
the serving certificate, its key, the CA bundle `queue` is verified against, and
the client certificate and key this service presents to `queue` (ADR-0516).
When one of them changes it logs which file, and the old and new leaf
fingerprint, waits out this pod's splay, drains, and returns. **A rotated
certificate is not an error, so the process exits 0.**

**The client certificate is the member of that set with the worst failure.**
ADR-0516 records that an expired CLIENT leaf STOPS a hop rather than weakening
it, so this service would keep serving and stop being able to reach its own
store. Both files are mounted as a directory and both are watched, in the same
change that mounted them.

**A hash, never a modification time.** Kubelet rotates a mounted Secret by
renaming a new `..data` symlink over the old one, so every path resolves to a new
inode with a fresh mtime on every resync, changed or not. An mtime check would
restart both replicas for nothing. `yadgar-lifecycle`'s `tests/rotation.rs`
performs that exact swap, including the case where the new generation holds
identical bytes.

**The splay is the only thing separating the replicas.** They see the refreshed
file inside the same kubelet sync window, and a PodDisruptionBudget constrains
eviction — it does not govern a process that exits on its own.

**And if the watcher dies you get the old behaviour, never worse.** An unreadable
file is not a changed one, and an empty watch set means no watch — which, unlike
`iam`, is exactly what a cleartext deployment of this service has.
`yadgar_tls_certificate_not_after_seconds` is the half that makes the failure
loud: one series per certificate this process loaded, told apart by a `kind`
label carrying `serving` or `client`.

**The watcher itself is `yadgar-lifecycle`'s now**, pinned by tag per ADR-0526.
`src/rotate.rs` was a near-byte-identical copy of `iam/src/rotate.rs`, with
`gateway` carrying a third, which is the state ADR-0523 asked to be ended before
it existed. What is left in this repository is `rotate::watch_set` — the one
expression naming what a `task` reads at boot — and the two `Material`
implementations that say which files its listener and its upstream each read.

**That function is the point of the lift, not the de-duplication.** The set used
to be two builder calls in `main.rs`, and no test here spawned the binary then: either
could be deleted and every test still passed. `main.rs` calls `watch_set` now and
`tests/assembly.rs` calls the same function, so that edit turns a test red.

## Installing

Install task from the published OCI chart: `helm install task oci://ghcr.io/yadgarhq/charts/task --version <version>`. The release pins that chart to the image digest.

A checkout of `chart/` renders `image.tag: latest`, a moving tag. Use a checkout for development only.

## Local development

```bash
make proto     # refresh the vendored protos from PROTO_VERSION (D70)
cargo test     # the rules; they need no engine and no -db
```

`protoc` must be on `PATH` — types are generated, never hand-written (D16).

## Configuration

| variable                                                                                                                                                                                     | required? — and what the chart renders                               |                                                                                                                                                                                                                                                                                                   |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `QUEUE_HOST` / `QUEUE_PORT`                                                                                                                                                                  | required — from `queue.host` / `queue.port`                          | the `queue` logic tier's Service                                                                                                                                                                                                                                                                  |
| `LISTEN`                                                                                                                                                                                     | required — `0.0.0.0:50052`, matching the chart's `containerPort`     | the gRPC address this service binds                                                                                                                                                                                                                                                               |
| `METRICS_LISTEN`                                                                                                                                                                             | required — `0.0.0.0:9090`                                            | the Prometheus endpoint (D67)                                                                                                                                                                                                                                                                     |
| `LISTEN_MAX_CONCURRENT_STREAMS`                                                                                                                                                              | required, no default — from `server.limits.maxConcurrentStreams`     | HTTP/2 streams per connection (ADR-1006); 1..=10000                                                                                                                                                                                                                                               |
| `LISTEN_KEEPALIVE_INTERVAL_SECS`                                                                                                                                                             | required, no default — from `server.limits.keepaliveIntervalSeconds` | idle-connection PING interval, seconds (ADR-1006); 2..=3600                                                                                                                                                                                                                                       |
| `LISTEN_KEEPALIVE_TIMEOUT_SECS`                                                                                                                                                              | required, no default — from `server.limits.keepaliveTimeoutSeconds`  | PING timeout, seconds (ADR-1006); 1..=600 and below the interval                                                                                                                                                                                                                                  |
| `LISTEN_MAX_HEADER_LIST_BYTES`                                                                                                                                                               | required, no default — from `server.limits.maxHeaderListBytes`       | largest HTTP/2 header list, bytes (ADR-1006); 1024..=1048576                                                                                                                                                                                                                                      |
| `LISTEN_MAX_CONNECTION_AGE_SECS`                                                                                                                                                             | required, no default — from `server.limits.maxConnectionAgeSeconds`  | how long a connection lives before the server sends GOAWAY, in seconds (ADR-1006); 1..=86400. Read by `yadgar-lifecycle` from v0.4.0 on; older releases ignore it                                                                                                                                 |
| `RUST_LOG`                                                                                                                                                                                   | the binary falls back to `info` (an argued ADR-0569 exception)       | a DEFAULT, not `from_default_env`'s silence                                                                                                                                                                                                                                                       |
| `LISTEN_TLS_ENABLED`                                                                                                                                                                         | required, no default (ADR-0845) — from `tls.enabled`                 | exactly `1` (TLS) or `0` (cleartext); absent or anything else refuses to boot                                                                                                                                                                                                                     |
| `LISTEN_TLS_CERT_FILE`                                                                                                                                                                       | unset                                                                | PEM certificate this service PRESENTS                                                                                                                                                                                                                                                             |
| `LISTEN_TLS_KEY_FILE`                                                                                                                                                                        | unset                                                                | its private key                                                                                                                                                                                                                                                                                   |
| `LISTEN_TLS_CLIENT_AUTH`                                                                                                                                                                     | required, no default (ADR-0854) — from `tls.clientAuth`              | exactly `off`, `optional` or `required`: whether a CALLER's certificate is verified. Absent or anything else refuses to boot; `optional`/`required` with `LISTEN_TLS_ENABLED=0` refuses too                                                                                                       |
| `LISTEN_TLS_CLIENT_CA_FILE`                                                                                                                                                                  | required by `optional`/`required` — from `tls.clientCaSecret`        | PEM bundle a caller's certificate is VERIFIED against; read at boot and watched (ADR-0523). Ignored, with a warning, under `off`                                                                                                                                                                  |
| `QUEUE_TLS_ENABLED`                                                                                                                                                                          | unset                                                                | exactly `1` to dial `queue` over TLS                                                                                                                                                                                                                                                              |
| `QUEUE_TLS_CA_FILE`                                                                                                                                                                          | unset                                                                | PEM bundle `queue` is VERIFIED against                                                                                                                                                                                                                                                            |
| `QUEUE_TLS_DOMAIN`                                                                                                                                                                           | unset                                                                | only when the certificate names something else                                                                                                                                                                                                                                                    |
| `QUEUE_TLS_CLIENT_CERT_FILE`                                                                                                                                                                 | unset                                                                | the certificate this service PRESENTS to `queue` — mutual TLS (ADR-0516)                                                                                                                                                                                                                          |
| `QUEUE_TLS_CLIENT_KEY_FILE`                                                                                                                                                                  | unset                                                                | its private key. Both or neither: half an identity is refused at boot                                                                                                                                                                                                                             |
| `QUEUE_REQUEST_TIMEOUT_SECONDS`                                                                                                                                                              | required, no default — from `queue.requestTimeoutSeconds`            | the bound on each claim and settle, 14..=59                                                                                                                                                                                                                                                       |
| `DRAIN_POLL_MILLISECONDS`, `DRAIN_BATCH`, `DRAIN_LEASE_SECONDS`, `DRAIN_MAX_ATTEMPTS`, `DRAIN_BACKOFF_BASE_SECONDS`, `DRAIN_BACKOFF_MAX_SECONDS`                                             | required, no default — from `drain.*`                                | the drain (above); a value outside the proto's range refuses to boot                                                                                                                                                                                                                              |
| `SINKS_MEMORY_HOST` / `_PORT` / `_REQUEST_TIMEOUT_SECONDS`, `SINKS_WIKI_ENABLED` (`true` or `false`), `SINKS_WIKI_HOST` / `_PORT` / `_REQUEST_TIMEOUT_SECONDS` (read only when it is `true`) | required, no default — from `sinks.*`                                | each sink module's address and call bound, 14..=59. The sinks are dialled with the `QUEUE_TLS_*` CA bundle and client identity, verified against their own host                                                                                                                                   |
| `TLS_ROTATION_POLL_SECS` / `TLS_ROTATION_SPLAY_MAX_SECS`                                                                                                                                     | deleted (step 2b)                                                    | no longer an environment variable. This binary reads the rotation schedule from `yadgarhq/config`'s `shared.yaml` (`tlsRotation.pollSeconds` / `splayMaxSeconds`), mounted at `/etc/yadgar/config/shared/shared.yaml`. No compiled-in default: an absent or empty knob refuses to boot (ADR-0569) |

**Three directions, and the prefix says which.** `LISTEN_TLS_*` configures the
listener — `LISTEN` is already the variable naming the address it binds.
`QUEUE_TLS_*` configures the dial, and a dial is named for the upstream it
reaches. Within the dial, `QUEUE_TLS_CA_FILE` is how this service VERIFIES
`queue` and `QUEUE_TLS_CLIENT_*` is what it PRESENTS to `queue` — the same
word, opposite directions. The rule holds across every service: `iam` reads
`LISTEN_TLS_*` and `IAM_DB_TLS_*`.

Both groups are **opt-in and off**, and every enable flag is exactly the string
`1` — a permissive parse is how a setting meant to be off ends up on, and how a
revert lever stops moving. A flag that is on with a file that is missing,
unreadable or unusable **refuses the boot naming the file**. It never falls back
to cleartext.

`RUST_LOG` is listed because the default is this binary's own, not the library's:
`EnvFilter::from_default_env()` with `RUST_LOG` unset enables NOTHING, and a
service nobody can observe is one D67 cannot measure either.
