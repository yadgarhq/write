//! `write` — the drain of queued writes (plans/the-queue-module.md, stage QU6).
//!
//! **It holds no store, and that absence is the design (D4).** There is no sqlx
//! and no `yadgar-store` in this crate's dependency tree. `write` claims jobs
//! from `queue`, applies each through the sink module its target names, and
//! settles each outcome back to `queue` (ADR-1701 QQ2). It serves no RPC of its
//! own: the listener mounts no service, and its readiness is the TCP probe.

#![forbid(unsafe_code)]

pub mod classify;
pub mod config;
pub mod drain;
pub mod gate;
pub mod rotate;
pub mod serve;
pub mod sinks;
pub mod upstream;

pub mod pb {
    pub mod yadgar {
        pub mod common {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod queue {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.queue.v1");
            }
        }
        pub mod queueapi {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.queueapi.v1");
            }
        }
    }
}
