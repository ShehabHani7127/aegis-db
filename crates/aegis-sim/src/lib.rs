//! Deterministic simulation testing (DST).
//!
//! A whole cluster runs in one thread, on a simulated clock, network and disk. One
//! `u64` seed decides everything that happens, including the faults: packet loss,
//! partitions, torn writes, failed fsyncs and crashes. Any failure is replayed exactly
//! by running its seed again.
//!
//! The crate also holds the linearizability checker, which decides whether the history
//! that clients observed could have come from a correct single-copy database.
//!
//! See `DESIGN.md` section 9 for the architecture, fault model and determinism rules
//! (`DET-*`).
//!
//! **Status:** the simulated disk exists since M1, where the storage engine needs it for
//! crash tests. Everything else is milestone M3.

mod disk;

pub use disk::{SimDisk, SimFile, SyncTarget};
