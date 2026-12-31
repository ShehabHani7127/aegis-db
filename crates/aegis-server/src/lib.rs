//! The real AegisDB node.
//!
//! This is the only crate allowed to touch the real clock, disk, network and threads.
//! It implements the `aegis-env` traits on top of `tokio` and the operating system,
//! drives the core state machines, and serves the chaos dashboard.
//!
//! **Status:** the real disk exists since M1 and the real network since M4. The node binary and
//! the dashboard API follow in M7. `tests/architecture.rs` enforces the layering rules of
//! `DESIGN.md` section 3 on the whole workspace.

mod disk;
mod node;
mod wire;

pub use disk::{OsDisk, OsFile};
pub use node::{Cluster, Node};
pub use wire::MAX_MESSAGE_BYTES;
