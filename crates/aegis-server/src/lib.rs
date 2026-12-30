//! The real AegisDB node.
//!
//! This is the only crate allowed to touch the real clock, disk, network and threads.
//! It implements the `aegis-env` traits on top of `tokio` and the operating system,
//! drives the core state machines, and serves the chaos dashboard.
//!
//! **Status:** no code yet. The `tokio` transport arrives in M4, the node binary and
//! dashboard API in M7. Until then the crate only hosts `tests/architecture.rs`, which
//! enforces the layering rules of `DESIGN.md` section 3 on the whole workspace.
