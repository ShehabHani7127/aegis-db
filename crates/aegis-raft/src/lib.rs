//! Raft consensus, written from scratch as a pure state machine.
//!
//! This crate performs no I/O. It is given events (a tick, a message, a proposal, "that
//! write is now durable") and returns effects (persist this, send that, apply these
//! entries). Because it never touches a socket, a file or a clock, the same code runs
//! in the simulator and on a real network.
//!
//! See `DESIGN.md` section 6 for the state machine and its safety invariants (`RA-*`).
//!
//! **Status:** no code yet. This crate is milestone M4.
