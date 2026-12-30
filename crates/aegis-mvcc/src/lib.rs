//! Multi-version concurrency control and serializable transactions.
//!
//! Each write creates a new version of a key, tagged with a commit timestamp, so a
//! transaction reads from a fixed snapshot and never blocks behind later writers. At
//! commit time the transaction's read set is validated: if anything it read has since
//! changed, it aborts.
//!
//! See `DESIGN.md` section 5 for the algorithm, the reason it is serializable, and the
//! invariants (`TX-*`).
//!
//! **Status:** no code yet. This crate is milestone M2.
