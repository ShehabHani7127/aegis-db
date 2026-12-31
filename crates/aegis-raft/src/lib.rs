//! Raft consensus, written from scratch as a pure state machine.
//!
//! A group of servers agrees on a log of commands. If every server applies the same commands in
//! the same order, all of them end up in the same state. The group works as long as a majority
//! of its members does.
//!
//! This crate does no I/O at all. [`Raft`] is told what happens (time passes, a message arrives,
//! somebody proposes a command) and answers with an [`Output`], a list of things to do: store
//! this, send that, apply these entries. Because it never touches a socket, a file or a clock,
//! the same code runs in the simulator and on a real network. `aegis-cluster` does the work.
//!
//! See `DESIGN.md` section 6 for the algorithm and its safety rules (`RA-*`).
//!
//! ```
//! use aegis_env::{NodeId, Rng, Time};
//! use aegis_raft::{Config, Raft, Role, Stored};
//!
//! // A group with a single member, which is always a majority of itself.
//! let config = Config::new(NodeId(1), [NodeId(1)]);
//! let timeout = config.election_timeout;
//! let mut raft = Raft::new(config, Stored::default(), Rng::from_seed(1)).unwrap();
//! raft.tick(Time::default());
//! raft.tick(Time::default() + 2 * timeout);
//! assert_eq!(raft.role(), Role::Leader);
//!
//! let position = raft.propose(b"x = 1").unwrap();
//! let mut applied = Vec::new();
//! while let Some(output) = raft.take_output() {
//!     // A real program would now store `output.write`, wait for the disk, and send
//!     // `output.messages`. Only then may it apply what is committed.
//!     applied.extend(output.committed);
//! }
//! assert_eq!(applied.last().unwrap().position, position);
//! assert_eq!(applied.last().unwrap().command.as_deref(), Some(&b"x = 1"[..]));
//! ```

mod bug;
mod config;
mod log;
mod message;
mod progress;
mod raft;

#[cfg(feature = "planted-bugs")]
pub use bug::Bug;
pub use config::Config;
pub use log::{Entry, Log, Position};
pub use message::{Body, Message};
pub use progress::Snapshot;
pub use raft::{Output, Raft, Refused, Role, Stored, Vote, Write};
