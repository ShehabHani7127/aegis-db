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
//! - [`Simulation`] is the world in which the programs run, and [`Faults`] says how hostile
//!   it is. [`SimDisk`] is the disk of a machine, which also works on its own.
//! - [`History`] is what clients saw, and [`History::check`] is the checker for single keys.
//!   [`check_serial_order`] is the one for transactions.
//! - [`run_seeds`] runs a test with many seeds and says how to repeat a failure.
//!
//! A client that asks a server once per second, for ten simulated seconds:
//!
//! ```
//! use std::time::Duration;
//!
//! use aegis_env::{Event, Fatal, NodeId, Outbox, Process, Rng, Time};
//! use aegis_sim::{Faults, Simulation, Tracing};
//!
//! enum Program {
//!     Server,
//!     Client { next: Time, answers: usize },
//! }
//!
//! impl Process for Program {
//!     fn handle(&mut self, now: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal> {
//!         match (self, event) {
//!             (Self::Server, Event::Message { from, .. }) => out.send(from, b"pong".to_vec()),
//!             (Self::Server, Event::Wake) => {}
//!             (Self::Client { answers, .. }, Event::Message { .. }) => *answers += 1,
//!             (Self::Client { next, .. }, Event::Wake) => {
//!                 *next = now + Duration::from_secs(1);
//!                 out.send(NodeId(0), b"ping".to_vec());
//!             }
//!         }
//!         Ok(())
//!     }
//!
//!     fn wake_at(&self) -> Option<Time> {
//!         match self {
//!             Self::Server => None,
//!             Self::Client { next, .. } => Some(*next),
//!         }
//!     }
//! }
//!
//! let answers = |faults: Faults| {
//!     let mut world = Simulation::new(Rng::from_seed(42), faults, Tracing::Hash);
//!     world.add_server(|_| Ok(Program::Server));
//!     let client = world.add_client(Program::Client { next: Time::default(), answers: 0 });
//!     world.run_for(Duration::from_secs(10), |_| ());
//!     match world.program(client) {
//!         Some(Program::Client { answers, .. }) => *answers,
//!         _ => unreachable!("clients never crash"),
//!     }
//! };
//! assert_eq!(answers(Faults::NONE), 10);
//! assert!(answers(Faults { loss: 500, ..Faults::NONE }) < 10);
//! ```
//!
//! See `DESIGN.md` section 9 for the architecture, fault model and determinism rules
//! (`DET-*`). `tests/chaos.rs` shows how everything fits together.

mod clock;
mod disk;
mod faults;
mod linear;
mod network;
mod seeds;
mod serial;
mod simulation;
mod trace;

pub use disk::{SimDisk, SimFile, SyncTarget};
pub use faults::Faults;
pub use linear::{Call, CallId, History, Reply, Value, Verdict};
pub use seeds::run_seeds;
pub use serial::{Operation, Transaction, check_serial_order};
pub use simulation::{Boot, Simulation, Stats};
pub use trace::{Trace, Tracing, first_difference};
