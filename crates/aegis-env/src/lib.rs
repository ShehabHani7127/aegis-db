//! The boundary between AegisDB and the outside world.
//!
//! Every other crate depends on this one, and this one depends on nothing. It holds the
//! interfaces through which core code reaches the outside world, and the seeded
//! pseudo-random number generator that is the only source of randomness:
//!
//! - [`Process`] is a program that reacts to events. It is *given* the time and incoming
//!   messages, and *returns* outgoing ones, so it needs no clock and no network.
//! - [`Disk`] is a directory of files, with the guarantees and the weaknesses of a real one.
//!
//! Whoever runs the program supplies both: `aegis-sim` (fake, seeded and able to inject
//! faults) or `aegis-server` (the real operating system). Core code cannot tell which one it
//! is running on, and that is what makes deterministic simulation testing possible.
//!
//! See `DESIGN.md` section 3 for the crate layering and section 9 for the simulator.

pub mod codec;
mod disk;
mod hash;
mod process;
mod rng;

pub use disk::{Disk, DiskFile, read_file};
pub use hash::hash64;
pub use process::{Event, Fatal, NodeId, Outbox, Process, Time};
pub use rng::Rng;
