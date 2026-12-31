//! The boundary between AegisDB and the outside world.
//!
//! Every other crate depends on this one, and this one depends on nothing. It will
//! hold the traits through which core code reaches a clock, a disk or a network, and
//! the seeded pseudo-random number generator that is the only source of randomness.
//!
//! Two sets of implementations plug into those traits: `aegis-sim` (fake, seeded and
//! able to inject faults) and `aegis-server` (the real operating system). Core code
//! cannot tell which one it is running on, and that is what makes deterministic
//! simulation testing possible.
//!
//! See `DESIGN.md` section 3 for the crate layering and section 9 for the simulator.
//!
//! **Status:** the disk traits, the PRNG and the stable hash exist since M1. The clock and
//! network traits arrive in M3.

mod disk;
mod hash;
mod rng;

pub use disk::{Disk, DiskFile, read_file};
pub use hash::hash64;
pub use rng::Rng;
