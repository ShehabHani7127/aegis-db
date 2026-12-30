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
//! **Status:** no code yet. The disk trait and the PRNG arrive in M1 with their first
//! user, the storage engine. The clock and network traits arrive in M3.
