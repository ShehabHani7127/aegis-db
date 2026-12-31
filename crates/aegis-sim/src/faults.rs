//! What can go wrong in a simulated world, and how often.

use std::time::Duration;

use aegis_env::Rng;

/// How hostile the simulated world is.
///
/// Probabilities are given per 1,000. For attacks that happen now and then, the average time
/// between two of them is given, and `None` means never.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Faults {
    /// Messages out of 1,000 that disappear.
    pub loss: u64,
    /// Messages out of 1,000 that arrive twice.
    pub duplicates: u64,
    /// Messages out of 1,000 that take up to two seconds instead of a few milliseconds.
    pub stragglers: u64,
    /// How often the network splits, in one direction or both. It heals by itself.
    pub partitions: Option<Duration>,
    /// How often a machine loses power, or several at once. What was not synced may be gone
    /// afterwards.
    pub power_failures: Option<Duration>,
    /// How often a program is killed. What it wrote is still in the page cache afterwards,
    /// even if it is not on the disk yet.
    pub kills: Option<Duration>,
    /// How often the next sync of a machine fails.
    pub sync_failures: Option<Duration>,
    /// How often the clock of a machine jumps forward by up to ten seconds.
    pub clock_jumps: Option<Duration>,
    /// By how much out of 1,000 a clock may be too fast or too slow.
    pub clock_drift: u64,
    /// At most this many servers are down at the same time.
    pub max_down: usize,
}

impl Faults {
    /// A world in which nothing goes wrong. Messages still take a random time, so they can
    /// overtake each other.
    pub const NONE: Self = Self {
        loss: 0,
        duplicates: 0,
        stragglers: 0,
        partitions: None,
        power_failures: None,
        kills: None,
        sync_failures: None,
        clock_jumps: None,
        clock_drift: 0,
        max_down: 0,
    };

    /// Picks a random selection of faults, each with a random strength.
    ///
    /// Leaving some out is on purpose. If everything went wrong in every run, one kind of
    /// fault would hide the bugs that another one reveals: in a network that is always split,
    /// for example, nobody gets far enough to be hurt by a disk. This idea is known as *swarm
    /// testing*.
    #[must_use]
    pub fn random(rng: &mut Rng, max_down: usize) -> Self {
        let mut per_1000 = |max| {
            if rng.chance(1, 2) { rng.below(max) } else { 0 }
        };
        let (loss, duplicates, stragglers) = (per_1000(200), per_1000(200), per_1000(100));
        let clock_drift = per_1000(200);
        let mut every = || {
            let average = Duration::from_millis(rng.range(100..3_000));
            rng.chance(1, 2).then_some(average)
        };
        Self {
            loss,
            duplicates,
            stragglers,
            partitions: every(),
            power_failures: every(),
            kills: every(),
            sync_failures: every(),
            clock_jumps: every(),
            clock_drift,
            max_down: rng.range(1..max_down as u64 + 1) as usize,
        }
    }
}
