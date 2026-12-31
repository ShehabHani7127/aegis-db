//! The clocks of simulated machines, none of which is right.

use std::time::Duration;

use aegis_env::Time;

/// The clock of one machine, as a function of the true time, which only the simulator knows.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Clock {
    /// A moment at which both were read.
    truth: Time,
    local: Time,
    /// How far it advances while 1,000 units of time pass. Never 0.
    rate: u64,
}

impl Clock {
    pub(crate) fn new(truth: Time, local: Time, rate: u64) -> Self {
        assert!(rate > 0, "a clock must not stand still");
        Self { truth, local, rate }
    }

    /// What the clock shows at a moment that is not before the last jump.
    pub(crate) fn read(&self, truth: Time) -> Time {
        let passed = truth.since(self.truth).as_micros() * u128::from(self.rate) / 1_000;
        self.local + micros(passed)
    }

    /// The first moment at which the clock shows at least `local`.
    pub(crate) fn when(&self, local: Time) -> Time {
        let missing = local.since(self.local).as_micros() * 1_000;
        self.truth + micros(missing.div_ceil(u128::from(self.rate)))
    }

    /// Moves the clock forward.
    pub(crate) fn jump(&mut self, truth: Time, distance: Duration) {
        self.local = self.read(truth) + distance;
        self.truth = truth;
    }
}

fn micros(micros: u128) -> Duration {
    Duration::from_micros(u64::try_from(micros).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use aegis_env::Rng;

    use super::*;

    #[test]
    fn a_program_is_woken_as_soon_as_its_clock_shows_the_time_and_not_earlier() {
        let rng = &mut Rng::from_seed(1);
        for _ in 0..10_000 {
            let at = |rng: &mut Rng| Time::from_micros(rng.below(1_000_000));
            let clock = Clock::new(at(rng), at(rng), rng.range(500..2_000));
            let wanted = clock.local + Duration::from_micros(rng.range(1..1_000_000));
            let when = clock.when(wanted);
            assert!(clock.read(when) >= wanted);
            assert!(clock.read(Time::from_micros(when.as_micros() - 1)) < wanted);
        }
    }

    #[test]
    fn a_clock_never_runs_backwards() {
        let rng = &mut Rng::from_seed(2);
        let mut clock = Clock::new(Time::default(), Time::from_micros(500), 900);
        let (mut truth, mut last) = (Time::default(), Time::default());
        for _ in 0..10_000 {
            truth = truth + Duration::from_micros(rng.below(1_000));
            if rng.chance(1, 10) {
                clock.jump(truth, Duration::from_micros(rng.below(1_000)));
            }
            assert!(clock.read(truth) >= last);
            last = clock.read(truth);
        }
        assert_eq!(clock.when(Time::default()), clock.truth, "the past is now");
        assert_eq!(
            clock.when(Time::from_micros(u64::MAX)).as_micros(),
            u64::MAX
        );
    }
}
