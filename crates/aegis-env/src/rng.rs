//! The seeded pseudo-random number generator.

use std::ops::Range;

/// A deterministic random number generator (xoshiro256\*\*, by Blackman and Vigna).
///
/// This is the only source of randomness in core code (rule `DET-5`). The same seed
/// gives the same numbers on every platform. It is not suitable for cryptography.
#[derive(Clone, Debug)]
pub struct Rng {
    state: [u64; 4],
}

impl Rng {
    /// Creates a generator from a seed.
    ///
    /// The seed is stretched with `SplitMix64`, as the authors of xoshiro recommend, so
    /// that similar seeds such as 1 and 2 give unrelated sequences.
    #[must_use]
    pub fn from_seed(mut seed: u64) -> Self {
        Self {
            state: std::array::from_fn(|_| split_mix_64(&mut seed)),
        }
    }

    /// Returns the next 64 random bits.
    pub fn next_u64(&mut self) -> u64 {
        let [s0, s1, s2, s3] = &mut self.state;
        let result = s1.wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let shifted = *s1 << 17;
        *s2 ^= *s0;
        *s3 ^= *s1;
        *s1 ^= *s2;
        *s0 ^= *s3;
        *s2 ^= shifted;
        *s3 = s3.rotate_left(45);
        result
    }

    /// Returns the next 32 random bits.
    pub fn next_u32(&mut self) -> u32 {
        // The high bits of this generator are the better ones.
        (self.next_u64() >> 32) as u32
    }

    /// Returns a uniformly distributed number below `bound`.
    ///
    /// # Panics
    ///
    /// Panics if `bound` is 0, because no number is below it.
    pub fn below(&mut self, bound: u64) -> u64 {
        assert!(bound > 0, "no number is below 0");
        // Lemire's method: scale a random number into 0..bound with a multiplication,
        // and redraw in the rare cases that would make some results more likely.
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let product = u128::from(self.next_u64()) * u128::from(bound);
            if product as u64 >= threshold {
                return (product >> 64) as u64;
            }
        }
    }

    /// Returns a uniformly distributed number in `range`, which must not be empty.
    ///
    /// # Panics
    ///
    /// Panics if `range` is empty.
    pub fn range(&mut self, range: Range<u64>) -> u64 {
        assert!(range.start < range.end, "the range is empty");
        range.start + self.below(range.end - range.start)
    }

    /// Returns `true` in `numerator` out of `denominator` cases.
    ///
    /// Probabilities are fractions and not floating-point numbers, so that every
    /// platform makes the same decision (rule `DET-6`).
    pub fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
        self.below(denominator) < numerator
    }

    /// Fills `bytes` with random data.
    pub fn fill(&mut self, bytes: &mut [u8]) {
        for chunk in bytes.chunks_mut(8) {
            let random = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&random[..chunk.len()]);
        }
    }

    /// Splits off a new generator with an independent sequence.
    #[must_use]
    pub fn fork(&mut self) -> Self {
        Self::from_seed(self.next_u64())
    }
}

fn split_mix_64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    crate::hash::mix(*state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_mix_64_matches_the_reference_values() {
        let mut state = 1_234_567;
        let first: [u64; 3] = std::array::from_fn(|_| split_mix_64(&mut state));
        assert_eq!(
            first,
            [
                6_457_827_717_110_365_317,
                3_203_168_211_198_807_973,
                9_817_491_932_198_370_423
            ]
        );
    }

    #[test]
    fn xoshiro_matches_the_reference_values() {
        let mut rng = Rng {
            state: [1, 2, 3, 4],
        };
        let first: [u64; 6] = std::array::from_fn(|_| rng.next_u64());
        assert_eq!(
            first,
            [
                11_520,
                0,
                1_509_978_240,
                1_215_971_899_390_074_240,
                1_216_172_134_540_287_360,
                607_988_272_756_665_600
            ]
        );
    }

    #[test]
    fn below_is_in_range_and_roughly_uniform() {
        let mut rng = Rng::from_seed(1);
        let mut counts = [0_u32; 7];
        for _ in 0..70_000 {
            counts[rng.below(7) as usize] += 1;
        }
        for count in counts {
            assert!((9_500..10_500).contains(&count), "{counts:?}");
        }
    }

    #[test]
    fn fill_covers_lengths_that_are_not_a_multiple_of_eight() {
        let mut rng = Rng::from_seed(1);
        let mut bytes = [0; 1003];
        rng.fill(&mut bytes);
        assert!(bytes[1000..].iter().any(|&byte| byte != 0));
    }

    #[test]
    fn a_fork_has_its_own_sequence() {
        let mut rng = Rng::from_seed(1);
        let mut fork = rng.fork();
        assert_ne!(rng.next_u64(), fork.next_u64());
    }
}
