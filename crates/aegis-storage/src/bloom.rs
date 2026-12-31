//! Bloom filters: a small set of bits that can say "this key is certainly not here".

use aegis_env::codec::Reader;

/// More probes than this cost time without making the filter better.
const MAX_PROBES: u32 = 30;

/// A Bloom filter over 64-bit hashes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Bloom {
    probes: u32,
    bits: Vec<u8>,
}

impl Bloom {
    pub(crate) fn build(hashes: &[u64], bits_per_key: usize) -> Self {
        // The false positive rate is lowest with bits_per_key * ln(2) probes.
        let probes = ((bits_per_key * 69 + 50) / 100) as u32;
        // Very small filters have a high false positive rate, so there is a minimum size.
        let bytes = (hashes.len() * bits_per_key).max(64).div_ceil(8);
        let mut filter = Self {
            probes: probes.clamp(1, MAX_PROBES),
            bits: vec![0; bytes],
        };
        for &hash in hashes {
            for bit in filter.positions(hash) {
                filter.bits[bit / 8] |= 1 << (bit % 8);
            }
        }
        filter
    }

    /// `false` means that the hash was certainly not added. `true` means that it probably
    /// was.
    pub(crate) fn may_contain(&self, hash: u64) -> bool {
        self.positions(hash)
            .all(|bit| self.bits[bit / 8] & (1 << (bit % 8)) != 0)
    }

    /// The bits that belong to a hash.
    ///
    /// Instead of computing many hash functions, this combines two halves of one hash,
    /// which works just as well (Kirsch and Mitzenmacher, 2006).
    fn positions(&self, hash: u64) -> impl Iterator<Item = usize> + use<> {
        let count = self.bits.len() as u64 * 8;
        let start = hash & 0xFFFF_FFFF;
        // An odd step never gets stuck on a single bit.
        let step = (hash >> 32) | 1;
        (0..u64::from(self.probes)).map(move |probe| ((start + probe * step) % count) as usize)
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = self.probes.to_le_bytes().to_vec();
        out.extend_from_slice(&self.bits);
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        let probes = reader.u32()?;
        let bits = bytes[4..].to_vec();
        ((1..=MAX_PROBES).contains(&probes) && !bits.is_empty()).then_some(Self { probes, bits })
    }
}

#[cfg(test)]
mod tests {
    use aegis_env::hash64;

    use super::*;

    fn hashes(range: std::ops::Range<u32>) -> Vec<u64> {
        range.map(|key| hash64(&key.to_be_bytes())).collect()
    }

    #[test]
    fn never_denies_a_key_that_was_added() {
        for count in [0, 1, 2, 10, 1000] {
            let added = hashes(0..count);
            let filter = Bloom::build(&added, 10);
            assert!(added.iter().all(|&hash| filter.may_contain(hash)));
        }
    }

    /// Theory predicts 0.82% for 10 bits per key and 7 probes. Run with `--nocapture` to
    /// see the measured rate.
    #[test]
    fn the_false_positive_rate_is_close_to_the_theory() {
        let filter = Bloom::build(&hashes(0..100_000), 10);
        assert_eq!(filter.probes, 7);
        let absent = hashes(1_000_000..2_000_000);
        let wrong = absent.iter().filter(|&&hash| filter.may_contain(hash));
        let per_million = wrong.count();
        println!("false positives: {per_million} of 1,000,000 absent keys");
        assert!((7_500..9_000).contains(&per_million), "{per_million}");
    }

    #[test]
    fn decode_reverses_encode_and_rejects_nonsense() {
        let filter = Bloom::build(&hashes(0..10), 10);
        assert_eq!(Bloom::decode(&filter.encode()), Some(filter));
        for bytes in [&[][..], &[7, 0, 0, 0], &[0, 0, 0, 0, 1], &[99, 0, 0, 0, 1]] {
            assert_eq!(Bloom::decode(bytes), None);
        }
    }
}
