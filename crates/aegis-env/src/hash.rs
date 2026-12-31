//! A hash function whose results may be stored on disk.

/// Hashes `bytes` to 64 bits: FNV-1a, followed by a step that spreads the bits.
///
/// The standard library's hasher may change between Rust versions. This one never
/// changes, because Bloom filters on disk, and later the routing of keys to shards,
/// depend on it.
#[must_use]
pub fn hash64(bytes: &[u8]) -> u64 {
    // FNV-1a alone is weak in its high bits for short keys, hence the final mix.
    mix(fnv_1a(bytes))
}

fn fnv_1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xCBF2_9CE4_8422_2325, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01B3)
    })
}

/// Makes every input bit affect every output bit (the finalizer of `SplitMix64`).
pub(crate) fn mix(mut bits: u64) -> u64 {
    bits = (bits ^ (bits >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    bits = (bits ^ (bits >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    bits ^ (bits >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv_1a_matches_the_published_values() {
        assert_eq!(fnv_1a(b""), 0xCBF2_9CE4_8422_2325);
        assert_eq!(fnv_1a(b"a"), 0xAF63_DC4C_8601_EC8C);
        assert_eq!(fnv_1a(b"foobar"), 0x8594_4171_F739_67E8);
    }

    /// If this fails, existing Bloom filters have become unreadable.
    #[test]
    fn hash64_never_changes() {
        assert_eq!(hash64(b""), GOLDEN_EMPTY);
        assert_eq!(hash64(b"foobar"), GOLDEN_FOOBAR);
    }

    // Computed by an independent implementation.
    const GOLDEN_EMPTY: u64 = 0xF52A_15E9_A9B5_E89B;
    const GOLDEN_FOOBAR: u64 = 0x404D_A9E3_B740_78C2;
}
