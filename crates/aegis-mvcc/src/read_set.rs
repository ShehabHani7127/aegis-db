use std::collections::BTreeSet;

/// What a transaction has read: single keys, and whole ranges.
///
/// The ranges matter even where they were empty. A key that somebody adds to a range later
/// was not among the keys that the transaction saw, but it would have been if the
/// transaction had run later.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadSet {
    keys: BTreeSet<Vec<u8>>,
    /// Pairs of start and end. The end is not part of the range, and `None` means that
    /// there is no end.
    ranges: BTreeSet<(Vec<u8>, Option<Vec<u8>>)>,
}

impl ReadSet {
    /// Adds a key, whether or not it exists.
    pub fn add_key(&mut self, key: impl Into<Vec<u8>>) {
        self.keys.insert(key.into());
    }

    /// Adds all keys in `start..end`. No end means no upper limit.
    pub fn add_range(&mut self, start: impl Into<Vec<u8>>, end: Option<Vec<u8>>) {
        self.ranges.insert((start.into(), end));
    }

    /// Whether the key was read, either on its own or as part of a range.
    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        let mut ranges = self.ranges();
        self.keys.contains(key)
            || ranges.any(|(start, end)| start <= key && end.is_none_or(|end| key < end))
    }

    /// The single keys, in order.
    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.keys.iter().map(Vec::as_slice)
    }

    /// The start and end of each range.
    pub fn ranges(&self) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> {
        let ranges = self.ranges.iter();
        ranges.map(|(start, end)| (start.as_slice(), end.as_deref()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contains_keys_and_everything_inside_ranges() {
        let mut reads = ReadSet::default();
        reads.add_key("k");
        reads.add_range("b", Some("d".into()));
        reads.add_range("x", None);
        for key in ["k", "b", "b\0", "c", "czz", "x", "zzz"] {
            assert!(reads.contains(key.as_bytes()), "{key}");
        }
        for key in ["", "a", "d", "j", "k\0", "w"] {
            assert!(!reads.contains(key.as_bytes()), "{key}");
        }
    }
}
