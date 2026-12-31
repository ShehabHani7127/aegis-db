//! How keys and values are stored in the engine. `DESIGN.md` sections 5.1 and 7.2.

use aegis_storage::FilterPrefix;

use crate::{Error, Result, Timestamp};

/// The longest supported key, in bytes. Escaping can double it, and the result still has to
/// fit into a key of the engine.
pub const MAX_KEY_LEN: usize = 16 * 1024;

/// The first byte of an engine key says what it is.
const DATA: u8 = 0x01;
const META: u8 = 0x06;

const TIMESTAMP_LEN: usize = 8;
/// The kind and the number of the shard.
const HEADER_LEN: usize = 5;

/// An engine that holds versions must be opened with this filter prefix. [`Database`] does
/// so itself.
///
/// All versions of a key share everything except the timestamp, so filters are built
/// without it. The id also stands for the key format as a whole: a database written with a
/// different format cannot be opened.
///
/// [`Database`]: crate::Database
pub const FILTER_PREFIX: FilterPrefix = FilterPrefix {
    id: 1,
    extract: |key| match key.first() {
        Some(&DATA) => &key[..key.len().saturating_sub(TIMESTAMP_LEN)],
        _ => key,
    },
};

fn header(kind: u8, shard: u32) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend_from_slice(&shard.to_be_bytes());
    out
}

/// The name of a value that belongs to the shard itself and has no versions.
pub(crate) fn meta_key(shard: u32, name: &str) -> Vec<u8> {
    let mut out = header(META, shard);
    out.extend_from_slice(name.as_bytes());
    out
}

/// What the engine keys of all versions of a key start with.
///
/// The result sorts before every version of this key, and after every version of all
/// smaller keys.
pub(crate) fn versions_start(shard: u32, key: &[u8]) -> Vec<u8> {
    let mut out = header(DATA, shard);
    for &byte in key {
        out.push(byte);
        if byte == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0, 1]);
    out
}

/// Sorts after every version of this key, and before all larger keys.
pub(crate) fn versions_end(shard: u32, key: &[u8]) -> Vec<u8> {
    end_of_versions(versions_start(shard, key))
}

fn end_of_versions(mut start: Vec<u8>) -> Vec<u8> {
    start.pop();
    start.push(2);
    start
}

/// The engine key of one version. Newer versions sort first.
pub(crate) fn version_key(shard: u32, key: &[u8], timestamp: Timestamp) -> Vec<u8> {
    let mut out = versions_start(shard, key);
    out.extend_from_slice(&(u64::MAX - timestamp).to_be_bytes());
    out
}

/// Sorts after all data of a shard.
pub(crate) fn data_end(shard: u32) -> Vec<u8> {
    match shard.checked_add(1) {
        Some(next) => header(DATA, next),
        None => vec![DATA + 1],
    }
}

/// An engine key that belongs to a version, split into its parts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct VersionKey<'a> {
    /// Equal to [`versions_start`] for the key.
    pub(crate) start: &'a [u8],
    pub(crate) timestamp: Timestamp,
}

impl<'a> VersionKey<'a> {
    /// Returns `None` if the engine key is not a version.
    pub(crate) fn parse(engine_key: &'a [u8]) -> Option<Self> {
        let (start, timestamp) = engine_key.split_last_chunk::<TIMESTAMP_LEN>()?;
        let valid = start.first() == Some(&DATA) && start.len() >= HEADER_LEN + 2;
        valid.then_some(Self {
            start,
            timestamp: u64::MAX - u64::from_be_bytes(*timestamp),
        })
    }

    /// The end of the range that holds all versions of this key.
    pub(crate) fn end(&self) -> Vec<u8> {
        end_of_versions(self.start.to_vec())
    }

    /// Undoes the escaping.
    pub(crate) fn key(&self) -> Result<Vec<u8>> {
        let malformed = || Error::Malformed("key");
        let escaped = self.start.get(HEADER_LEN..).ok_or_else(malformed)?;
        let escaped = escaped.strip_suffix(&[0, 1]).ok_or_else(malformed)?;
        let mut key = Vec::with_capacity(escaped.len());
        let mut bytes = escaped.iter();
        while let Some(&byte) = bytes.next() {
            if byte == 0 && bytes.next() != Some(&0xFF) {
                return Err(malformed());
            }
            key.push(byte);
        }
        Ok(key)
    }
}

const DELETED: u8 = 0;
const PRESENT: u8 = 1;

/// The stored form of a version. `None` means that the key was deleted.
pub(crate) fn encode_value(value: Option<&[u8]>) -> Vec<u8> {
    match value {
        None => vec![DELETED],
        Some(value) => [&[PRESENT], value].concat(),
    }
}

pub(crate) fn decode_value(stored: &[u8]) -> Result<Option<&[u8]>> {
    match stored {
        [DELETED] => Ok(None),
        [PRESENT, value @ ..] => Ok(Some(value)),
        _ => Err(Error::Malformed("value")),
    }
}

#[cfg(test)]
mod tests {
    use aegis_env::Rng;

    use super::*;

    /// Keys full of the bytes that have a special meaning.
    fn random_key(rng: &mut Rng) -> Vec<u8> {
        let mut byte = || [0, 0, 1, 2, 0xFE, 0xFF][rng.below(6) as usize];
        let bytes: Vec<u8> = (0..6).map(|_| byte()).collect();
        bytes[..rng.below(6) as usize].to_vec()
    }

    #[test]
    fn versions_sort_by_shard_then_key_then_from_new_to_old() {
        let mut rng = Rng::from_seed(1);
        let mut random = || {
            let timestamp = [0, 1, 2, 255, 256, u64::MAX][rng.below(6) as usize];
            let shard = [0, 1, 256, u32::MAX][rng.below(4) as usize];
            (shard, random_key(&mut rng), timestamp)
        };
        for _ in 0..50_000 {
            let (a, b) = (random(), random());
            let encode = |(shard, key, ts): &(u32, Vec<u8>, u64)| version_key(*shard, key, *ts);
            let expected = (a.0, &a.1, u64::MAX - a.2).cmp(&(b.0, &b.1, u64::MAX - b.2));
            assert_eq!(encode(&a).cmp(&encode(&b)), expected, "{a:?} {b:?}");

            // Range limits are compared with versions as well.
            let (start, end) = (versions_start(a.0, &a.1), versions_end(a.0, &a.1));
            let inside = start <= encode(&b) && encode(&b) < end;
            assert_eq!(inside, (a.0, &a.1) == (b.0, &b.1), "{a:?} {b:?}");
            assert_eq!(encode(&b) < data_end(a.0), b.0 <= a.0);
        }
    }

    #[test]
    fn a_version_key_can_be_taken_apart() {
        let mut rng = Rng::from_seed(2);
        for _ in 0..1000 {
            let (key, timestamp) = (random_key(&mut rng), rng.next_u64());
            let encoded = version_key(7, &key, timestamp);
            let version = VersionKey::parse(&encoded).unwrap();
            assert_eq!(version.start, versions_start(7, &key));
            assert_eq!(version.start, (FILTER_PREFIX.extract)(&encoded));
            assert_eq!(version.end(), versions_end(7, &key));
            assert_eq!(version.timestamp, timestamp);
            assert_eq!(version.key().unwrap(), key);
        }
        assert_eq!(VersionKey::parse(&meta_key(0, "a longer name")), None);
        assert_eq!(VersionKey::parse(b"\x01short"), None);
    }

    /// Changing any of this makes existing databases unreadable.
    #[test]
    fn the_format_matches_the_design_document() {
        assert_eq!(
            version_key(0x0102_0304, b"a\0b", 5),
            *b"\x01\x01\x02\x03\x04a\0\xFFb\0\x01\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFA"
        );
        assert_eq!(meta_key(1, "x"), *b"\x06\0\0\0\x01x");
        assert_eq!(encode_value(None), [0]);
        assert_eq!(encode_value(Some(b"v")), *b"\x01v");
        assert_eq!(FILTER_PREFIX.id, 1);
    }

    #[test]
    fn values_round_trip_and_an_empty_value_is_not_a_delete() {
        for value in [None, Some(b"".as_slice()), Some(b"\0")] {
            assert_eq!(decode_value(&encode_value(value)).unwrap(), value);
        }
        for malformed in [b"".as_slice(), b"\0x", b"\x02"] {
            assert!(decode_value(malformed).is_err());
        }
    }

    #[test]
    fn the_longest_key_fits_into_the_engine() {
        let longest = version_key(0, &[0; MAX_KEY_LEN], 0).len();
        assert!(longest <= aegis_storage::MAX_KEY_LEN);
    }
}
