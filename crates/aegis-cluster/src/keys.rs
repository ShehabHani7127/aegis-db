//! Where things are in the storage engine of a server.
//!
//! All groups on a server share one engine. The first byte of a key says what it is, and the
//! next four are the group (`DESIGN.md` section 7.2).

/// The number of a Raft group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct GroupId(pub u32);

/// The key that contains the version of this layout.
pub(crate) const FORMAT: &[u8] = &[0];

/// The state of a state machine: the kinds 1 to 4. This is what a snapshot consists of.
pub(crate) const STATE_KINDS: std::ops::RangeInclusive<u8> = DATA..=4;
const DATA: u8 = 1;
const LOG: u8 = 5;
const META: u8 = 6;

/// What a replica remembers besides its log.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Field {
    Vote = 1,
    Base = 2,
    Applied = 3,
}

/// The key of something that belongs to the state of a group.
#[must_use]
pub fn data(group: GroupId, key: &[u8]) -> Vec<u8> {
    let mut full = prefix(DATA, group);
    full.extend_from_slice(key);
    full
}

/// The key of a log entry. The order of the keys is the order of the log.
pub(crate) fn log(group: GroupId, index: u64) -> Vec<u8> {
    let mut key = prefix(LOG, group);
    key.extend(index.to_be_bytes());
    key
}

/// The end of all log entries of a group.
pub(crate) fn log_end(group: GroupId) -> Vec<u8> {
    log(group, u64::MAX)
}

pub(crate) fn meta(group: GroupId, field: Field) -> Vec<u8> {
    let mut key = prefix(META, group);
    key.push(field as u8);
    key
}

pub(crate) fn prefix(kind: u8, group: GroupId) -> Vec<u8> {
    let mut key = vec![kind];
    key.extend(group.0.to_be_bytes());
    key
}

/// The first key after all keys that start with this prefix.
pub(crate) fn after(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            break;
        }
    }
    end
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_do_not_mix() {
        let [a, b] = [GroupId(1), GroupId(2)];
        assert!(log(a, 255) < log(a, 256));
        assert!(log(a, u64::MAX) < log(b, 0));
        let end = after(&prefix(DATA, a));
        assert!(data(a, &[0xff; 100]) < end);
        assert!(data(b, b"") >= end);
        assert_eq!(after(&prefix(DATA, GroupId(u32::MAX))), [2]);
    }

    /// Existing databases depend on it.
    #[test]
    fn the_layout_is_fixed() {
        let group = GroupId(0x0102_0304);
        assert_eq!(data(group, b"k"), [1, 1, 2, 3, 4, b'k']);
        assert_eq!(log(group, 7), [5, 1, 2, 3, 4, 0, 0, 0, 0, 0, 0, 0, 7]);
        assert_eq!(meta(group, Field::Vote), [6, 1, 2, 3, 4, 1]);
        assert_eq!(meta(group, Field::Base), [6, 1, 2, 3, 4, 2]);
        assert_eq!(meta(group, Field::Applied), [6, 1, 2, 3, 4, 3]);
    }
}
