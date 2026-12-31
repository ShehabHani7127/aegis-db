//! One test for each anomaly in `DESIGN.md` section 5.3: that it is prevented, and for
//! those that snapshot isolation allows, that it really happens there.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

mod common;

use aegis_env::Rng;
use aegis_mvcc::{Database, Durability, Error, Isolation, Result, Timestamp, Transaction};
use aegis_sim::SimDisk;

use Isolation::{Serializable, Snapshot};
use common::{get, keys, open};

const BOTH: [Isolation; 2] = [Snapshot, Serializable];

/// A database with these keys and values.
fn database(contents: &[(&str, &str)]) -> Database<SimDisk> {
    let mut rng = Rng::from_seed(1);
    let db = open(&SimDisk::new(rng.fork()), &mut rng).unwrap();
    let mut setup = db.begin(Serializable).unwrap();
    for (key, value) in contents {
        setup.put(*key, *value).unwrap();
    }
    commit(setup).unwrap();
    db
}

fn commit(transaction: Transaction<'_, SimDisk>) -> Result<Timestamp> {
    transaction.commit(Durability::Synced)
}

/// What a transaction that starts now sees.
fn current(db: &Database<SimDisk>, key: &str) -> Option<String> {
    get(&mut db.begin(Serializable).unwrap(), key)
}

#[track_caller]
fn assert_conflict(result: Result<Timestamp>) {
    assert!(matches!(result, Err(Error::Conflict)), "{result:?}");
}

#[test]
fn no_dirty_reads() {
    for isolation in BOTH {
        let db = database(&[("x", "old")]);
        let mut writer = db.begin(isolation).unwrap();
        writer.put("x", "new").unwrap();
        let mut reader = db.begin(isolation).unwrap();
        assert_eq!(get(&mut reader, "x").unwrap(), "old");
        // TX-4: an aborted write was never there.
        writer.abort();
        assert_eq!(get(&mut reader, "x").unwrap(), "old");
        assert_eq!(current(&db, "x").unwrap(), "old");
    }
}

#[test]
fn no_non_repeatable_reads() {
    for isolation in BOTH {
        let db = database(&[("x", "old"), ("y", "old")]);
        let mut reader = db.begin(isolation).unwrap();
        assert_eq!(get(&mut reader, "x").unwrap(), "old");

        let mut writer = db.begin(isolation).unwrap();
        writer.put("x", "new").unwrap();
        writer.delete("y").unwrap();
        writer.put("z", "new").unwrap();
        commit(writer).unwrap();

        // The same snapshot, also for keys that it had not looked at before.
        assert_eq!(get(&mut reader, "x").unwrap(), "old");
        assert_eq!(get(&mut reader, "y").unwrap(), "old");
        assert_eq!(get(&mut reader, "z"), None);
        assert_eq!(keys(&mut reader, "a", "zz"), ["x", "y"]);
        // It wrote nothing, so it is allowed to live in the past.
        commit(reader).unwrap();
        assert_eq!(current(&db, "x").unwrap(), "new");
        assert_eq!(current(&db, "y"), None);
    }
}

#[test]
fn no_lost_updates() {
    for isolation in BOTH {
        let db = database(&[("counter", "10")]);
        let increment = |transaction: &mut Transaction<'_, SimDisk>| {
            let value: u64 = get(transaction, "counter").unwrap().parse().unwrap();
            transaction.put("counter", (value + 1).to_string()).unwrap();
        };
        let mut first = db.begin(isolation).unwrap();
        let mut second = db.begin(isolation).unwrap();
        increment(&mut first);
        increment(&mut second);
        commit(second).unwrap();
        assert_conflict(commit(first));

        let mut again = db.begin(isolation).unwrap();
        increment(&mut again);
        commit(again).unwrap();
        assert_eq!(current(&db, "counter").unwrap(), "12");
    }
}

/// Two doctors are on call. Each signs off after checking that the other one is there.
/// Returns how the second commit ended, and who is left.
fn write_skew(isolation: Isolation) -> (Result<Timestamp>, Vec<String>) {
    let db = database(&[("alice", "on call"), ("bob", "on call")]);
    let mut alice = db.begin(isolation).unwrap();
    let mut bob = db.begin(isolation).unwrap();
    assert!(get(&mut alice, "bob").is_some());
    assert!(get(&mut bob, "alice").is_some());
    alice.delete("alice").unwrap();
    bob.delete("bob").unwrap();
    commit(alice).unwrap();
    let result = commit(bob);
    let left = keys(&mut db.begin(isolation).unwrap(), "a", "z");
    (result, left)
}

#[test]
fn write_skew_happens_only_under_snapshot_isolation() {
    let (result, left) = write_skew(Snapshot);
    result.unwrap();
    assert!(left.is_empty(), "nobody is on call");

    let (result, left) = write_skew(Serializable);
    assert_conflict(result);
    assert_eq!(left, ["bob"]);
}

/// A room can be booked once. Two people see no booking, and each adds one under a key of
/// their own.
fn phantom(isolation: Isolation) -> (Result<Timestamp>, Vec<String>) {
    let db = database(&[("room 1/monday/carol", "")]);
    let mut alice = db.begin(isolation).unwrap();
    let mut bob = db.begin(isolation).unwrap();
    for (transaction, name) in [(&mut alice, "alice"), (&mut bob, "bob")] {
        assert!(keys(transaction, "room 1/tuesday/", "room 1/tuesday0").is_empty());
        let key = format!("room 1/tuesday/{name}");
        transaction.put(key, "").unwrap();
    }
    commit(alice).unwrap();
    let result = commit(bob);
    let mut check = db.begin(isolation).unwrap();
    (
        result,
        keys(&mut check, "room 1/tuesday/", "room 1/tuesday0"),
    )
}

#[test]
fn phantoms_happen_only_under_snapshot_isolation() {
    let (result, bookings) = phantom(Snapshot);
    result.unwrap();
    assert_eq!(bookings.len(), 2, "the room is booked twice");

    let (result, bookings) = phantom(Serializable);
    assert_conflict(result);
    assert_eq!(bookings, ["room 1/tuesday/alice"]);
}

#[test]
fn a_transaction_sees_its_own_writes() {
    let db = database(&[("a", "1"), ("b", "2"), ("d", "4")]);
    let mut transaction = db.begin(Serializable).unwrap();
    transaction.put("b", "changed").unwrap();
    transaction.put("c", "added").unwrap();
    transaction.delete("d").unwrap();
    assert_eq!(get(&mut transaction, "b").unwrap(), "changed");
    assert_eq!(get(&mut transaction, "d"), None);
    assert_eq!(keys(&mut transaction, "a", "z"), ["a", "b", "c"]);
    commit(transaction).unwrap();
    let mut check = db.begin(Serializable).unwrap();
    assert_eq!(keys(&mut check, "a", "z"), ["a", "b", "c"]);
}

/// Only what the transaction really depends on may abort it.
#[test]
fn unrelated_changes_do_not_cause_conflicts() {
    let db = database(&[("a", "1"), ("b", "2"), ("c", "3"), ("x", "0")]);
    let mut transaction = db.begin(Serializable).unwrap();
    // This stops at "b", so what happens to "c" does not matter.
    assert_eq!(transaction.scan(b"a", Some(b"z"), 2).unwrap().len(), 2);
    // Nor does the committed value of a key that it has overwritten itself.
    transaction.put("x", "mine").unwrap();
    assert_eq!(get(&mut transaction, "x").unwrap(), "mine");
    // An empty range contains nothing that could change.
    assert!(keys(&mut transaction, "x", "x").is_empty());
    assert!(keys(&mut transaction, "x", "c").is_empty());

    let mut other = db.begin(Serializable).unwrap();
    for key in ["b\0", "c", "x"] {
        other.put(key, "other").unwrap();
    }
    commit(other).unwrap();
    commit(transaction).unwrap();
    assert_eq!(current(&db, "x").unwrap(), "mine");
}

#[test]
fn a_change_to_the_last_key_of_a_limited_scan_is_a_conflict() {
    let db = database(&[("a", "1"), ("b", "2"), ("c", "3")]);
    let mut transaction = db.begin(Serializable).unwrap();
    assert_eq!(transaction.scan(b"a", None, 2).unwrap().len(), 2);
    transaction.put("sum", "3").unwrap();
    let mut other = db.begin(Serializable).unwrap();
    other.put("b", "20").unwrap();
    commit(other).unwrap();
    assert_conflict(commit(transaction));
}

#[test]
fn a_key_that_is_too_long_is_refused_right_away() {
    let db = database(&[]);
    let mut transaction = db.begin(Serializable).unwrap();
    let longest = vec![0; aegis_mvcc::MAX_KEY_LEN];
    transaction.put(longest.clone(), "v").unwrap();
    let too_long = [longest.as_slice(), b"x"].concat();
    let result = transaction.put(too_long.clone(), "v");
    assert!(matches!(result, Err(Error::InvalidArgument(_))));
    assert_eq!(transaction.get(&too_long).unwrap(), None);
    commit(transaction).unwrap();
    let mut check = db.begin(Serializable).unwrap();
    assert_eq!(check.get(&longest).unwrap(), Some(b"v".to_vec()));
}
