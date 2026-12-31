//! Checks that old versions really go away, and only when nobody needs them. That they are
//! never missed (`TX-5`) is checked by `interleavings.rs` as well.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

mod common;

use aegis_env::Rng;
use aegis_mvcc::{Database, Durability, Error, FILTER_PREFIX, Isolation, Options};
use aegis_sim::SimDisk;
use aegis_storage::Engine;

use common::{get, open, tiny_options};

const KEYS: u64 = 10;

fn key(n: u64) -> String {
    format!("key{}", n % KEYS)
}

/// Overwrites every key again and again, one per transaction.
fn overwrite(db: &Database<SimDisk>, commits: u64) {
    for n in 0..commits {
        let mut transaction = db.begin(Isolation::Serializable).unwrap();
        transaction.put(key(n), n.to_string()).unwrap();
        transaction.commit(Durability::Buffered).unwrap();
        db.run_background_step().unwrap();
    }
}

/// Closes the database and counts everything in the engine, including versions that no
/// transaction would see.
fn stored_entries(db: Database<SimDisk>, disk: &SimDisk) -> usize {
    while db.run_background_step().unwrap() {}
    drop(db);
    let options = Options {
        filter_prefix: FILTER_PREFIX,
        ..tiny_options()
    };
    let engine = Engine::open(disk.clone(), options, Rng::from_seed(1)).unwrap();
    engine.scan(&[], None).unwrap().count()
}

#[test]
fn old_versions_do_not_pile_up() {
    let mut rng = Rng::from_seed(1);
    let disk = SimDisk::new(rng.fork());
    let db = open(&disk, &mut rng).unwrap();
    overwrite(&db, 3000);
    let mut check = db.begin(Isolation::Snapshot).unwrap();
    for n in 2990..3000 {
        assert_eq!(get(&mut check, &key(n)).unwrap(), n.to_string());
    }
    drop(check);
    // The newest versions may still be waiting for a compaction.
    let stored = stored_entries(db, &disk);
    assert!(stored < 100, "{stored} entries for {KEYS} keys");
}

/// Overwrites the keys while an old transaction is open, and then `more` times after it has
/// ended. Returns the number of entries that are left.
fn entries_after_an_old_transaction(more: u64) -> usize {
    let mut rng = Rng::from_seed(1);
    let disk = SimDisk::new(rng.fork());
    let db = open(&disk, &mut rng).unwrap();
    overwrite(&db, 1000);
    let mut old = db.begin(Isolation::Serializable).unwrap();
    overwrite(&db, 2000);
    for n in 990..1000 {
        assert_eq!(get(&mut old, &key(n)).unwrap(), n.to_string());
    }
    old.put("x", "").unwrap();
    let result = old.commit(Durability::Buffered);
    assert!(matches!(result, Err(Error::Conflict)), "all keys changed");
    overwrite(&db, more);
    stored_entries(db, &disk)
}

/// Shows a limitation as well: versions that sank to a deep level while the transaction was
/// open stay there until a compaction comes by.
#[test]
fn an_open_transaction_keeps_what_it_can_see_and_everything_newer() {
    let right_after = entries_after_an_old_transaction(0);
    let later = entries_after_an_old_transaction(5000);
    println!("{right_after} entries right after, {later} later");
    assert!(right_after > 500);
    assert!(
        later < right_after,
        "new versions pile up although nobody needs them"
    );
}

#[test]
fn deleted_keys_leave_nothing_behind() {
    let mut rng = Rng::from_seed(1);
    let disk = SimDisk::new(rng.fork());
    let db = open(&disk, &mut rng).unwrap();
    for n in 0..1000 {
        for delete in [false, true] {
            let mut transaction = db.begin(Isolation::Serializable).unwrap();
            let key = format!("temporary {n}");
            if delete {
                transaction.delete(key).unwrap();
            } else {
                transaction.put(key, "x".repeat(20)).unwrap();
            }
            transaction.commit(Durability::Buffered).unwrap();
            db.run_background_step().unwrap();
        }
    }
    let mut check = db.begin(Isolation::Snapshot).unwrap();
    assert!(check.scan(b"", None, usize::MAX).unwrap().is_empty());
    drop(check);
    let stored = stored_entries(db, &disk);
    assert!(stored < 100, "{stored} entries for no keys at all");
}
