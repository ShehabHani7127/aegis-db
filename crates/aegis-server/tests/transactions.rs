//! Runs transactions in real threads, which the simulator does not do.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;

use aegis_env::Rng;
use aegis_mvcc::{Database, Durability, Error, Isolation, Options, Result, Transaction};
use aegis_server::OsDisk;

const ACCOUNTS: u64 = 20;
const TOTAL: u64 = ACCOUNTS * 100;
const TELLERS: u64 = 4;
const TRANSFERS: u64 = 2000;

fn open(test: &str, seed: u64) -> Database<OsDisk> {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(test);
    if seed == 0 && path.exists() {
        fs::remove_dir_all(&path).unwrap();
    }
    let options = Options {
        memtable_bytes: 32 << 10,
        table_bytes: 16 << 10,
        level1_bytes: 64 << 10,
        ..Options::default()
    };
    Database::open(OsDisk::open(path).unwrap(), options, Rng::from_seed(seed)).unwrap()
}

fn account(n: u64) -> String {
    format!("account/{n:02}")
}

fn balance(value: &[u8]) -> u64 {
    std::str::from_utf8(value).unwrap().parse().unwrap()
}

/// The sum of all accounts in one snapshot.
fn total(transaction: &mut Transaction<'_, OsDisk>) -> u64 {
    let accounts = transaction.scan(b"account/", Some(b"account0"), usize::MAX);
    accounts
        .unwrap()
        .iter()
        .map(|(_, value)| balance(value))
        .sum()
}

fn transfer(db: &Database<OsDisk>, rng: &mut Rng, durability: Durability) -> Result<()> {
    let (from, to) = (account(rng.below(ACCOUNTS)), account(rng.below(ACCOUNTS)));
    let mut transaction = db.begin(Isolation::Serializable)?;
    let available = balance(&transaction.get(from.as_bytes())?.unwrap());
    let amount = rng.below(available + 1);
    transaction.put(from, (available - amount).to_string())?;
    // If both are the same account, this sees the write above.
    let other = balance(&transaction.get(to.as_bytes())?.unwrap());
    transaction.put(to, (other + amount).to_string())?;
    transaction.commit(durability).map(|_| ())
}

#[test]
fn money_is_neither_created_nor_destroyed() {
    let db = &open("bank", 0);
    let mut setup = db.begin(Isolation::Serializable).unwrap();
    for n in 0..ACCOUNTS {
        setup.put(account(n), "100").unwrap();
    }
    setup.commit(Durability::Synced).unwrap();

    let (done, conflicts, audits) = (
        &AtomicBool::new(false),
        &AtomicU64::new(0),
        &AtomicU64::new(0),
    );
    thread::scope(|scope| {
        let teller = |seed: u64| {
            let mut rng = Rng::from_seed(seed);
            for n in 0..TRANSFERS {
                let durability = if n % 100 == 0 {
                    Durability::Synced
                } else {
                    Durability::Buffered
                };
                while let Err(error) = transfer(db, &mut rng, durability) {
                    assert!(matches!(error, Error::Conflict), "{error}");
                    conflicts.fetch_add(1, Ordering::Relaxed);
                }
            }
        };
        let audit = || {
            while !done.load(Ordering::Relaxed) {
                let mut transaction = db.begin(Isolation::Snapshot).unwrap();
                assert_eq!(total(&mut transaction), TOTAL);
                // The same snapshot still has the same total a little later.
                thread::yield_now();
                assert_eq!(total(&mut transaction), TOTAL);
                audits.fetch_add(1, Ordering::Relaxed);
            }
        };
        let compact = || {
            while !done.load(Ordering::Relaxed) {
                if !db.run_background_step().unwrap() {
                    thread::yield_now();
                }
            }
        };
        scope.spawn(audit);
        scope.spawn(compact);
        let tellers: Vec<_> = (0..TELLERS)
            .map(|n| scope.spawn(move || teller(n)))
            .collect();
        let results: Vec<_> = tellers.into_iter().map(|teller| teller.join()).collect();
        // Let the other threads finish even if a teller failed.
        done.store(true, Ordering::Relaxed);
        assert!(results.iter().all(|result| result.is_ok()));
    });
    println!(
        "{conflicts:?} conflicts, {audits:?} audits, {:?}",
        db.stats().unwrap()
    );
    assert!(audits.load(Ordering::Relaxed) > 0);
    assert_eq!(
        total(&mut db.begin(Isolation::Serializable).unwrap()),
        TOTAL
    );
}

#[test]
fn transactions_are_still_there_after_opening_the_database_again() {
    for round in 0..3 {
        let db = open("reopen_transactions", round);
        let mut transaction = db.begin(Isolation::Serializable).unwrap();
        let found = transaction.get(b"round").unwrap();
        assert_eq!(
            found,
            (round > 0).then(|| (round - 1).to_string().into_bytes())
        );
        transaction.put("round", round.to_string()).unwrap();
        transaction.commit(Durability::Synced).unwrap();
    }
}
