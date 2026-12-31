//! What the integration tests share.

#![allow(
    dead_code,
    unreachable_pub,
    reason = "each test file is a crate of its own and uses a different part of this one"
)]

use aegis_env::Rng;
use aegis_mvcc::{Database, Options, Result, Transaction};
use aegis_sim::SimDisk;

/// Sizes so small that versions of the same key are soon spread over several tables and
/// levels.
pub fn tiny_options() -> Options {
    Options {
        memtable_bytes: 1200,
        block_bytes: 128,
        table_bytes: 300,
        level0_compaction_files: 2,
        level0_stall_files: 3,
        level1_bytes: 900,
        level_multiplier: 2,
        ..Options::default()
    }
}

pub fn open(disk: &SimDisk, rng: &mut Rng) -> Result<Database<SimDisk>> {
    Database::open(disk.clone(), tiny_options(), rng.fork())
}

/// Reads a value that is known to be text.
pub fn get(transaction: &mut Transaction<'_, SimDisk>, key: &str) -> Option<String> {
    let value = transaction.get(key.as_bytes()).unwrap();
    value.map(|value| String::from_utf8(value).unwrap())
}

/// The keys in a range, if all of them are text.
pub fn keys(transaction: &mut Transaction<'_, SimDisk>, start: &str, end: &str) -> Vec<String> {
    let found = transaction.scan(start.as_bytes(), Some(end.as_bytes()), usize::MAX);
    let keys = found.unwrap().into_iter().map(|(key, _)| key);
    keys.map(|key| String::from_utf8(key).unwrap()).collect()
}

/// Few keys, so that transactions often meet, and with bytes that have to be escaped.
pub fn random_key(rng: &mut Rng) -> Vec<u8> {
    const KEYS: [&[u8]; 12] = [
        b"", b"a", b"a\0", b"a\0\0", b"a\0\x01", b"a\x01", b"a\xFF", b"ab", b"b", b"b\xFF", b"c",
        b"d",
    ];
    KEYS[rng.below(12) as usize].to_vec()
}

/// A range that may be empty or have no end.
pub fn random_range(rng: &mut Rng) -> (Vec<u8>, Option<Vec<u8>>) {
    let end = rng.chance(4, 5).then(|| random_key(rng));
    (random_key(rng), end)
}
