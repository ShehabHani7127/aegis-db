//! Runs many transactions at once in a random order, with compaction and crashes in
//! between. A simple model predicts every read and the outcome of every commit. This covers
//! `TX-1` to `TX-5`.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

mod common;

use std::collections::BTreeMap;

use aegis_env::Rng;
use aegis_mvcc::{Database, Durability, Error, Isolation, Timestamp, Transaction};
use aegis_sim::{Operation, SimDisk, check_serial_order};

use common::{open, random_key, random_range};

type Contents = BTreeMap<Vec<u8>, Vec<u8>>;

/// What the database should contain, and what it did so far.
struct Model {
    /// The contents after each commit. The first one is the empty database.
    states: Vec<(Timestamp, Contents)>,
    /// Commits up to this one have to survive a crash.
    durable: Timestamp,
    /// The last commit that wrote or deleted each key.
    last_write: BTreeMap<Vec<u8>, Timestamp>,
    last_timestamp: Timestamp,
    history: Vec<aegis_sim::Transaction>,
    time: u64,
}

/// An open transaction, and what it should see.
struct Client<'a> {
    transaction: Transaction<'a, SimDisk>,
    isolation: Isolation,
    /// Its snapshot, changed by its own writes.
    sees: Contents,
    /// Ranges it depends on. A single key is a range as well.
    reads: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    record: aegis_sim::Transaction,
}

/// What the runs went through, to make sure that they are not too gentle.
#[derive(Debug, Default)]
struct Coverage {
    commits: u64,
    read_only: u64,
    conflicts: u64,
    aborts: u64,
    crashes: u64,
    lost_commits: u64,
    collected_versions: u64,
}

/// The first key after `key`.
fn successor(key: &[u8]) -> Vec<u8> {
    [key, b"\0"].concat()
}

fn contains((start, end): &(Vec<u8>, Option<Vec<u8>>), key: &Vec<u8>) -> bool {
    key >= start && end.as_ref().is_none_or(|end| key < end)
}

impl Client<'_> {
    /// Performs a random operation and checks its result (`TX-1`).
    fn step(&mut self, rng: &mut Rng, next_value: u64) -> Result<(), Error> {
        let operation = match rng.below(10) {
            0..3 => {
                let key = random_key(rng);
                let found = self.transaction.get(&key)?;
                assert_eq!(found.as_ref(), self.sees.get(&key), "{key:?}");
                if !self.writes.contains_key(&key) {
                    self.reads.push((key.clone(), Some(successor(&key))));
                }
                Operation::Get { key, found }
            }
            3..5 => {
                let (start, end) = random_range(rng);
                let limit = [1, 2, 4, usize::MAX][rng.below(4) as usize];
                let found = self.transaction.scan(&start, end.as_deref(), limit)?;
                let range = (start.clone(), end.clone());
                let expected = self.sees.iter().filter(|(key, _)| contains(&range, key));
                let expected = expected.map(|(key, value)| (key.clone(), value.clone()));
                assert_eq!(found, expected.take(limit).collect::<Vec<_>>(), "{range:?}");
                let read_until = match found.last() {
                    Some((last, _)) if found.len() == limit => Some(successor(last)),
                    _ => end.clone(),
                };
                self.reads.push((start.clone(), read_until));
                Operation::Scan {
                    start,
                    end,
                    limit,
                    found,
                }
            }
            choice => {
                let key = random_key(rng);
                let value = (choice < 8).then(|| {
                    let padding = ".".repeat(rng.below(40) as usize);
                    format!("{next_value}{padding}").into_bytes()
                });
                match value.clone() {
                    Some(value) => {
                        self.transaction.put(key.clone(), value.clone())?;
                        self.sees.insert(key.clone(), value);
                    }
                    None => {
                        self.transaction.delete(key.clone())?;
                        self.sees.remove(&key);
                    }
                }
                self.writes.insert(key.clone(), value.clone());
                Operation::Write { key, value }
            }
        };
        self.record.operations.push(operation);
        Ok(())
    }
}

impl Model {
    fn new() -> Self {
        Self {
            states: vec![(0, Contents::new())],
            durable: 0,
            last_write: BTreeMap::new(),
            last_timestamp: 0,
            history: Vec::new(),
            time: 0,
        }
    }

    fn begin<'a>(&mut self, db: &'a Database<SimDisk>, isolation: Isolation) -> Client<'a> {
        let transaction = db.begin(isolation).unwrap();
        // Timestamps are never used twice, which everything else depends on.
        assert!(transaction.start_timestamp() > self.last_timestamp);
        self.last_timestamp = transaction.start_timestamp();
        Client {
            transaction,
            isolation,
            sees: self.states.last().unwrap().1.clone(),
            reads: Vec::new(),
            writes: BTreeMap::new(),
            record: aegis_sim::Transaction {
                started: self.time,
                ended: 0,
                timestamp: self.last_timestamp,
                operations: Vec::new(),
            },
        }
    }

    /// Whether the rules of `DESIGN.md` section 5.3 demand that this transaction aborts.
    fn must_abort(&self, client: &Client<'_>) -> bool {
        let start = client.transaction.start_timestamp();
        let mut changed = self.last_write.iter().filter(|(_, last)| **last > start);
        !client.writes.is_empty()
            && changed.any(|(key, _)| match client.isolation {
                Isolation::Snapshot => client.writes.contains_key(key),
                Isolation::Serializable => client.reads.iter().any(|range| contains(range, key)),
            })
    }

    /// Commits, and checks that the outcome is the right one.
    fn commit(
        &mut self,
        client: Client<'_>,
        durability: Durability,
        coverage: &mut Coverage,
    ) -> Result<(), Error> {
        let must_abort = self.must_abort(&client);
        let mut record = client.record;
        let result = client.transaction.commit(durability);
        match result {
            Err(Error::Conflict) => {
                assert!(must_abort, "aborted for no reason");
                coverage.conflicts += 1;
                return Ok(());
            }
            _ if must_abort && result.is_ok() => panic!("committed in spite of a conflict"),
            _ => {}
        }
        record.ended = self.time;
        if client.writes.is_empty() {
            assert_eq!(result.unwrap(), record.timestamp);
            self.history.push(record);
            coverage.read_only += 1;
        } else {
            // If the disk failed, the outcome is unknown. It is recorded like a commit, and
            // the check after the restart finds out.
            self.last_timestamp += 1;
            record.timestamp = self.last_timestamp;
            let mut contents = self.states.last().unwrap().1.clone();
            for (key, value) in client.writes {
                self.last_write.insert(key.clone(), self.last_timestamp);
                match value {
                    Some(value) => contents.insert(key, value),
                    None => contents.remove(&key),
                };
            }
            self.states.push((self.last_timestamp, contents));
            self.history.push(record);
            assert_eq!(result?, self.last_timestamp);
            coverage.commits += 1;
            if durability == Durability::Synced {
                self.durable = self.last_timestamp;
            }
        }
        Ok(())
    }

    /// Finds out which commits survived a restart. They must be the first ones, and
    /// complete.
    fn recover(&mut self, db: &Database<SimDisk>, coverage: &mut Coverage) {
        let mut probe = db.begin(Isolation::Snapshot).unwrap();
        // Timestamps go on right after the last commit.
        let last_commit = probe.start_timestamp() - 1;
        assert!(last_commit >= self.durable, "a durable commit is missing");
        let lost = self
            .states
            .extract_if(.., |(commit, _)| *commit > last_commit);
        coverage.lost_commits += lost.count() as u64;
        let (commit, contents) = self.states.last().unwrap();
        assert_eq!(*commit, last_commit);
        let found = probe.scan(b"", None, usize::MAX).unwrap();
        assert_eq!(&found.into_iter().collect::<Contents>(), contents);
        for key in contents.keys() {
            assert_eq!(probe.get(key).unwrap().as_ref(), contents.get(key));
        }
        self.durable = last_commit;
        self.last_timestamp = probe.start_timestamp();
        self.history
            .retain(|transaction| transaction.timestamp <= last_commit);
        // Whoever starts now is newer than all of them.
        self.last_write.clear();
    }
}

/// Runs a few clients until enough has happened or the disk fails.
fn run_clients(
    db: &Database<SimDisk>,
    model: &mut Model,
    isolation: Option<Isolation>,
    rng: &mut Rng,
    coverage: &mut Coverage,
) -> Result<(), Error> {
    let mut clients: Vec<Client<'_>> = Vec::new();
    for _ in 0..600 {
        model.time += 1;
        if clients.len() < 5 && rng.chance(1, 3) {
            let either = [Isolation::Snapshot, Isolation::Serializable];
            let isolation = isolation.unwrap_or(either[rng.below(2) as usize]);
            clients.push(model.begin(db, isolation));
            continue;
        }
        if clients.is_empty() || rng.chance(1, 10) {
            db.run_background_step()?;
            continue;
        }
        let chosen = rng.below(clients.len() as u64) as usize;
        match rng.below(20) {
            // The first client is often left alone, so that some transactions get old.
            0..5 if chosen > 0 || rng.chance(1, 5) => {
                let durability = if rng.chance(1, 2) {
                    Durability::Synced
                } else {
                    Durability::Buffered
                };
                model.commit(clients.remove(chosen), durability, coverage)?;
            }
            5 => {
                clients.remove(chosen).transaction.abort();
                coverage.aborts += 1;
            }
            _ => clients[chosen].step(rng, model.time)?,
        }
    }
    Ok(())
}

/// Returns the history of the transactions that committed and were not lost.
fn run(
    seed: u64,
    isolation: Option<Isolation>,
    coverage: &mut Coverage,
) -> Vec<aegis_sim::Transaction> {
    println!("seed {seed}, {isolation:?}");
    let mut rng = Rng::from_seed(seed);
    let disk = SimDisk::new(rng.fork());
    let mut model = Model::new();
    for _ in 0..4 {
        let db = open(&disk, &mut rng).unwrap();
        model.recover(&db, coverage);
        // Either the machine loses power, or only the program dies.
        let killed = rng.chance(1, 3);
        if rng.chance(2, 3) {
            let operation = disk.operations() + rng.below(400);
            if killed {
                disk.kill_at(operation);
            } else {
                disk.crash_at(operation);
            }
        }
        match run_clients(&db, &mut model, isolation, &mut rng, coverage) {
            Ok(()) if killed => disk.kill(),
            Ok(()) => disk.crash(),
            Err(error) => assert!(disk.is_crashed(), "{error}"),
        }
        coverage.crashes += 1;
        coverage.collected_versions += db.stats().map_or(0, |stats| stats.filtered_entries);
        drop(db);
        disk.restart();
    }
    let db = open(&disk, &mut rng).unwrap();
    model.recover(&db, coverage);
    model.history
}

#[test]
fn serializable_transactions_run_as_if_one_after_the_other() {
    let mut coverage = Coverage::default();
    for seed in 0..150 {
        let history = run(seed, Some(Isolation::Serializable), &mut coverage);
        if let Err(violation) = check_serial_order(&history) {
            panic!("TX-2: {violation}");
        }
    }
    println!("{coverage:#?}");
    for (count, minimum) in [
        (coverage.commits, 10_000),
        (coverage.read_only, 1000),
        (coverage.conflicts, 5000),
        (coverage.aborts, 1000),
        (coverage.crashes, 500),
        (coverage.lost_commits, 100),
        (coverage.collected_versions, 5000),
    ] {
        assert!(count >= minimum, "{coverage:#?}");
    }
}

/// The model checks each transaction on its own, whatever the others do.
#[test]
fn isolation_levels_can_be_mixed() {
    for seed in 0..50 {
        run(seed, None, &mut Coverage::default());
    }
}

/// Tests the checker: snapshot isolation is not serializable, and it has to notice.
#[test]
fn snapshot_isolation_is_not_serializable() {
    let is_serializable = |seed| {
        let history = run(seed, Some(Isolation::Snapshot), &mut Coverage::default());
        check_serial_order(&history).is_ok()
    };
    let violations = (0..50).filter(|seed| !is_serializable(*seed)).count();
    println!("{violations} of 50 histories are not serializable");
    assert!(violations > 25);
}
