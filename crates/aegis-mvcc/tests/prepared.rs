//! Commits in separate steps, as the shards of a cluster will do in M5: many transactions are
//! prepared at the same time, and their versions are written some time after their commit
//! timestamps were chosen.

#![allow(clippy::unwrap_used, reason = "in a test, a panic is a failure")]

mod common;

use aegis_env::Rng;
use aegis_mvcc::{
    Durability, Error, FILTER_PREFIX, Isolation, LockTable, Options, ReadSet, Snapshot, Timestamp,
    Writes,
};
use aegis_sim::{Operation, SimDisk, SimFile, check_serial_order};
use aegis_storage::{Engine, WriteBatch};

use common::{random_key, random_range, tiny_options};

const SHARD: u32 = 3;

/// A rule that the test leaves out on purpose, to see that it is needed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlantedBug {
    /// Readers do not care about locks.
    ReadPastLocks,
    /// Transactions check their reads, but do not lock them.
    NoReadLocks,
    /// The commit timestamp is chosen before the transaction is prepared.
    EarlyTimestamp,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Running,
    Prepared,
    /// The outcome is certain and the client knows it, but the versions are not written yet.
    Committed(Timestamp),
}

struct Client {
    start: Timestamp,
    stage: Stage,
    reads: ReadSet,
    writes: Writes,
    early_timestamp: Option<Timestamp>,
    record: aegis_sim::Transaction,
}

struct Shard {
    engine: Engine<SimDisk>,
    locks: LockTable,
    last_timestamp: Timestamp,
    bug: Option<PlantedBug>,
    time: u64,
    history: Vec<aegis_sim::Transaction>,
    coverage: Coverage,
}

#[derive(Debug, Default)]
struct Coverage {
    commits: u64,
    refused: u64,
    blocked_reads: u64,
    /// How many transactions were prepared at the same time, at most.
    prepared_at_once: usize,
}

impl Shard {
    fn new(rng: &mut Rng, bug: Option<PlantedBug>) -> Self {
        let options = Options {
            filter_prefix: FILTER_PREFIX,
            ..tiny_options()
        };
        let disk = SimDisk::new(rng.fork());
        Self {
            engine: Engine::open(disk, options, rng.fork()).unwrap(),
            locks: LockTable::default(),
            last_timestamp: 0,
            bug,
            time: 0,
            history: Vec::new(),
            coverage: Coverage::default(),
        }
    }

    fn next_timestamp(&mut self) -> Timestamp {
        self.last_timestamp += 1;
        self.last_timestamp
    }

    fn snapshot(&self, timestamp: Timestamp) -> Snapshot<SimFile> {
        Snapshot::new(self.engine.read_view().unwrap(), SHARD, timestamp)
    }

    fn begin(&mut self) -> Client {
        let start = self.next_timestamp();
        Client {
            start,
            stage: Stage::Running,
            reads: ReadSet::default(),
            writes: Writes::new(),
            early_timestamp: None,
            record: aegis_sim::Transaction {
                started: self.time,
                ended: 0,
                timestamp: start,
                operations: Vec::new(),
            },
        }
    }

    /// Reads or writes something. Transactions write each key at the end, so that they never
    /// read their own writes.
    fn operate(&mut self, client: &mut Client, rng: &mut Rng) {
        let ignore_locks = self.bug == Some(PlantedBug::ReadPastLocks);
        match rng.below(4) {
            0 => {
                let key = random_key(rng);
                if self.locks.blocks_get(&key, client.start).is_some() && !ignore_locks {
                    // The client has to wait, so this step achieves nothing.
                    self.coverage.blocked_reads += 1;
                    return;
                }
                let found = self.snapshot(client.start).get(&key).unwrap();
                client.reads.add_key(key.clone());
                client.record.operations.push(Operation::Get { key, found });
            }
            1 => {
                let (start, end) = random_range(rng);
                let blocked = self.locks.blocks_scan(&start, end.as_deref(), client.start);
                if blocked.is_some() && !ignore_locks {
                    self.coverage.blocked_reads += 1;
                    return;
                }
                let found = self.snapshot(client.start).scan(&start, end.as_deref());
                let found = found.unwrap().map(Result::unwrap).collect();
                client.reads.add_range(start.clone(), end.clone());
                client.record.operations.push(Operation::Scan {
                    start,
                    end,
                    limit: usize::MAX,
                    found,
                });
            }
            _ => {
                let value = rng.chance(3, 4).then(|| self.time.to_string().into_bytes());
                client.writes.insert(random_key(rng), value);
            }
        }
    }

    /// Moves a transaction on towards its commit. Returns `false` when it is over.
    fn advance(&mut self, client: &mut Client, rng: &mut Rng) -> bool {
        match client.stage {
            Stage::Running if client.writes.is_empty() => {
                client.record.ended = self.time;
                self.history.push(client.record.clone());
                false
            }
            Stage::Running => {
                if self.bug == Some(PlantedBug::EarlyTimestamp) && client.early_timestamp.is_none()
                {
                    client.early_timestamp = Some(self.next_timestamp());
                    return true;
                }
                let prepared = self.prepare(client);
                match prepared {
                    Ok(()) => client.stage = Stage::Prepared,
                    Err(Error::Conflict) => self.coverage.refused += 1,
                    Err(error) => panic!("{error}"),
                }
                prepared.is_ok()
            }
            Stage::Prepared if rng.chance(1, 8) => {
                self.locks.abort(client.start);
                false
            }
            Stage::Prepared => {
                let early = client.early_timestamp;
                let timestamp = early.unwrap_or_else(|| self.next_timestamp());
                client.stage = Stage::Committed(timestamp);
                client.record.timestamp = timestamp;
                client.record.ended = self.time;
                let writes = client.writes.clone().into_iter();
                let writes = writes.map(|(key, value)| Operation::Write { key, value });
                client.record.operations.extend(writes);
                self.history.push(client.record.clone());
                true
            }
            Stage::Committed(timestamp) => {
                let mut batch = WriteBatch::new();
                self.locks
                    .commit(SHARD, client.start, timestamp, &mut batch);
                assert_eq!(batch.len(), client.writes.len());
                self.engine.write(&batch, Durability::Buffered).unwrap();
                self.coverage.commits += 1;
                false
            }
        }
    }

    fn prepare(&mut self, client: &Client) -> Result<(), Error> {
        let snapshot = self.snapshot(client.start);
        let (mut reads, writes) = (client.reads.clone(), client.writes.clone());
        if self.bug == Some(PlantedBug::NoReadLocks) {
            let mut nobody = LockTable::default();
            nobody.prepare(&snapshot, Isolation::Serializable, reads, writes.clone())?;
            reads = ReadSet::default();
        }
        self.locks
            .prepare(&snapshot, Isolation::Serializable, reads, writes)
    }
}

fn run(seed: u64, bug: Option<PlantedBug>, total: &mut Coverage) -> Result<(), String> {
    let mut rng = Rng::from_seed(seed);
    let mut shard = Shard::new(&mut rng, bug);
    let mut clients: Vec<Client> = Vec::new();
    for time in 0..1500 {
        shard.time = time;
        if clients.is_empty() || (clients.len() < 6 && rng.chance(1, 2)) {
            clients.push(shard.begin());
            continue;
        }
        let chosen = rng.below(clients.len() as u64) as usize;
        let client = &mut clients[chosen];
        if client.stage == Stage::Running && rng.chance(3, 4) {
            shard.operate(client, &mut rng);
        } else if !shard.advance(client, &mut rng) {
            clients.remove(chosen);
        }
        let prepared = clients
            .iter()
            .filter(|client| client.stage != Stage::Running);
        total.prepared_at_once = total.prepared_at_once.max(prepared.count());
    }
    total.commits += shard.coverage.commits;
    total.refused += shard.coverage.refused;
    total.blocked_reads += shard.coverage.blocked_reads;
    check_serial_order(&shard.history).map_err(|error| format!("seed {seed}: {error}"))
}

#[test]
fn overlapping_commits_are_serializable() {
    let mut coverage = Coverage::default();
    for seed in 0..200 {
        run(seed, None, &mut coverage).unwrap();
    }
    println!("{coverage:#?}");
    assert!(coverage.commits > 5000, "{coverage:#?}");
    assert!(coverage.refused > 5000, "{coverage:#?}");
    assert!(coverage.blocked_reads > 1000, "{coverage:#?}");
    assert!(coverage.prepared_at_once >= 4, "{coverage:#?}");
}

/// Tests the test: without any one of these rules, the result is wrong.
#[test]
fn every_rule_is_needed() {
    for bug in [
        PlantedBug::ReadPastLocks,
        PlantedBug::NoReadLocks,
        PlantedBug::EarlyTimestamp,
    ] {
        let result = (0..200).try_for_each(|seed| run(seed, Some(bug), &mut Coverage::default()));
        let error = result.expect_err(&format!("nobody notices {bug:?}"));
        println!("{bug:?}: {error}");
    }
}
