//! Raft, the storage engine and a state machine in a hostile world. The simulator decides from a
//! seed what goes wrong and when.
#![allow(clippy::unwrap_used, reason = "tests with helper functions")]

mod kv;
mod rules;

use std::collections::BTreeSet;
use std::ops::Range;
use std::panic::catch_unwind;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aegis_env::{Fatal, NodeId, Rng, Time};
use aegis_raft::{Body, Bug, Config, Entry, Message, Position, Raft, Role, Stored};
use aegis_sim::{
    Boot, Faults, History, SimDisk, Simulation, Stats, Trace, Tracing, Verdict, first_difference,
    run_seeds,
};
use aegis_storage::Options;
use kv::{Client, Kv, Program, Server, Votes, Workload};
use rules::{Counts, Rules};

/// The correct program passes with all of these seeds. Planted bugs have to be found with the
/// same ones. Otherwise a seed at which the test itself is wrong could count as a find.
const SEEDS: Range<u64> = 0..2_000;

/// Checker steps for each key.
const BUDGET: u64 = 1_000_000;

/// A mistake to make on purpose.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mistake {
    InRaft(Bug),
    /// The state machine executes a command again if a client asks twice.
    NoSessions,
}

struct Run {
    trace: Trace,
    stats: Stats,
    counts: Counts,
    history: History,
    verdict: Verdict,
}

/// Runs a cluster in a hostile world, waits until the world is peaceful again, reads everything
/// one last time, and checks what the clients saw. The rules of Raft are checked after every
/// single event.
fn run(seed: u64, mistake: Option<Mistake>, tracing: Tracing) -> Run {
    let mut rng = Rng::from_seed(seed);
    let servers = if rng.chance(1, 2) { 3 } else { 5 };
    let faults = Faults::random(&mut rng, servers as usize);
    let workload = Workload {
        servers,
        clients: rng.range(1..6) as u32,
        operations: 40,
        keys: rng.range(1..4),
        writes: rng.range(2..9),
        repeat: rng.range(20..200),
        patience: [50, 500, 5_000][rng.below(3) as usize],
        rest: if rng.chance(1, 2) { 0 } else { 200 },
    };
    let mut hunter = rng.chance(1, 2).then(|| rng.fork());
    let settings = Settings::random(&mut rng, servers, mistake);
    let mut cluster = Cluster::new(rng.fork(), &settings, faults, tracing);
    for _ in 0..workload.clients {
        cluster.add_client(workload, &mut rng);
    }
    if let Some(hunter) = &mut hunter {
        for _ in 0..20 {
            cluster.run_for(hunter.range(10..600));
            cluster.hunt(hunter);
        }
    } else {
        cluster.run_for(6_000);
    }

    // A server can be down for three more seconds.
    cluster.simulation.calm();
    cluster.run_for(4_000);
    // Without faults, everything has to work again, but not at once. A server that comes back can
    // know a later term than the leader. Then the leader steps down, and there is an election. So
    // this client never gives up, and `finish` decides what is too long.
    let before = cluster.history.lock().unwrap().answers();
    let only_reads = Workload {
        operations: 12,
        writes: 0,
        patience: u64::from(u32::MAX),
        rest: 50,
        ..workload
    };
    cluster.add_client(only_reads, &mut rng);
    cluster.finish();
    let history = cluster.history.lock().unwrap().clone();
    let answers = history.answers() - before;
    assert!(answers >= 12, "only {answers} answers without any faults");
    Run {
        trace: cluster.simulation.trace().clone(),
        stats: cluster.simulation.stats().clone(),
        counts: cluster.rules.counts,
        verdict: history.check(BUDGET),
        history,
    }
}

/// Servers, clients, and somebody who watches them.
struct Cluster {
    simulation: Simulation<Program<SimDisk>>,
    servers: u32,
    clients: u32,
    history: Arc<Mutex<History>>,
    rules: Rules,
}

impl Cluster {
    fn new(rng: Rng, settings: &Settings, faults: Faults, tracing: Tracing) -> Self {
        let servers = settings.timeouts.len() as u32;
        let mut simulation = Simulation::new(rng, faults, tracing);
        let votes = Votes::default();
        for _ in 0..servers {
            let settings = settings.clone();
            let votes = Arc::clone(&votes);
            simulation.add_server(move |boot| settings.start(boot, &votes));
        }
        Self {
            simulation,
            servers,
            clients: 0,
            history: Arc::default(),
            rules: Rules::default(),
        }
    }

    fn add_client(&mut self, workload: Workload, rng: &mut Rng) {
        let client = Client::new(self.clients, workload, rng.fork(), &self.history);
        self.clients += 1;
        self.simulation
            .add_client(Program::Client(Box::new(client)));
    }

    /// Runs for this many milliseconds, and checks the rules after every event.
    fn run_for(&mut self, milliseconds: u64) {
        let (rules, servers) = (&mut self.rules, self.servers);
        self.simulation
            .run_for(Duration::from_millis(milliseconds), |simulation| {
                for server in running(simulation, servers) {
                    let replica = &server.replica;
                    let state = || server.chain();
                    rules.check(server.life, replica.raft(), replica.applied(), state);
                }
                rules.check_leaders(running(simulation, servers).map(raft));
            });
    }

    /// Waits until all clients are done and all servers have the same state.
    fn finish(&mut self) {
        let done = |cluster: &Self| {
            let clients = cluster.servers..cluster.servers + cluster.clients;
            clients.map(NodeId).all(|id| {
                matches!(cluster.simulation.program(id),
                    Some(Program::Client(client)) if client.is_done())
            })
        };
        let mut seconds = 0;
        while !done(self) {
            assert!(seconds < 60, "a client is stuck");
            self.run_for(1_000);
            seconds += 1;
        }
        // The followers learn from the next heartbeat what is committed.
        self.run_for(1_000);
        let mut leaders = BTreeSet::new();
        for raft in running(&self.simulation, self.servers).map(raft) {
            let (id, last) = (raft.id(), self.rules.last_committed());
            assert_eq!(raft.applied(), last, "{id} does not catch up");
            leaders.insert(raft.leader());
        }
        assert_eq!(leaders.len(), 1, "{leaders:?}");
        let running = running(&self.simulation, self.servers).count();
        assert_eq!(running, self.servers as usize, "somebody is still down");
    }

    /// Attacks the leader. Random faults rarely hit the right server at the right time.
    fn hunt(&mut self, rng: &mut Rng) {
        let rafts = running(&self.simulation, self.servers).map(raft);
        let leaders = rafts.filter(|raft| raft.role() == Role::Leader);
        let Some(leader) = leaders.max_by_key(|raft| raft.term()).map(Raft::id) else {
            return;
        };
        // In a larger group, one of the others stays on its side. The clients can still reach
        // it, so it may go on for a while without knowing that it was replaced.
        let friend = NodeId(rng.below(self.servers.into()) as u32);
        let others = (0..self.servers).map(NodeId);
        let others = others.filter(|&id| id != leader && (self.servers == 3 || id != friend));
        let duration = Duration::from_millis(rng.range(50..1_500));
        match rng.below(5) {
            0 | 1 => {
                let links = others.flat_map(|id| [(leader, id), (id, leader)]);
                self.simulation.cut(links, duration);
            }
            2 => self.simulation.cut(others.map(|id| (leader, id)), duration),
            3 => self.simulation.power_failure(leader),
            _ => self.simulation.kill(leader),
        }
    }
}

/// The servers that are not down.
fn running(
    simulation: &Simulation<Program<SimDisk>>,
    servers: u32,
) -> impl Iterator<Item = &Server<SimDisk>> + Clone {
    (0..servers).filter_map(|id| match simulation.program(NodeId(id)) {
        Some(Program::Server(server)) => Some(&**server),
        _ => None,
    })
}

fn raft(server: &Server<SimDisk>) -> &Raft {
    server.replica.raft()
}

/// Everything about the servers that is different in each run.
#[derive(Clone)]
struct Settings {
    /// The election timeout of each server, in milliseconds.
    timeouts: Vec<u64>,
    leader_timeout: Duration,
    heartbeat: Duration,
    append: usize,
    in_flight: u64,
    chunk: usize,
    log: usize,
    storage: Options,
    mistake: Option<Mistake>,
}

impl Settings {
    fn random(rng: &mut Rng, servers: u32, mistake: Option<Mistake>) -> Self {
        // Safety must not depend on the timeouts, so the servers need not agree on them.
        let shortest = [20, 50, 200][rng.below(3) as usize];
        let shortest = rng.range(shortest..3 * shortest);
        let uneven = rng.chance(1, 2);
        let timeouts = (0..servers).map(|_| {
            let factor = if uneven { rng.range(1..6) } else { 1 };
            shortest * factor
        });
        let timeouts = timeouts.collect();
        let patience = [1, 5, 50][rng.below(3) as usize];
        let leader_timeout = Duration::from_millis(shortest * patience);
        let heartbeat = Duration::from_millis(shortest) / rng.range(3..7) as u32;
        let mut pick = |values: [usize; 3]| values[rng.below(3) as usize];
        Self {
            timeouts,
            leader_timeout,
            heartbeat,
            append: pick([1, 100, 100_000]),
            in_flight: pick([1, 10, 1_000]) as u64,
            chunk: pick([20, 200, 100_000]),
            log: pick([100, 2_000, 1_000_000]),
            storage: Options {
                memtable_bytes: pick([1_000, 10_000, 1_000_000]),
                block_bytes: 256,
                table_bytes: 1_000,
                level0_compaction_files: 2,
                level0_stall_files: 4,
                level1_bytes: 4_000,
                level_multiplier: 3,
                ..Options::default()
            },
            mistake,
        }
    }

    fn start(&self, boot: Boot, votes: &Votes) -> Result<Program<SimDisk>, Fatal> {
        let mut config = Config::new(boot.id, (0..).take(self.timeouts.len()).map(NodeId));
        config.election_timeout = Duration::from_millis(self.timeouts[boot.id.0 as usize]);
        config.leader_timeout = self.leader_timeout;
        config.heartbeat_interval = self.heartbeat;
        config.max_append_bytes = self.append;
        config.max_in_flight = self.in_flight;
        config.chunk_bytes = self.chunk;
        config.max_log_bytes = self.log;
        if let Some(Mistake::InRaft(bug)) = self.mistake {
            config.bug = Some(bug);
        }
        let machine = Kv {
            sessions: self.mistake != Some(Mistake::NoSessions),
        };
        let storage = self.storage.clone();
        let server = Server::start(boot.disk, storage, config, machine, boot.rng, votes)?;
        Ok(Program::Server(Box::new(server)))
    }
}

#[test]
fn a_correct_cluster_survives_everything() {
    let mut stats = Stats::default();
    let mut counts = Counts::default();
    let (mut calls, mut answers) = (0, 0);
    let test = "-p aegis-cluster --test chaos a_correct_cluster";
    let enough = run_seeds(test, SEEDS, |seed, tracing| {
        let run = run(seed, None, tracing);
        // "Unknown" is not good enough.
        assert!(run.verdict == Verdict::Linearizable, "{}", run.verdict);
        stats += &run.stats;
        counts += &run.counts;
        calls += run.history.calls();
        answers += run.history.answers();
    });
    println!("{calls} calls, {answers} answers, {counts:#?}, {stats:#?}");
    if !enough {
        return;
    }
    // A test that is too gentle proves nothing.
    assert_eq!(stats.most_down, 5, "all servers were down at the same time");
    for (what, count, minimum) in [
        ("answers", answers as u64, 100_000),
        ("leaders", counts.leaders, 5_000),
        ("committed entries", counts.committed, 50_000),
        ("removed entries", counts.conflicts, 500),
        ("installed snapshots", counts.snapshots, 2_000),
        ("leaders that stepped down", counts.step_downs, 1_000),
        ("old leaders next to a new one", counts.rivals, 200),
        ("lost messages", stats.messages_lost, 100_000),
        ("blocked messages", stats.messages_blocked, 100_000),
        ("duplicated messages", stats.messages_duplicated, 100_000),
        ("overtaken messages", stats.messages_overtaken, 100_000),
        ("partitions", stats.partitions, 2_000),
        ("power failures", stats.power_failures, 2_000),
        ("kills", stats.kills, 2_000),
    ] {
        assert!(count >= minimum, "only {count} {what}, expected {minimum}");
    }
}

/// If the tests could not find these, their silence about a correct program would mean nothing.
macro_rules! planted_bugs_are_found {
    ($($name:ident: $mistake:expr,)*) => {
        $(#[test]
        fn $name() {
            let found = SEEDS.into_iter().find_map(|seed| {
                // Many mistakes break an invariant, and then something panics.
                match catch_unwind(|| run(seed, Some($mistake), Tracing::Hash).verdict) {
                    Ok(Verdict::Violation(text)) => Some((seed, text)),
                    Ok(_) => None,
                    Err(panic) => Some((seed, match panic.downcast::<String>() {
                        Ok(text) => *text,
                        Err(_) => "another panic".to_owned(),
                    })),
                }
            });
            println!("{:?} was found by {found:?}", $mistake);
            assert!(found.is_some(), "nobody noticed {:?}", $mistake);
        })*
    };
}

planted_bugs_are_found! {
    a_majority_that_is_too_small_is_found: Mistake::InRaft(Bug::SmallMajority),
    voting_twice_is_found: Mistake::InRaft(Bug::VoteTwice),
    counting_a_vote_twice_is_found: Mistake::InRaft(Bug::CountVotesTwice),
    a_vote_for_an_outdated_log_is_found: Mistake::InRaft(Bug::VoteForOldLogs),
    committing_old_terms_by_counting_is_found: Mistake::InRaft(Bug::CommitOldTerms),
    removing_too_many_entries_is_found: Mistake::InRaft(Bug::TruncateAlways),
    a_missing_check_of_the_log_is_found: Mistake::InRaft(Bug::SkipLogCheck),
    trust_in_old_answers_is_found: Mistake::InRaft(Bug::TrustOldAnswers),
    a_missing_sync_is_found: Mistake::InRaft(Bug::NoSync),
    sending_before_writing_is_found: Mistake::InRaft(Bug::SendBeforeWrite),
    reading_without_asking_is_found: Mistake::InRaft(Bug::ReadWithoutAsking),
    reading_too_early_is_found: Mistake::InRaft(Bug::ReadTooEarly),
    a_wrong_log_after_a_snapshot_is_found: Mistake::InRaft(Bug::KeepWrongLog),
    executing_a_command_twice_is_found: Mistake::NoSessions,
}

/// No simulation can find the last planted bug, because a leader of ours never sends the message
/// that it needs: a probe always contains the first entry that may be different, and this
/// removes everything wrong from the log. The rule is needed all the same, since a follower must
/// not rely on how its leader was written. So this test writes the message by hand.
#[test]
fn committing_unconfirmed_entries_is_found() {
    let commit = |bug| {
        let mut config = Config::new(NodeId(0), (0..3).map(NodeId));
        config.bug = bug;
        let mut follower = Raft::new(config, Stored::default(), Rng::from_seed(0)).unwrap();
        let at = |term, index| Position { term, index };
        let mut receive = |from, term, previous, commit, entries: &[Position]| {
            let entries = entries.iter().map(|&position| Entry {
                position,
                command: None,
            });
            let body = Body::Append {
                round: 1,
                previous,
                commit,
                entries: entries.collect(),
            };
            follower.receive(Time::default(), NodeId(from), Message { term, body });
        };
        // The second entry of the first leader never reaches a majority.
        receive(1, 1, at(0, 0), 0, &[at(1, 1), at(1, 2)]);
        // The next leader has committed another second entry, but does not send it yet.
        receive(2, 2, at(1, 1), 2, &[]);
        follower.commit()
    };
    assert_eq!(commit(None), 1);
    assert_eq!(commit(Some(Bug::CommitUnconfirmed)), 2);
}

#[test]
fn the_same_seed_gives_the_same_trace_byte_for_byte() {
    for seed in 0..20 {
        let [first, second] = [(); 2].map(|()| run(seed, None, Tracing::Keep).trace);
        let difference = first_difference(first.text(), second.text());
        assert_eq!(difference, None, "seed {seed}");
    }
}

/// These numbers come from runs on Linux, macOS and Windows.
///
/// If you have changed the simulator, the storage engine, Raft or this test, the new numbers are
/// fine. If not, then something depends on the machine, and this test has found a bug.
#[test]
fn the_trace_is_the_same_on_every_machine() {
    let hashes = [0, 1, 2, 3].map(|seed| run(seed, None, Tracing::Hash).trace.hash());
    let hashes = hashes.map(|hash| format!("{hash:016x}"));
    let expected = [
        "9e9db972e97b5e73",
        "f086ae5e65da83e3",
        "7c9e5da575e2a042",
        "db41e1e1696a77c4",
    ];
    assert_eq!(hashes, expected);
}

/// Safety alone is easy: a cluster that never answers makes no mistakes. As long as a majority
/// is running, there must be progress.
#[test]
fn crashes_of_a_minority_do_not_stop_the_cluster() {
    let test = "-p aegis-cluster --test chaos crashes_of_a_minority";
    run_seeds(test, 0..50, |seed, tracing| {
        let mut rng = Rng::from_seed(seed);
        let servers = if rng.chance(1, 2) { 3 } else { 5 };
        let faults = Faults {
            power_failures: Some(Duration::from_secs(2)),
            kills: Some(Duration::from_secs(2)),
            sync_failures: Some(Duration::from_secs(5)),
            max_down: servers as usize / 2,
            ..Faults::NONE
        };
        let mut settings = Settings::random(&mut rng, servers, None);
        settings.timeouts = vec![500; servers as usize];
        settings.heartbeat = Duration::from_millis(100);
        let mut cluster = Cluster::new(rng.fork(), &settings, faults, tracing);
        let workload = Workload {
            servers,
            clients: 3,
            operations: u32::MAX,
            keys: 3,
            writes: 5,
            repeat: 100,
            patience: 1_000_000,
            rest: 200,
        };
        for _ in 0..workload.clients {
            cluster.add_client(workload, &mut rng);
        }
        let (mut answers, mut pause) = (0, 0);
        for _ in 0..300 {
            cluster.run_for(100);
            let new = cluster.history.lock().unwrap().answers();
            pause = if new > answers { 0 } else { pause + 100 };
            // An election takes up to a second, and the next leader can crash as well.
            assert!(pause <= 4_000, "no answer for {pause} ms");
            answers = new;
        }
        let verdict = cluster.history.lock().unwrap().check(BUDGET);
        assert!(verdict == Verdict::Linearizable, "{verdict}");
    });
}
