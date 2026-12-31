//! Tests of the simulator as a whole, with a small replicated store in it. Does it find bugs?
//! And does the same seed always give the same run?
#![allow(clippy::unwrap_used, reason = "tests with helper functions")]

mod register;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use aegis_env::{Disk, DiskFile, Event, Fatal, NodeId, Outbox, Process, Rng, Time};
use aegis_sim::{
    Faults, SimDisk, Simulation, Stats, Tracing, Verdict, first_difference, run_seeds,
};
use register::{Bug, run};

#[test]
fn a_correct_store_survives_everything() {
    let mut stats = Stats::default();
    let (mut calls, mut answers) = (0, 0);
    let enough = run_seeds(
        "-p aegis-sim --test chaos a_correct_store_survives_everything",
        0..1_000,
        |seed, tracing| {
            let run = run(seed, None, tracing);
            // "Unknown" is not good enough.
            assert!(run.verdict == Verdict::Linearizable, "{}", run.verdict);
            stats += &run.stats;
            calls += run.history.calls();
            answers += run.history.answers();
        },
    );
    println!("{calls} calls, {answers} of them answered, {stats:#?}");
    if !enough {
        return;
    }
    // The result means little if the world was too friendly.
    assert_eq!(stats.most_down, 5, "all servers were down at the same time");
    for (what, count, minimum) in [
        ("answers", answers as u64, 80_000),
        ("calls without an answer", (calls - answers) as u64, 10_000),
        ("lost messages", stats.messages_lost, 50_000),
        ("blocked messages", stats.messages_blocked, 100_000),
        ("duplicated messages", stats.messages_duplicated, 50_000),
        ("overtaken messages", stats.messages_overtaken, 40_000),
        ("dead letters", stats.messages_to_dead_machines, 100_000),
        ("partitions", stats.partitions, 4_000),
        ("power failures", stats.power_failures, 1_000),
        ("kills", stats.kills, 1_000),
        ("outages", stats.outages, 200),
        ("stops while writing", stats.stops_while_writing, 1_000),
        ("stops while starting", stats.stops_while_starting, 200),
        ("failed syncs", stats.stops_after_failed_sync, 500),
        ("clock jumps", stats.clock_jumps, 4_000),
    ] {
        assert!(count >= minimum, "only {count} {what}, expected {minimum}");
    }
}

/// If the simulator could not find these, its silence about a correct program would mean
/// nothing.
macro_rules! planted_bugs_are_found {
    ($($name:ident: $bug:ident,)*) => {
        $(#[test]
        fn $name() {
            let found = (0..2_000).find(|&seed| {
                let run = run(seed, Some(Bug::$bug), Tracing::Hash);
                matches!(run.verdict, Verdict::Violation(_))
            });
            println!("{:?} was found by seed {found:?}", Bug::$bug);
            assert!(found.is_some(), "nobody noticed {:?}", Bug::$bug);
        })*
    };
}

planted_bugs_are_found! {
    a_missing_sync_is_found: NoSync,
    a_confirmation_before_the_sync_is_found: ConfirmBeforeSync,
    an_ignored_sync_failure_is_found: IgnoreFailedSync,
    trust_in_the_page_cache_is_found: TrustPageCache,
    a_quorum_without_a_majority_is_found: SmallQuorum,
    counting_a_duplicate_twice_is_found: CountDuplicates,
    confusing_two_answers_is_found: ConfuseAnswers,
    a_read_without_write_back_is_found: NoWriteBack,
    using_a_version_twice_is_found: ReuseVersion,
    trust_in_clocks_is_found: TrustClocks,
}

/// This is what everything else rests on (`DESIGN.md` section 9.2).
#[test]
fn the_same_seed_gives_the_same_trace_byte_for_byte() {
    let mut traces = BTreeSet::new();
    for seed in 0..50 {
        let first = run(seed, None, Tracing::Keep).trace;
        let second = run(seed, None, Tracing::Keep).trace;
        assert!(
            first.lines() > 1_000,
            "seed {seed}: almost nothing happened"
        );
        let difference = first_difference(first.text(), second.text());
        assert_eq!(difference, None, "seed {seed}");
        assert_eq!(first.text(), second.text(), "seed {seed}");

        // Whether somebody looks at the trace makes no difference.
        let unseen = run(seed, None, Tracing::Hash).trace;
        assert_eq!(unseen.hash(), first.hash(), "seed {seed}");
        assert_eq!(unseen.lines(), first.lines(), "seed {seed}");
        traces.insert(first.hash());
    }
    assert_eq!(traces.len(), 50, "each seed must give a different run");
}

/// Runs on Linux, macOS and Windows, so it shows that the operating system has no influence.
///
/// If you have changed the simulator or the store, the new numbers are fine. If not, then
/// something in them depends on the machine, and this test has found a bug.
#[test]
fn the_trace_is_the_same_on_every_machine() {
    let hashes = [0, 1, 2, 3].map(|seed| run(seed, None, Tracing::Hash).trace.hash());
    let hashes = hashes.map(|hash| format!("{hash:016x}"));
    let expected = [
        "fd5e646fb37e754a",
        "75cb899c42abfb61",
        "3e5b25adeadbd9fb",
        "12e2f9995313c996",
    ];
    assert_eq!(hashes, expected);
}

/// A program that is not deterministic, because of something that survives between two runs.
struct Forgetful {
    /// Where to write, or `None` to send messages.
    disk: Option<SimDisk>,
}

static HIDDEN_INPUT: AtomicU64 = AtomicU64::new(0);

impl Process for Forgetful {
    fn handle(&mut self, _: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal> {
        if event == Event::Wake {
            let number = HIDDEN_INPUT.fetch_add(1, Ordering::Relaxed).to_le_bytes();
            match &self.disk {
                Some(disk) => disk.open("file")?.append(&number)?,
                None => out.send(NodeId(0), number.to_vec()),
            }
        }
        Ok(())
    }

    fn wake_at(&self) -> Option<Time> {
        Some(Time::default())
    }
}

#[test]
fn a_hidden_input_shows_in_the_trace() {
    for (uses_disk, expected) in [(false, "message 1 from n0"), (true, "disk of n0")] {
        let trace = || {
            let mut simulation = Simulation::new(Rng::from_seed(1), Faults::NONE, Tracing::Keep);
            simulation.add_server(move |boot| {
                boot.disk.create("file")?;
                let disk = uses_disk.then_some(boot.disk);
                Ok(Forgetful { disk })
            });
            simulation.run_for(Duration::from_micros(3), |_| ());
            simulation.trace().clone()
        };
        let (first, second) = (trace(), trace());
        assert_ne!(first.hash(), second.hash());
        let (line, a, b) = first_difference(first.text(), second.text()).unwrap();
        assert_eq!(
            line, 4,
            "the first wake-up is the first difference:\n{a}\n{b}"
        );
        assert!(a.contains(expected) && b.contains(expected), "{a}\n{b}");
    }
}
