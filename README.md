# AegisDB

[![CI](https://github.com/ShehabHani7127/aegis-db/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ShehabHani7127/aegis-db/actions/workflows/ci.yml)

A distributed, transactional key-value and SQL database written from scratch in Rust, and
tested by a deterministic simulator that injects crashes, disk faults and network partitions.

> **Status: transactions work on a single machine, and the simulator is ready (M3).** AegisDB is a
> crash-safe key-value store with serializable transactions. The simulator can already run a cluster
> of programs, but the database itself is not replicated yet, and there is no SQL. The table below
> shows what exists.

## The idea

Most bugs in distributed databases need rare timing: a crash between two particular disk
writes, or a message that arrives after its sender was replaced. Ordinary tests almost never
hit them, and cannot repeat them when they do.

AegisDB is designed so that a whole cluster can run in one thread, with fake clocks, a fake
network and fake disks. One seed decides every delay and every fault. A failing run can be
replayed exactly, and a separate checker decides whether the answers that clients saw were
correct. This approach was made well known by FoundationDB and TigerBeetle.

## Milestones

| | Milestone | Crate | Status |
|---|---|---|---|
| M0 | Design and workspace | all | Done |
| M1 | LSM storage engine | `aegis-storage` | Done |
| M2 | MVCC and serializable transactions | `aegis-mvcc` | Done |
| M3 | Deterministic simulator, linearizability checker | `aegis-sim` | Done |
| M4 | Raft consensus | `aegis-raft` | Not started |
| M5 | Sharding and two-phase commit | `aegis-cluster` | Not started |
| M6 | SQL and benchmarks | `aegis-sql` | Not started |
| M7 | Real cluster, chaos dashboard, report | `aegis-server` | Not started |

## Build and test

You need [rustup](https://rustup.rs). It installs the pinned Rust version by itself.

```bash
cargo test
```

Three tests are the most interesting, and all of them print what they went through.

The crash tests of the storage engine run random workloads on a simulated disk. They turn off the
machine, or kill the program, at every single disk operation in turn, and check after recovery that
no acknowledged write is missing:

```bash
cargo test -p aegis-storage --test crash -- --nocapture
```

The transaction tests run many transactions at once in a random order, with crashes in between.
They check that the result is the same as if the transactions had run one after the other:

```bash
cargo test -p aegis-mvcc --test interleavings -- --nocapture serializable
```

The chaos tests run a small replicated store in the simulator, with 1,000 different seeds. They
check that clients never see a wrong answer, that ten planted bugs are all found, and that the same
seed always gives the same run:

```bash
cargo test -p aegis-sim --test chaos -- --nocapture
```

This prints everything that happens in one run, here the one with seed 7:

```bash
AEGIS_SEEDS=7 cargo test -p aegis-sim --test chaos a_correct_store_survives_everything -- --nocapture
```

Micro-benchmarks of the storage engine on your own disk:

```bash
cargo bench --bench storage
```

## Documents

- [DESIGN.md](DESIGN.md): architecture, file formats, protocols, and the reasons behind them
- [LEARNING.md](LEARNING.md): what was built in each milestone, explained simply
- [CLAUDE.md](CLAUDE.md): conventions and current status, for contributors and AI assistants
- [REPORT.md](REPORT.md): the final report, not written yet
