# AegisDB

[![CI](https://github.com/ShehabHani7127/aegis-db/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ShehabHani7127/aegis-db/actions/workflows/ci.yml)

A distributed, transactional key-value and SQL database written from scratch in Rust, and
tested by a deterministic simulator that injects crashes, disk faults and network partitions.

> **Status: replication works (M4), but it is not connected to the transactions yet.** There are two
> halves: a crash-safe key-value store with serializable transactions on one machine, and Raft
> consensus that keeps a group of machines in agreement, in the simulator and over TCP. M5 joins them.
> There is no SQL and no server to start yet. The table below shows what exists.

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
| M4 | Raft consensus, TCP transport | `aegis-raft`, `aegis-cluster`, `aegis-server` | Done |
| M5 | Sharding and two-phase commit | `aegis-cluster` | Not started |
| M6 | SQL and benchmarks | `aegis-sql` | Not started |
| M7 | Real cluster, chaos dashboard, report | `aegis-server` | Not started |

## Build and test

You need [rustup](https://rustup.rs). It installs the pinned Rust version by itself.

```bash
cargo test
```

Four tests are the most interesting, and all of them print what they went through.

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

The chaos tests of Raft run a cluster of 3 or 5 servers with 2,000 different seeds, while machines
lose power, programs are killed, the network splits, and somebody hunts the leader. The safety rules
of Raft are checked after every event, and a linearizability checker looks at what the clients saw.
The same seeds must also find 14 planted bugs:

```bash
cargo test -p aegis-cluster --test chaos -- --nocapture
```

The chaos tests of the simulator itself do the same with a much simpler store and 1,000 seeds:

```bash
cargo test -p aegis-sim --test chaos -- --nocapture
```

This prints everything that happens in one run, here the one with seed 7:

```bash
AEGIS_SEEDS=7 cargo test -p aegis-cluster --test chaos a_correct_cluster -- --nocapture
```

The same programs also run outside the simulator. This test starts three servers with real files and
real TCP connections on your machine, and kills the leader five times:

```bash
cargo test -p aegis-server --test cluster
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
