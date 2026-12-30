# AegisDB

[![CI](https://github.com/ShehabHani7127/aegis-db/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ShehabHani7127/aegis-db/actions/workflows/ci.yml)

A distributed, transactional key-value and SQL database written from scratch in Rust, and
tested by a deterministic simulator that injects crashes, disk faults and network partitions.

> **Status: design phase (M0).** The architecture is written down and the workspace is set up.
> **There is no working database here yet.** The table below shows what exists.

## The idea

Most bugs in distributed databases need rare timing: a crash between two particular disk
writes, or a message that arrives after its sender was replaced. Ordinary tests almost never
hit them, and cannot repeat them when they do.

AegisDB is designed so that a whole cluster can run in one thread, on a fake clock, a fake
network and fake disks. One seed decides every delay and every fault. A failing run can be
replayed exactly, and a separate checker decides whether the answers that clients saw were
correct. This approach was made well known by FoundationDB and TigerBeetle.

## Milestones

| | Milestone | Crate | Status |
|---|---|---|---|
| M0 | Design and workspace | all | Written, first CI run pending |
| M1 | LSM storage engine | `aegis-storage` | Not started |
| M2 | MVCC and serializable transactions | `aegis-mvcc` | Not started |
| M3 | Deterministic simulator, linearizability checker | `aegis-sim` | Not started |
| M4 | Raft consensus | `aegis-raft` | Not started |
| M5 | Sharding and two-phase commit | `aegis-cluster` | Not started |
| M6 | SQL and benchmarks | `aegis-sql` | Not started |
| M7 | Real cluster, chaos dashboard, report | `aegis-server` | Not started |

## Build and test

You need [rustup](https://rustup.rs). It installs the pinned Rust version by itself.

```bash
cargo test
```

At this stage the tests check the architecture itself, for example that production code cannot
depend on the simulator.

## Documents

- [DESIGN.md](DESIGN.md): architecture, file formats, protocols, and the reasons behind them
- [LEARNING.md](LEARNING.md): what was built in each milestone, explained simply
- [CLAUDE.md](CLAUDE.md): conventions and current status, for contributors and AI assistants
- [REPORT.md](REPORT.md): the final report, not written yet
