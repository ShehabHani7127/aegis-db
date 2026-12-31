# Benchmarks

`storage.rs` has micro-benchmarks of the storage engine on a real disk:

```bash
cargo bench --bench storage
```

They are for spotting regressions while developing. No results are published yet. YCSB-style
workloads and the scripts that fill `results/` arrive in M6.

The rules for benchmarks are in [DESIGN.md, section 11](../DESIGN.md#11-server-dashboard-and-benchmarks).
