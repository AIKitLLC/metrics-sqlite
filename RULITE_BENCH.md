# Optional rullite snapshot backend — bench report

**Status: experimental, opt-in (`--features rulite-snapshot`).
SQLite remains the storage engine, the write path, and the
default for every query. Nothing in this change alters existing
behaviour when the feature is off.**

## What was added

- `src/rulite_kernels.rs` — minimal single-pass columnar compute
  kernels adapted from `rulite-kernels` in
  [AIKitLLC/rul-sqlite](https://github.com/AIKitLLC/rul-sqlite)
  (MIT-licensed, vendored so `metrics-sqlite` has no git-only
  dependency and passes `cargo package --list`).
- `src/rulite_snapshot.rs` — loads a one-time columnar snapshot of
  the `metrics` table (row `id`, `timestamp`, dense `u32` key codes
  mapped losslessly in ascending `i64` `metric_key_id` order with
  reverse lookup to `i64` / `key`, and `value`) through the crate's
  existing diesel connection (no second SQLite binding is linked)
  and answers summary analytics: per-key COUNT/SUM/AVG/MIN/MAX,
  per-key window averages, and export materialisation (`INNER JOIN
  metric_keys ORDER BY m.timestamp, m.id`, verified via an
  order-sensitive 64-bit FNV-1a digest over `(id, timestamp, key,
  value)`).
- `MetricsDb::rulite_snapshot()` — the integration point.
- `examples/rulite_bench.rs` — the bench harness below.

Out of scope (stays on SQLite, by design): recorder writes,
retention/DELETE maintenance (subqueries + pragmas), signpost
session detection, per-key row retrieval (`metrics_for_key`).

## Bench discipline

Exact-equality gate **before** timing: the same statements run on
SQLite (diesel, this crate's stack) and on the snapshot; key names,
counts, sums, averages, min/max (B1/B2) and the order-sensitive
64-bit FNV-1a digest over `(id, timestamp, key, value)` with
`INNER JOIN metric_keys ORDER BY m.timestamp, m.id` (B3) must match
bit-exactly (dataset uses integer values, exact in f64 in any
order, partial sums < 2^53). Dataset: 1,000,000 metric rows,
24 keys, timestamps 0.05 s apart (monotonic with row id, as in
real metrics streams — disclosed because the export ordering pass
benefits from it). Medians of 7 runs.

### Machine spec (current run)

- **CPU**: Apple M1 Max (10 cores, dedicated local workstation)
- **RAM**: 32 GB unified memory
- **OS**: macOS (aarch64-apple-darwin)
- **Toolchain**: `rustc 1.97.1 (8bab26f4f 2026-07-14)` / `cargo 1.97.1`
- **Build**: `cargo run --release --example rulite_bench --features rulite-snapshot -- 1000000`

## Results (1M rows, medians of 7, ms)

| Workload | SQLite (ms) | rullite snapshot (ms) | Speedup |
|---|---:|---:|---:|
| Snapshot load (one-time) | — | 226.008 | — |
| B1 summary by key (`GROUP BY` all + `metric_keys` join) | 760.200 | 10.178 | **74.7×** |
| B2 window avg per key (20% window + `metric_keys` join) | 88.481 | 4.505 | **19.6×** |
| B3 export materialisation (`INNER JOIN metric_keys`, `(id, timestamp, key, value)`, FNV-1a 64-bit) | 356.595 | 65.565 | **5.4×** |

Exact-equality gate: **PASS** (B1 summary + key names, B2 window + key names, B3 `INNER JOIN` export FNV-1a 64-bit digest).

Reading the numbers honestly:

- The snapshot load (~226 ms at 1M rows on Apple M1 Max) is a real
  cost. It pays off after ~1 B1-shaped query (`ceil(load / (t_b1 - t_s1)).max(1)`),
  but for a single small query SQLite is the right tool — which is
  why SQLite stays default.
- B3 now performs the full `INNER JOIN metric_keys` and materialises
  `(id, timestamp, key, value)` in `ORDER BY m.timestamp, m.id`
  order through a non-commutative 64-bit FNV-1a digest (matching
  `export_to_csv`'s shape), rather than a commutative float sum.
  The resulting 5.4× speedup is materially more conservative and
  honest than the earlier non-joining float checksum.
- These are scan/aggregate shapes — rullite's home terrain.
  Point lookups and writes were not measured because they are not
  part of the proposal; they stay on SQLite.

Reproduce: `cargo run --release --example rulite_bench --features rulite-snapshot -- 1000000`
