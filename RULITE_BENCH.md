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

Exact-equality gate **before** timing: the same workloads run on
SQLite (diesel, this crate's stack) and on the snapshot:

- **B1 (whole-table summary by key)** and **B2 (window summary by key)**
  use `LEFT JOIN metric_keys` with `COALESCE(k.key, 'key#' || m.metric_key_id)`
  on SQLite so orphaned samples (referencing a `metric_key_id` absent
  from `metric_keys`) are retained under `key#<id>` identically on both
  sides; key names, counts, sums, averages, and min/max must match
  bit-exactly, and both gates assert that the orphaned `key#999` group
  is exercised.
- **B3 (export materialisation)** uses `INNER JOIN metric_keys ORDER BY
  m.timestamp, m.id` on both sides (matching `MetricsDb::export_to_csv`,
  which excludes orphaned samples) and compares `(exported_row_count,
  fnv1a_64_digest)` over `(id, timestamp, key, value)`.
- Every timed closure passes its inputs and return values (including the
  B3 digest tuple) through `std::hint::black_box` so `--release` builds
  cannot dead-code-eliminate the SQLite or snapshot hashing/aggregation
  loops.

Dataset: 1,000,000 metric rows (integer values `< 1000`, exact in `f64`
in any accumulation order, partial sums `< 2^53`), 24 registered keys
plus 1 orphaned sample (`metric_key_id = 999` inside the 20% B2
timestamp window), timestamps 0.05 s apart (monotonic with row id, as in
real metrics streams — disclosed because the export ordering pass
benefits from it). Three independent runs, each reporting the median of
7 timed iterations after warmup.

### Machine spec (current run)

- **CPU**: Intel Xeon @ 2.30 GHz (2 vCPUs, KVM Linux VM)
- **RAM**: 7.8 GiB
- **OS**: Ubuntu 24.04 LTS (`x86_64-unknown-linux-gnu`)
- **Toolchain**: `rustc 1.100.0 (0ef1bc386 2026-11-09)` / `cargo 1.100.0`
- **Build**: `cargo run --locked --release --example rulite_bench --features rulite-snapshot -- 1000000`

## Results (1M rows, 3 runs × median of 7, ms)

| Workload | Run 1 (SQLite / rullite) | Run 2 (SQLite / rullite) | Run 3 (SQLite / rullite) | Speedup range |
|---|---:|---:|---:|---:|
| Snapshot load (one-time) | — / 481.493 | — / 509.289 | — / 485.007 | — |
| B1 summary by key (`LEFT JOIN metric_keys` + `key#<id>` fallback) | 1003.133 / 23.240 | 1012.022 / 22.764 | 1000.792 / 22.827 | **43.2–44.5×** |
| B2 window avg per key (20% window, `LEFT JOIN metric_keys` + `key#<id>` fallback) | 129.087 / 8.564 | 127.845 / 8.807 | 127.044 / 8.597 | **14.5–15.1×** |
| B3 export materialisation (`INNER JOIN metric_keys`, `(id, timestamp, key, value)`, FNV-1a 64-bit, `black_box`) | 762.877 / 75.412 | 735.409 / 75.785 | 727.090 / 75.039 | **9.7–10.1×** |

Exact-equality gate: **PASS** across all 3 runs (B1 summary + key names + `key#999` orphan fallback, B2 window + key names + `key#999` orphan fallback, B3 `INNER JOIN` export 999,999-row count + FNV-1a 64-bit digest).

Reading the numbers honestly:

- The snapshot load (~481–509 ms at 1M rows on this 2-vCPU Xeon VM) is a
  real cost. It pays off after ~1 B1-shaped query
  (`ceil(load / (t_b1 - t_s1)).max(1)`), but for a single small query
  SQLite is the right tool — which is why SQLite stays default.
- B3 performs the full `INNER JOIN metric_keys`, materialises
  `(id, timestamp, key, value)` in `ORDER BY m.timestamp, m.id` order
  through a non-commutative 64-bit FNV-1a digest (matching
  `export_to_csv`'s shape), and retains both timed digests via
  `std::hint::black_box` so neither side's hashing loop is elided by
  LLVM.
- These are scan/aggregate shapes — rullite's home terrain.
  Point lookups and writes were not measured because they are not
  part of the proposal; they stay on SQLite.

Reproduce: `cargo run --locked --release --example rulite_bench --features rulite-snapshot -- 1000000`
