// Vendored and adapted from `crates/kernels` (`rulite-kernels`) in
// `AIKitLLC/rul-sqlite` (https://github.com/AIKitLLC/rul-sqlite, commit
// b254592b6a29ce7afd4150eb2bbd7a9f671754b6).
//
// Upstream license notice (`LICENSE-MIT` at that revision):
//
// MIT License
//
// Copyright (c) 2026 AI Kit LLC
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

//! Minimal single-pass columnar compute kernels for the optional
//! `rulite-snapshot` backend.
//!
//! Adapted from `rulite-kernels` in `AIKitLLC/rul-sqlite`
//! (<https://github.com/AIKitLLC/rul-sqlite>, commit
//! `b254592b6a29ce7afd4150eb2bbd7a9f671754b6`), Copyright (c) 2026 AI Kit LLC,
//! licensed under the MIT License (full notice above).
//! Vendored here so `metrics-sqlite` has no git-only dependency and remains
//! publishable to crates.io.

use std::collections::HashMap;

/// Aggregate summary (COUNT / SUM / MIN / MAX) over a selection of `f64` values.
///
/// Follows SQLite NULL semantics: when `count == 0`, `min`, `max`, and
/// [`AggSet::avg`] return `None`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AggSet {
    /// Number of rows included in the aggregate.
    pub count: i64,
    /// Sum of values across the included rows (`0.0` when `count == 0`).
    pub sum: f64,
    /// Minimum value across the included rows, or `None` when `count == 0`.
    pub min: Option<f64>,
    /// Maximum value across the included rows, or `None` when `count == 0`.
    pub max: Option<f64>,
}

impl AggSet {
    /// Arithmetic mean of the aggregated values, or `None` when `count == 0`.
    pub fn avg(&self) -> Option<f64> {
        if self.count == 0 {
            None
        } else {
            Some(self.sum / self.count as f64)
        }
    }
}

/// One predicate over a single `f64` column (exact IEEE-754 comparison).
#[derive(Clone, Copy, Debug)]
pub(crate) struct PredSpec<'a> {
    pub col: &'a [f64],
    pub cmp: fn(f64, f64) -> bool,
    pub thr: f64,
}

pub(crate) fn cmp_ge(v: f64, t: f64) -> bool {
    v >= t
}

pub(crate) fn cmp_le(v: f64, t: f64) -> bool {
    v <= t
}

/// Multi-predicate AND filter combined with an optional dense `u32` key-code
/// equality predicate, computing COUNT/SUM/MIN/MAX in a single pass.
pub(crate) fn filter_agg_code_and_preds(
    code_col: &[u32],
    target_code: u32,
    preds: &[PredSpec<'_>],
    value: &[f64],
) -> AggSet {
    let mut out = AggSet {
        count: 0,
        sum: 0.0,
        min: None,
        max: None,
    };
    for (i, &v) in value.iter().enumerate() {
        if code_col[i] == target_code && preds.iter().all(|p| (p.cmp)(p.col[i], p.thr)) {
            out.count += 1;
            out.sum += v;
            out.min = Some(out.min.map_or(v, |m: f64| m.min(v)));
            out.max = Some(out.max.map_or(v, |m: f64| m.max(v)));
        }
    }
    out
}

/// Row indices (as `usize`, avoiding any `u32` wrap) matching all predicates.
pub(crate) fn select_indices(preds: &[PredSpec<'_>], n: usize) -> Vec<usize> {
    let mut out = Vec::new();
    for i in 0..n {
        if preds.iter().all(|p| (p.cmp)(p.col[i], p.thr)) {
            out.push(i);
        }
    }
    out
}

/// Gather a `u32` code column at the given row indices.
pub(crate) fn gather_u32(indices: &[usize], col: &[u32]) -> Vec<u32> {
    indices.iter().map(|&i| col[i]).collect()
}

/// Gather an `f64` value column at the given row indices.
pub(crate) fn gather_f64(indices: &[usize], col: &[f64]) -> Vec<f64> {
    indices.iter().map(|&i| col[i]).collect()
}

/// Single-pass `GROUP BY` over a dense `u32` code column, returning
/// `(code, count, sum)` sorted ascending by `code`.
pub(crate) fn group_by_codes(code_col: &[u32], value: &[f64]) -> Vec<(u32, i64, f64)> {
    let mut map: HashMap<u32, (i64, f64)> = HashMap::new();
    for (i, &v) in value.iter().enumerate() {
        let e = map.entry(code_col[i]).or_insert((0, 0.0));
        e.0 += 1;
        e.1 += v;
    }
    let mut rows: Vec<(u32, i64, f64)> = map.into_iter().map(|(c, (n, s))| (c, n, s)).collect();
    rows.sort_by_key(|r| r.0);
    rows
}

/// Single-pass COUNT/SUM/MIN/MAX over the rows of `value` selected by `indices`.
pub(crate) fn agg_over_indices(indices: &[usize], value: &[f64]) -> AggSet {
    let mut out = AggSet {
        count: 0,
        sum: 0.0,
        min: None,
        max: None,
    };
    for &i in indices {
        let v = value[i];
        out.count += 1;
        out.sum += v;
        out.min = Some(out.min.map_or(v, |m: f64| m.min(v)));
        out.max = Some(out.max.map_or(v, |m: f64| m.max(v)));
    }
    out
}
