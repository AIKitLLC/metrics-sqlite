// diesel 2.3's `#[derive(QueryableByName)]` expansion triggers this lint on rustc >= 1.100.
#![allow(clippy::redundant_field_names)]

//! Optional rullite snapshot backend (feature `rulite-snapshot`).
//!
//! EXPERIMENTAL — SQLite remains the storage engine, the write path
//! and the default for every query. This module loads a one-time
//! columnar snapshot of the `metrics` table into RAM (row ids,
//! timestamps, dense `u32` key codes and values as parallel columns,
//! with a lossless reverse map `code -> (i64, Option<String>)`) and
//! answers *summary* analytics over that snapshot with minimal
//! single-pass columnar kernels adapted from
//! [rullite](https://github.com/AIKitLLC/rul-sqlite).
//!
//! Exactness: counts are exact integers; sums over `f64` values are
//! computed in row-id order on both sides. On integer-valued data
//! (partial sums < 2^53) results are bit-exact vs SQLite — the bench
//! example gates on that before timing anything.

use std::collections::HashMap;

use diesel::prelude::*;
use diesel::sql_types::{BigInt, Double, Text};

use crate::Result;
pub use crate::rulite_kernels::AggSet;
use crate::rulite_kernels::{
    PredSpec, agg_over_indices, cmp_ge, cmp_le, filter_agg_code_and_preds, gather_f64, gather_u32,
    group_by_codes, select_indices,
};

/// Standard 64-bit FNV-1a offset basis used by [`RuliteSnapshot::export_checksum`].
pub const FNV1A_64_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_64_PRIME: u64 = 0x0000_0100_0000_01b3;

#[inline]
fn fnv1a_feed_bytes(hash: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *hash ^= u64::from(b);
        *hash = hash.wrapping_mul(FNV1A_64_PRIME);
    }
}

#[inline]
fn canon_f64_bits(v: f64) -> u64 {
    if v == 0.0 {
        0.0f64.to_bits()
    } else {
        v.to_bits()
    }
}

/// Feeds one materialised export row `(id, timestamp, key, value)` into an
/// order-sensitive 64-bit FNV-1a digest.
#[inline]
pub fn fnv1a_feed_export_row(hash: &mut u64, id: i64, timestamp: f64, key: &str, value: f64) {
    fnv1a_feed_bytes(hash, &id.to_le_bytes());
    fnv1a_feed_bytes(hash, &canon_f64_bits(timestamp).to_le_bytes());
    fnv1a_feed_bytes(hash, &(key.len() as u64).to_le_bytes());
    fnv1a_feed_bytes(hash, key.as_bytes());
    fnv1a_feed_bytes(hash, &canon_f64_bits(value).to_le_bytes());
}

/// One metrics row as loaded by the snapshot query.
#[derive(QueryableByName, Debug)]
struct SnapshotRow {
    #[diesel(sql_type = BigInt)]
    id: i64,
    #[diesel(sql_type = Double)]
    timestamp: f64,
    #[diesel(sql_type = BigInt)]
    metric_key_id: i64,
    #[diesel(sql_type = Double)]
    value: f64,
}

/// One metric_keys row as loaded by the snapshot query.
#[derive(QueryableByName, Debug)]
struct KeyRow {
    #[diesel(sql_type = BigInt)]
    id: i64,
    #[diesel(sql_type = Text)]
    key: String,
}

/// Columnar snapshot of the whole `metrics` table.
pub struct RuliteSnapshot {
    ids: Vec<i64>,
    timestamps: Vec<f64>,
    key_codes: Vec<u32>,
    values: Vec<f64>,
    /// Dense `u32` code -> original `metric_key_id: i64`, sorted strictly ascending.
    code_to_id: Vec<i64>,
    /// Dense `u32` code -> key name from `metric_keys` (`None` if orphan id).
    code_to_name: Vec<Option<String>>,
    /// Reverse lookup `key_name -> dense u32 code`.
    name_to_code: HashMap<String, u32>,
}

impl RuliteSnapshot {
    /// Load the snapshot from an open connection (one full scan,
    /// ordered by row id so column order matches SQLite's scan
    /// order for the baseline queries).
    pub fn from_connection(db: &mut SqliteConnection) -> Result<Self> {
        let rows: Vec<SnapshotRow> = diesel::sql_query(
            "SELECT id, timestamp, metric_key_id, value FROM metrics ORDER BY id",
        )
        .load(db)?;
        let keys: Vec<KeyRow> = diesel::sql_query("SELECT id, key FROM metric_keys").load(db)?;

        // Collect all distinct i64 key IDs from both tables and sort ascending
        // so dense u32 codes preserve exact i64 ordering without precision loss
        // for IDs > u32::MAX or > 2^53.
        let mut key_name_map: HashMap<i64, String> = HashMap::with_capacity(keys.len());
        let mut all_ids: Vec<i64> = Vec::with_capacity(keys.len());
        for k in keys {
            all_ids.push(k.id);
            key_name_map.insert(k.id, k.key);
        }
        for r in &rows {
            if !key_name_map.contains_key(&r.metric_key_id) {
                all_ids.push(r.metric_key_id);
            }
        }
        all_ids.sort_unstable();
        all_ids.dedup();

        let mut id_to_code: HashMap<i64, u32> = HashMap::with_capacity(all_ids.len());
        let mut code_to_name: Vec<Option<String>> = Vec::with_capacity(all_ids.len());
        let mut name_to_code: HashMap<String, u32> = HashMap::with_capacity(key_name_map.len());
        for (idx, &id) in all_ids.iter().enumerate() {
            let code = u32::try_from(idx).expect("distinct metric_key_id count exceeds u32::MAX");
            id_to_code.insert(id, code);
            let name = key_name_map.remove(&id);
            if let Some(ref n) = name {
                name_to_code.entry(n.clone()).or_insert(code);
            }
            code_to_name.push(name);
        }

        let mut ids = Vec::with_capacity(rows.len());
        let mut timestamps = Vec::with_capacity(rows.len());
        let mut key_codes = Vec::with_capacity(rows.len());
        let mut values = Vec::with_capacity(rows.len());
        for r in &rows {
            ids.push(r.id);
            timestamps.push(r.timestamp);
            key_codes.push(id_to_code[&r.metric_key_id]);
            values.push(r.value);
        }

        Ok(RuliteSnapshot {
            ids,
            timestamps,
            key_codes,
            values,
            code_to_id: all_ids,
            code_to_name,
            name_to_code,
        })
    }

    /// Number of metric rows in the snapshot.
    pub fn rows(&self) -> usize {
        self.values.len()
    }

    fn key_label(&self, code: u32) -> String {
        let idx = code as usize;
        self.code_to_name[idx]
            .clone()
            .unwrap_or_else(|| format!("key#{}", self.code_to_id[idx]))
    }

    /// Per-key COUNT / SUM / AVG / MIN / MAX over the whole table —
    /// the snapshot equivalent of
    /// `SELECT metric_key_id, COUNT(*), SUM(value), AVG(value),
    /// MIN(value), MAX(value) FROM metrics GROUP BY metric_key_id
    /// ORDER BY metric_key_id`.
    pub fn summary_by_key(&self) -> Vec<(String, AggSet)> {
        let grouped = group_by_codes(&self.key_codes, &self.values);
        let mut minmax: Vec<Option<(f64, f64)>> = vec![None; self.code_to_id.len()];
        for (i, &code) in self.key_codes.iter().enumerate() {
            let v = self.values[i];
            let slot = &mut minmax[code as usize];
            match slot {
                Some((mn, mx)) => {
                    if v < *mn {
                        *mn = v;
                    }
                    if v > *mx {
                        *mx = v;
                    }
                }
                None => *slot = Some((v, v)),
            }
        }
        grouped
            .into_iter()
            .map(|(code, count, sum)| {
                let (min, max) = minmax[code as usize].expect("grouped code has at least one row");
                (
                    self.key_label(code),
                    AggSet {
                        count,
                        sum,
                        min: Some(min),
                        max: Some(max),
                    },
                )
            })
            .collect()
    }

    /// COUNT / SUM / AVG / MIN / MAX for one key inside a timestamp
    /// window — the snapshot equivalent of the session-window
    /// averages this crate computes from signposts.
    pub fn aggregate_window(&self, key: &str, start: f64, end: f64) -> Option<AggSet> {
        let &code = self.name_to_code.get(key)?;
        let preds = [
            PredSpec {
                col: &self.timestamps,
                cmp: cmp_ge,
                thr: start,
            },
            PredSpec {
                col: &self.timestamps,
                cmp: cmp_le,
                thr: end,
            },
        ];
        Some(filter_agg_code_and_preds(
            &self.key_codes,
            code,
            &preds,
            &self.values,
        ))
    }

    /// Per-key COUNT / SUM / AVG inside a timestamp window, as one
    /// selection + one grouped pass (the shape of a dashboard
    /// refresh over a session window).
    pub fn window_summary_by_key(&self, start: f64, end: f64) -> Vec<(String, AggSet)> {
        let preds = [
            PredSpec {
                col: &self.timestamps,
                cmp: cmp_ge,
                thr: start,
            },
            PredSpec {
                col: &self.timestamps,
                cmp: cmp_le,
                thr: end,
            },
        ];
        let idx = select_indices(&preds, self.values.len());
        let keys = gather_u32(&idx, &self.key_codes);
        let vals = gather_f64(&idx, &self.values);
        group_by_codes(&keys, &vals)
            .into_iter()
            .map(|(code, count, sum)| {
                (
                    self.key_label(code),
                    AggSet {
                        count,
                        sum,
                        min: None,
                        max: None,
                    },
                )
            })
            .collect()
    }

    /// Whole-window aggregate over all keys (sanity companion to
    /// `window_summary_by_key`).
    pub fn window_total(&self, start: f64, end: f64) -> AggSet {
        let preds = [
            PredSpec {
                col: &self.timestamps,
                cmp: cmp_ge,
                thr: start,
            },
            PredSpec {
                col: &self.timestamps,
                cmp: cmp_le,
                thr: end,
            },
        ];
        let idx = select_indices(&preds, self.values.len());
        agg_over_indices(&idx, &self.values)
    }

    /// Export materialisation: `(row_count, fnv1a_64_digest)` of the
    /// `INNER JOIN metric_keys` rows `(id, timestamp, key, value)` in
    /// `ORDER BY m.timestamp, m.id` order — the compute half of
    /// `export_to_csv` (CSV serialisation itself is identical work
    /// on both paths and is not what this backend changes).
    pub fn export_checksum(&self) -> (usize, u64) {
        let mut order: Vec<usize> = Vec::with_capacity(self.values.len());
        for (i, &code) in self.key_codes.iter().enumerate() {
            if self.code_to_name[code as usize].is_some() {
                order.push(i);
            }
        }
        order.sort_by(|&a, &b| {
            self.timestamps[a]
                .total_cmp(&self.timestamps[b])
                .then_with(|| self.ids[a].cmp(&self.ids[b]))
        });
        let mut hash = FNV1A_64_OFFSET_BASIS;
        for &i in &order {
            let key = self.code_to_name[self.key_codes[i] as usize]
                .as_deref()
                .expect("filtered to rows with matching metric_keys entry");
            fnv1a_feed_export_row(
                &mut hash,
                self.ids[i],
                self.timestamps[i],
                key,
                self.values[i],
            );
        }
        (order.len(), hash)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use diesel::sql_types::Text as SqlText;

    fn setup_mem_db() -> SqliteConnection {
        let mut conn = SqliteConnection::establish(":memory:").expect("in-memory sqlite");
        diesel::sql_query(
            "CREATE TABLE metrics (id integer NOT NULL primary key autoincrement, timestamp real NOT NULL, metric_key_id integer NOT NULL, value real NOT NULL)",
        )
        .execute(&mut conn)
        .unwrap();
        diesel::sql_query(
            "CREATE TABLE metric_keys (id integer NOT NULL primary key autoincrement, key text NOT NULL, unit text, description text)",
        )
        .execute(&mut conn)
        .unwrap();
        conn
    }

    #[test]
    fn large_i64_key_ids_do_not_collide_or_lose_order() {
        let mut conn = setup_mem_db();
        // Values > u32::MAX and > 2^53 (adjacent i64s that would collapse in f64)
        let id_neg: i64 = -42;
        let id_u32_over: i64 = (u32::MAX as i64) + 7;
        let id_f64_a: i64 = 1i64 << 53;
        let id_f64_b: i64 = (1i64 << 53) + 1;

        // Verify f64 cast would indeed collide id_f64_a and id_f64_b.
        assert_eq!(id_f64_a as f64, id_f64_b as f64);

        for (id, name) in [
            (id_f64_b, "k.high.b"),
            (id_neg, "k.neg"),
            (id_f64_a, "k.high.a"),
            (id_u32_over, "k.u32over"),
        ] {
            diesel::sql_query(format!(
                "INSERT INTO metric_keys (id, key) VALUES ({id}, '{name}')"
            ))
            .execute(&mut conn)
            .unwrap();
        }

        for (ts, kid, val) in [
            (10.0, id_f64_a, 100.0),
            (11.0, id_f64_b, 200.0),
            (12.0, id_f64_a, 300.0),
            (13.0, id_u32_over, 50.0),
            (14.0, id_neg, 7.0),
        ] {
            diesel::sql_query(format!(
                "INSERT INTO metrics (timestamp, metric_key_id, value) VALUES ({ts}, {kid}, {val})"
            ))
            .execute(&mut conn)
            .unwrap();
        }

        let snap = RuliteSnapshot::from_connection(&mut conn).unwrap();
        assert_eq!(snap.rows(), 5);

        let summary = snap.summary_by_key();
        let names: Vec<&str> = summary.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, vec!["k.neg", "k.u32over", "k.high.a", "k.high.b"]);

        assert_eq!(summary[0].1.count, 1);
        assert_eq!(summary[0].1.sum, 7.0);
        assert_eq!(summary[1].1.count, 1);
        assert_eq!(summary[1].1.sum, 50.0);
        assert_eq!(summary[2].1.count, 2);
        assert_eq!(summary[2].1.sum, 400.0);
        assert_eq!(summary[2].1.min, Some(100.0));
        assert_eq!(summary[2].1.max, Some(300.0));
        assert_eq!(summary[3].1.count, 1);
        assert_eq!(summary[3].1.sum, 200.0);

        let win_a = snap.aggregate_window("k.high.a", 10.0, 12.0).unwrap();
        assert_eq!(win_a.count, 2);
        assert_eq!(win_a.sum, 400.0);

        let win_b = snap.aggregate_window("k.high.b", 10.0, 12.0).unwrap();
        assert_eq!(win_b.count, 1);
        assert_eq!(win_b.sum, 200.0);

        let win_summary = snap.window_summary_by_key(10.0, 12.5);
        let win_names: Vec<&str> = win_summary.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(win_names, vec!["k.high.a", "k.high.b"]);
    }

    #[derive(QueryableByName)]
    struct JoinedExportRow {
        #[diesel(sql_type = BigInt)]
        id: i64,
        #[diesel(sql_type = Double)]
        timestamp: f64,
        #[diesel(sql_type = SqlText)]
        key: String,
        #[diesel(sql_type = Double)]
        value: f64,
    }

    #[test]
    fn out_of_order_timestamps_export_checksum_matches_sqlite_inner_join() {
        let mut conn = setup_mem_db();
        diesel::sql_query("INSERT INTO metric_keys (id, key) VALUES (1, 'cpu'), (2, 'mem')")
            .execute(&mut conn)
            .unwrap();

        // Out-of-order timestamps, tied timestamps (200.0 at ids 1 and 4), plus
        // an orphan metric_key_id=999 that INNER JOIN must exclude.
        for (id, ts, kid, val) in [
            (1, 200.0, 1, 10.0),
            (2, 100.0, 2, 20.0),
            (3, 300.0, 1, 30.0),
            (4, 200.0, 2, 40.0),
            (5, 150.0, 999, 50.0),
        ] {
            diesel::sql_query(format!(
                "INSERT INTO metrics (id, timestamp, metric_key_id, value) VALUES ({id}, {ts}, {kid}, {val})"
            ))
            .execute(&mut conn)
            .unwrap();
        }

        let snap = RuliteSnapshot::from_connection(&mut conn).unwrap();
        let (snap_count, snap_hash) = snap.export_checksum();

        let sql_rows: Vec<JoinedExportRow> = diesel::sql_query(
            "SELECT m.id, m.timestamp, k.key, m.value \
             FROM metrics m \
             INNER JOIN metric_keys k ON m.metric_key_id = k.id \
             ORDER BY m.timestamp, m.id",
        )
        .load(&mut conn)
        .unwrap();

        let mut sql_hash = FNV1A_64_OFFSET_BASIS;
        for r in &sql_rows {
            fnv1a_feed_export_row(&mut sql_hash, r.id, r.timestamp, &r.key, r.value);
        }

        assert_eq!(snap_count, 4);
        assert_eq!(snap_count, sql_rows.len());
        assert_eq!(snap_hash, sql_hash);

        // Order sensitivity: feeding the same rows in reverse order must yield a different digest.
        let mut rev_hash = FNV1A_64_OFFSET_BASIS;
        for r in sql_rows.iter().rev() {
            fnv1a_feed_export_row(&mut rev_hash, r.id, r.timestamp, &r.key, r.value);
        }
        assert_ne!(snap_hash, rev_hash);
    }

    #[derive(QueryableByName)]
    struct LeftJoinSummaryRow {
        #[diesel(sql_type = SqlText)]
        key: String,
        #[diesel(sql_type = BigInt)]
        c: i64,
        #[diesel(sql_type = Double)]
        s: f64,
        #[diesel(sql_type = Double)]
        a: f64,
        #[diesel(sql_type = Double)]
        mn: f64,
        #[diesel(sql_type = Double)]
        mx: f64,
    }

    #[test]
    fn orphan_key_samples_match_sqlite_left_join_in_summaries() {
        let mut conn = setup_mem_db();
        diesel::sql_query("INSERT INTO metric_keys (id, key) VALUES (1, 'cpu'), (10, 'mem')")
            .execute(&mut conn)
            .unwrap();

        // Include two orphan key IDs (5 between 1 and 10, and 999 after 10)
        // so both ordering by i64 `metric_key_id` and `key#<id>` fallback labels
        // are exercised in whole-table and windowed summaries.
        for (ts, kid, val) in [
            (100.0, 1, 10.0),
            (110.0, 5, 25.0),
            (120.0, 10, 40.0),
            (130.0, 5, 35.0),
            (140.0, 999, 80.0),
            (200.0, 1, 90.0),
        ] {
            diesel::sql_query(format!(
                "INSERT INTO metrics (timestamp, metric_key_id, value) VALUES ({ts}, {kid}, {val})"
            ))
            .execute(&mut conn)
            .unwrap();
        }

        let snap = RuliteSnapshot::from_connection(&mut conn).unwrap();

        let sql_all: Vec<LeftJoinSummaryRow> = diesel::sql_query(
            "SELECT COALESCE(k.key, 'key#' || m.metric_key_id) AS key, \
             COUNT(*) AS c, SUM(m.value) AS s, AVG(m.value) AS a, \
             MIN(m.value) AS mn, MAX(m.value) AS mx \
             FROM metrics m \
             LEFT JOIN metric_keys k ON m.metric_key_id = k.id \
             GROUP BY m.metric_key_id \
             ORDER BY m.metric_key_id",
        )
        .load(&mut conn)
        .unwrap();

        let snap_all = snap.summary_by_key();
        assert_eq!(snap_all.len(), sql_all.len());
        for (sql, (name, agg)) in sql_all.iter().zip(snap_all.iter()) {
            assert_eq!(&sql.key, name);
            assert_eq!(sql.c, agg.count);
            assert_eq!(sql.s, agg.sum);
            assert_eq!(sql.a, agg.avg().unwrap());
            assert_eq!(sql.mn, agg.min.unwrap());
            assert_eq!(sql.mx, agg.max.unwrap());
        }

        let sql_win: Vec<LeftJoinSummaryRow> = diesel::sql_query(
            "SELECT COALESCE(k.key, 'key#' || m.metric_key_id) AS key, \
             COUNT(*) AS c, SUM(m.value) AS s, AVG(m.value) AS a, \
             MIN(m.value) AS mn, MAX(m.value) AS mx \
             FROM metrics m \
             LEFT JOIN metric_keys k ON m.metric_key_id = k.id \
             WHERE m.timestamp >= 105.0 AND m.timestamp <= 150.0 \
             GROUP BY m.metric_key_id \
             ORDER BY m.metric_key_id",
        )
        .load(&mut conn)
        .unwrap();

        let snap_win = snap.window_summary_by_key(105.0, 150.0);
        assert_eq!(snap_win.len(), sql_win.len());
        for (sql, (name, agg)) in sql_win.iter().zip(snap_win.iter()) {
            assert_eq!(&sql.key, name);
            assert_eq!(sql.c, agg.count);
            assert_eq!(sql.s, agg.sum);
            assert_eq!(sql.a, agg.avg().unwrap());
        }
    }
}
