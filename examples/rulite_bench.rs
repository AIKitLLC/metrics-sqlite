// diesel 2.3's `#[derive(QueryableByName)]` expansion triggers this lint on rustc >= 1.100.
#![allow(clippy::redundant_field_names)]

//! Bench: SQLite (diesel, as this crate uses it) vs the optional
//! rullite snapshot backend, on this crate's own analytics shapes.
//!
//! Run with:
//!   cargo run --release --example rulite_bench --features rulite-snapshot
//!
//! Discipline (from the rullite project): the exact-equality gate
//! runs FIRST, on integer-valued data whose f64 sums are exact
//! (< 2^53) in any order. If any result differs, the bench aborts
//! before printing a single timing. Timings are medians of repeated
//! runs on one machine; the snapshot load time is reported
//! separately and never hidden inside the query times.

use std::hint::black_box;
use std::time::Instant;

use diesel::prelude::*;
use diesel::sql_types::{BigInt, Double, Text};
use metrics_sqlite::MetricsDb;
use metrics_sqlite::rulite_snapshot::{FNV1A_64_OFFSET_BASIS, fnv1a_feed_export_row};

#[derive(QueryableByName, Debug, Clone, PartialEq)]
struct AggRow {
    #[diesel(sql_type = BigInt)]
    metric_key_id: i64,
    #[diesel(sql_type = Text)]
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

#[derive(QueryableByName, Debug, Clone, PartialEq)]
struct WinRow {
    #[diesel(sql_type = BigInt)]
    metric_key_id: i64,
    #[diesel(sql_type = Text)]
    key: String,
    #[diesel(sql_type = BigInt)]
    c: i64,
    #[diesel(sql_type = Double)]
    a: f64,
}

#[derive(QueryableByName, Debug)]
struct ExportRow {
    #[diesel(sql_type = BigInt)]
    id: i64,
    #[diesel(sql_type = Double)]
    timestamp: f64,
    #[diesel(sql_type = Text)]
    key: String,
    #[diesel(sql_type = Double)]
    value: f64,
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn main() -> anyhow::Result<()> {
    let rows: i64 = std::env::args()
        .nth(1)
        .map(|s| s.parse().expect("rows"))
        .unwrap_or(1_000_000);
    anyhow::ensure!(rows >= 1, "rows must be >= 1");
    let runs = 7usize;
    let orphan_key_id: i64 = 999;
    let orphan_x: i64 = (rows / 2).max(1);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("bench.db");
    let path_str = path.to_str().unwrap().to_string();

    // --- dataset: same schema as the crate's migrations, integer
    // values (exact in f64), 24 registered keys plus 1 orphaned
    // sample (`metric_key_id = 999`, absent from `metric_keys`),
    // timestamps 0.05s apart.
    {
        let mut conn = SqliteConnection::establish(&path_str)?;
        diesel::sql_query("CREATE TABLE metrics (id integer NOT NULL primary key autoincrement, timestamp real NOT NULL, metric_key_id integer NOT NULL, value integer NOT NULL)").execute(&mut conn)?;
        diesel::sql_query("CREATE INDEX metrics_timestamp_idx ON metrics (timestamp)")
            .execute(&mut conn)?;
        diesel::sql_query("CREATE INDEX metrics_key_id_idx ON metrics (metric_key_id)")
            .execute(&mut conn)?;
        diesel::sql_query("CREATE TABLE metric_keys (id integer NOT NULL primary key autoincrement, key text NOT NULL, unit text, description text)").execute(&mut conn)?;
        // Mark the crate's migrations as already applied (the DDL
        // above is their final state) so MetricsDb::new does not
        // try to re-run them over this hand-built schema.
        diesel::sql_query("CREATE TABLE __diesel_schema_migrations (version varchar(50) NOT NULL PRIMARY KEY, run_on timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP)").execute(&mut conn)?;
        diesel::sql_query("INSERT INTO __diesel_schema_migrations (version) VALUES ('20200811225311'), ('20220119204521')").execute(&mut conn)?;
        for k in 1..=24 {
            diesel::sql_query(format!(
                "INSERT INTO metric_keys (id, key) VALUES ({k}, 'metric.key.{k}')"
            ))
            .execute(&mut conn)?;
        }
        let t_gen = Instant::now();
        diesel::sql_query(format!(
            "INSERT INTO metrics (timestamp, metric_key_id, value) \
             WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x < {rows}) \
             SELECT 1700000000.0 + x * 0.05, \
                    CASE WHEN x = {orphan_x} THEN {orphan_key_id} ELSE (x % 24) + 1 END, \
                    (x * 48271) % 1000 \
             FROM n"
        ))
        .execute(&mut conn)?;
        println!(
            "dataset: {rows} rows, 24 keys + 1 orphan sample (key#{orphan_key_id}), generated in {:?}",
            t_gen.elapsed()
        );
    }

    let mut conn = SqliteConnection::establish(&path_str)?;
    let orphan_ts = 1700000000.0 + orphan_x as f64 * 0.05;
    let (w0, w1) = (
        (1700000000.0 + rows as f64 * 0.05 * 0.4).min(orphan_ts),
        (1700000000.0 + rows as f64 * 0.05 * 0.6).max(orphan_ts),
    );

    // --- baseline queries (SQLite via diesel, this crate's stack).
    // B1 and B2 use LEFT JOIN + `key#<id>` fallback to match the
    // snapshot's documented grouping over all `metrics.metric_key_id`
    // values (including samples whose key ID is absent from
    // `metric_keys`), whereas B3 uses INNER JOIN to match
    // `MetricsDb::export_to_csv`.
    let b1 = |conn: &mut SqliteConnection| -> anyhow::Result<Vec<AggRow>> {
        Ok(diesel::sql_query(
            "SELECT m.metric_key_id, COALESCE(k.key, 'key#' || m.metric_key_id) AS key, \
             COUNT(*) AS c, SUM(m.value) AS s, AVG(m.value) AS a, \
             MIN(m.value) AS mn, MAX(m.value) AS mx \
             FROM metrics m \
             LEFT JOIN metric_keys k ON m.metric_key_id = k.id \
             GROUP BY m.metric_key_id \
             ORDER BY m.metric_key_id",
        )
        .load(conn)?)
    };
    let b2 = |conn: &mut SqliteConnection| -> anyhow::Result<Vec<WinRow>> {
        Ok(diesel::sql_query(format!(
            "SELECT m.metric_key_id, COALESCE(k.key, 'key#' || m.metric_key_id) AS key, \
             COUNT(*) AS c, AVG(m.value) AS a \
             FROM metrics m \
             LEFT JOIN metric_keys k ON m.metric_key_id = k.id \
             WHERE m.timestamp >= {w0} AND m.timestamp <= {w1} \
             GROUP BY m.metric_key_id \
             ORDER BY m.metric_key_id"
        ))
        .load(conn)?)
    };
    let b3 = |conn: &mut SqliteConnection| -> anyhow::Result<(usize, u64)> {
        let rows: Vec<ExportRow> = diesel::sql_query(
            "SELECT m.id, m.timestamp, k.key, m.value \
             FROM metrics m \
             INNER JOIN metric_keys k ON m.metric_key_id = k.id \
             ORDER BY m.timestamp, m.id",
        )
        .load(conn)?;
        let mut hash = FNV1A_64_OFFSET_BASIS;
        for r in &rows {
            fnv1a_feed_export_row(&mut hash, r.id, r.timestamp, &r.key, r.value);
        }
        Ok((rows.len(), hash))
    };

    // --- snapshot load (timed separately, never hidden)
    let mut mdb = MetricsDb::new(&path)?;
    let t_load = Instant::now();
    let snap = mdb.rulite_snapshot()?;
    let load_ms = t_load.elapsed().as_secs_f64() * 1e3;
    assert_eq!(snap.rows(), rows as usize);

    // ================= EXACT-EQUALITY GATE =================
    let orphan_label = format!("key#{orphan_key_id}");
    let base1 = b1(&mut conn)?;
    let snap1 = snap.summary_by_key();
    assert_eq!(base1.len(), snap1.len(), "gate B1: key count differs");
    for (b, (name, s)) in base1.iter().zip(snap1.iter()) {
        assert_eq!(
            b.key, *name,
            "gate B1 metric_key_id={}: key name",
            b.metric_key_id
        );
        assert_eq!(b.c, s.count, "gate B1 {name}: count");
        assert_eq!(b.s, s.sum, "gate B1 {name}: sum");
        assert_eq!(b.a, s.avg().unwrap(), "gate B1 {name}: avg");
        assert_eq!(b.mn, s.min.unwrap(), "gate B1 {name}: min");
        assert_eq!(b.mx, s.max.unwrap(), "gate B1 {name}: max");
    }
    assert!(
        snap1.iter().any(|(name, _)| name == &orphan_label),
        "gate B1: missing orphan fallback group {orphan_label}"
    );
    let base2 = b2(&mut conn)?;
    let snap2 = snap.window_summary_by_key(w0, w1);
    assert_eq!(base2.len(), snap2.len(), "gate B2: key count differs");
    for (b, (name, s)) in base2.iter().zip(snap2.iter()) {
        assert_eq!(
            b.key, *name,
            "gate B2 metric_key_id={}: key name",
            b.metric_key_id
        );
        assert_eq!(b.c, s.count, "gate B2 {name}: count");
        assert_eq!(b.a, s.avg().unwrap(), "gate B2 {name}: avg");
    }
    assert!(
        snap2.iter().any(|(name, _)| name == &orphan_label),
        "gate B2: missing orphan fallback group {orphan_label}"
    );
    let base3 = b3(&mut conn)?;
    let snap3 = snap.export_checksum();
    assert_eq!(
        base3.0,
        (rows - 1) as usize,
        "gate B3: INNER JOIN export must exclude orphan row"
    );
    assert_eq!(base3, snap3, "gate B3: export FNV-1a 64-bit digest differs");
    println!("EXACT-EQUALITY GATE: PASS (B1 summary, B2 window, B3 export materialisation)");

    // ================= TIMING (medians) =================
    let time_it = |mut f: Box<dyn FnMut() -> anyhow::Result<()> + '_>| -> anyhow::Result<f64> {
        f()?; // warmup
        let mut ts = Vec::new();
        for _ in 0..runs {
            let t = Instant::now();
            f()?;
            ts.push(t.elapsed().as_secs_f64() * 1e3);
        }
        Ok(median(ts))
    };
    let t_b1 = time_it(Box::new(|| {
        black_box(b1(black_box(&mut conn))?);
        Ok(())
    }))?;
    let t_s1 = time_it(Box::new(|| {
        black_box(black_box(&snap).summary_by_key());
        Ok(())
    }))?;
    let t_b2 = time_it(Box::new(|| {
        black_box(b2(black_box(&mut conn))?);
        Ok(())
    }))?;
    let t_s2 = time_it(Box::new(|| {
        black_box(black_box(&snap).window_summary_by_key(black_box(w0), black_box(w1)));
        Ok(())
    }))?;
    let t_b3 = time_it(Box::new(|| {
        black_box(b3(black_box(&mut conn))?);
        Ok(())
    }))?;
    let t_s3 = time_it(Box::new(|| {
        black_box(black_box(&snap).export_checksum());
        Ok(())
    }))?;

    println!("\nmedian of {runs} runs, ms (snapshot load excluded from query times):");
    println!("  snapshot load (one-time)      : {load_ms:9.3}");
    println!("  B1 summary by key  SQLite     : {t_b1:9.3}");
    println!(
        "  B1 summary by key  rullite    : {t_s1:9.3}   ({:.1}x)",
        t_b1 / t_s1
    );
    println!("  B2 window avg/key  SQLite     : {t_b2:9.3}");
    println!(
        "  B2 window avg/key  rullite    : {t_s2:9.3}   ({:.1}x)",
        t_b2 / t_s2
    );
    println!("  B3 export materialise SQLite  : {t_b3:9.3}");
    println!(
        "  B3 export materialise rullite : {t_s3:9.3}   ({:.1}x)",
        t_b3 / t_s3
    );
    if t_b1 > t_s1 {
        let break_even = (load_ms / (t_b1 - t_s1)).ceil().max(1.0) as u64;
        println!(
            "  break-even for B1-shaped queries: snapshot pays off after ~{break_even} queries"
        );
    }
    Ok(())
}
