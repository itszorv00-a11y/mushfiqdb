use std::path::Path;
use std::time::Instant;

use mushfiqdb::engine::Database;

fn rows(r: &mushfiqdb::engine::QueryResult) -> usize {
    r.rows.len()
}

fn main() {
    let dir = std::env::temp_dir().join(format!("mushfiq_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(Path::new(&dir)).expect("open");

    db.exec("CREATE TABLE bench (id INT PRIMARY KEY, name TEXT, score INT)")
        .expect("create");

    let t0 = Instant::now();
    const DURABLE: usize = 2_000;
    for i in 0..DURABLE {
        db.exec(&format!(
            "INSERT INTO bench VALUES ({}, 'name{}', {})",
            i,
            i,
            i % 1000
        ))
        .expect("insert");
    }
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "insert (sync=FULL)  {:>8} rows  {:>10.0} rows/s",
        DURABLE,
        DURABLE as f64 / dt
    );

    db.exec("PRAGMA synchronous = NORMAL").expect("pragma");

    const N: usize = 50_000;
    let t0 = Instant::now();
    for i in DURABLE..N {
        db.exec(&format!(
            "INSERT INTO bench VALUES ({}, 'name{}', {})",
            i,
            i,
            i % 1000
        ))
        .expect("insert");
    }
    let ins = t0.elapsed().as_secs_f64();
    println!(
        "insert (sync=NORMAL){:>8} rows  {:>10.0} rows/s",
        N - DURABLE,
        (N - DURABLE) as f64 / ins
    );

    let t0 = Instant::now();
    const LOOKUPS: usize = 20_000;
    for i in 0..LOOKUPS {
        let k = (i * 7919) % N;
        let r = db
            .exec(&format!("SELECT name, score FROM bench WHERE id = {}", k))
            .expect("lookup");
        assert_eq!(rows(&r), 1);
    }
    let lk = t0.elapsed().as_secs_f64();
    println!(
        "point lookup        {:>8} qry   {:>10.0} qry/s",
        LOOKUPS,
        LOOKUPS as f64 / lk
    );

    let t0 = Instant::now();
    let r = db
        .exec("SELECT id, name, score FROM bench WHERE id >= 10000 AND id < 30000")
        .expect("range");
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "range scan          {:>8} rows  {:>10.1} ms",
        rows(&r),
        dt * 1000.0
    );
    assert_eq!(rows(&r), 20_000);

    let t0 = Instant::now();
    let r = db
        .exec("SELECT score, COUNT(*), AVG(score) FROM bench GROUP BY score")
        .expect("agg");
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "group aggregate     {:>8} grps  {:>10.1} ms",
        rows(&r),
        dt * 1000.0
    );
    assert_eq!(rows(&r), 1000);

    let t0 = Instant::now();
    for i in 0..5_000 {
        db.exec(&format!(
            "UPDATE bench SET score = score + 1 WHERE id = {}",
            (i * 7919) % N
        ))
        .expect("update");
    }
    let upd = t0.elapsed().as_secs_f64();
    println!(
        "update              {:>8} stmt  {:>10.0} stmt/s",
        5_000,
        5_000_f64 / upd
    );

    let t0 = Instant::now();
    db.exec("DELETE FROM bench WHERE id BETWEEN 0 AND 24999")
        .expect("delete");
    let del = t0.elapsed().as_secs_f64();
    let r = db.exec("SELECT COUNT(*) FROM bench").expect("count");
    println!(
        "delete 25k rows     {:>8} left  {:>10.1} ms",
        rows(&r),
        del * 1000.0
    );

    let _ = std::fs::remove_dir_all(&dir);
}
