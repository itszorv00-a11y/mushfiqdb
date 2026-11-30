//! Stress and fuzz tests: model-based B+tree verification, crash-recovery
//! fuzzing, and a concurrency smoke test.

use mushfiqdb::engine::Database;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Tiny deterministic LCG so the fuzz is reproducible.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 11
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn tmpdir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mushfiq-stress-{}-{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn exec(db: &Database, sql: &str) -> mushfiqdb::engine::QueryResult {
    db.exec(sql)
        .unwrap_or_else(|e| panic!("exec {:?} failed: {}", sql, e))
}

#[test]
fn btree_model_based_fuzz() {
    let dir = tmpdir("btree");
    let db = Database::open(&dir).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    let mut model: BTreeMap<i64, i64> = BTreeMap::new();
    let mut rng = Lcg(0x5EED_1234);

    for round in 0..20000 {
        let k = (rng.below(6000)) as i64;
        match rng.below(10) {
            0..=5 => {
                let v = (rng.below(1_000_000)) as i64;
                let dup = model.contains_key(&k);
                let res = db.exec(&format!("INSERT INTO t VALUES ({}, {})", k, v));
                if dup {
                    assert!(
                        res.is_err(),
                        "round {}: expected duplicate-key error",
                        round
                    );
                } else {
                    res.unwrap_or_else(|e| panic!("round {}: insert failed: {}", round, e));
                    model.insert(k, v);
                }
            }
            6..=7 => {
                let had = model.remove(&k).is_some();
                let res = db.exec(&format!("DELETE FROM t WHERE id = {}", k));
                if had {
                    res.unwrap_or_else(|e| panic!("round {}: delete failed: {}", round, e));
                } else {
                    let n = res.unwrap().rows_affected;
                    assert_eq!(n, 0, "round {}: deleted a phantom row", round);
                }
            }
            _ => {
                let v = (rng.below(1_000_000)) as i64;
                if model.contains_key(&k) {
                    db.exec(&format!("UPDATE t SET v = {} WHERE id = {}", v, k))
                        .unwrap_or_else(|e| panic!("round {}: update failed: {}", round, e));
                    model.insert(k, v);
                }
            }
        }
        if round % 4000 == 3999 {
            // spot-check a scan against the model
            let r = exec(&db, "SELECT id, v FROM t");
            assert_eq!(r.rows.len(), model.len(), "round {}", round);
            for (i, (k, v)) in model.iter().enumerate() {
                assert_eq!(
                    r.rows[i][0],
                    mushfiqdb::types::Value::Int(*k),
                    "round {}",
                    round
                );
                assert_eq!(
                    r.rows[i][1],
                    mushfiqdb::types::Value::Int(*v),
                    "round {}",
                    round
                );
            }
        }
    }

    // Full-tree verification, including restart durability.
    drop(db);
    let db = Database::open(&dir).unwrap();
    let r = exec(&db, "SELECT id, v FROM t");
    assert_eq!(r.rows.len(), model.len());
    for (i, (k, v)) in model.iter().enumerate() {
        assert_eq!(r.rows[i][0], mushfiqdb::types::Value::Int(*k));
        assert_eq!(r.rows[i][1], mushfiqdb::types::Value::Int(*v));
    }
    // point lookups
    for (k, v) in model.iter().take(50) {
        let r = exec(&db, &format!("SELECT v FROM t WHERE id = {}", k));
        assert_eq!(r.rows[0][0], mushfiqdb::types::Value::Int(*v));
    }
}

#[test]
fn crash_recovery_fuzz() {
    let dir = tmpdir("crash");
    let mut model: BTreeMap<i64, i64> = BTreeMap::new();
    let mut rng = Lcg(0xC0FFEE);
    let mut committed_batches = 0u64;

    for cycle in 0..8 {
        {
            let db = Database::open(&dir).unwrap();
            if cycle == 0 {
                exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
            } else {
                // everything committed before the simulated crash must be there
                let r = exec(&db, "SELECT id, v FROM t");
                assert_eq!(r.rows.len(), model.len(), "cycle {}", cycle);
                for (i, (k, v)) in model.iter().enumerate() {
                    assert_eq!(
                        r.rows[i][0],
                        mushfiqdb::types::Value::Int(*k),
                        "cycle {}",
                        cycle
                    );
                    assert_eq!(
                        r.rows[i][1],
                        mushfiqdb::types::Value::Int(*v),
                        "cycle {}",
                        cycle
                    );
                }
            }
            for _ in 0..30 {
                let k = rng.below(500) as i64;
                match rng.below(3) {
                    0 => {
                        let v = rng.below(1_000_000) as i64;
                        model.entry(k).or_insert_with(|| {
                            committed_batches += 1;
                            exec(&db, &format!("INSERT INTO t VALUES ({}, {})", k, v));
                            v
                        });
                    }
                    1 => {
                        let v = rng.below(1_000_000) as i64;
                        if model.contains_key(&k) {
                            exec(&db, &format!("UPDATE t SET v = {} WHERE id = {}", v, k));
                            model.insert(k, v);
                        }
                    }
                    _ => {
                        if model.remove(&k).is_some() {
                            exec(&db, &format!("DELETE FROM t WHERE id = {}", k));
                        }
                    }
                }
            }
            // Simulate a crash: Drop's checkpoint must not run.
            std::mem::forget(db);
        }
        let _ = committed_batches;
        let db = Database::open(&dir).unwrap();
        let r = exec(&db, "SELECT id, v FROM t");
        assert_eq!(r.rows.len(), model.len(), "cycle {} after recovery", cycle);
        for (i, (k, v)) in model.iter().enumerate() {
            assert_eq!(
                r.rows[i][0],
                mushfiqdb::types::Value::Int(*k),
                "cycle {}",
                cycle
            );
            assert_eq!(
                r.rows[i][1],
                mushfiqdb::types::Value::Int(*v),
                "cycle {}",
                cycle
            );
        }
        drop(db);
    }
}

#[test]
fn concurrent_sessions_smoke() {
    let dir = tmpdir("concurrent");
    let db = std::sync::Arc::new(Database::open(&dir).unwrap());
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");

    let mut handles = Vec::new();
    for w in 0..4u64 {
        let db = db.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..250u64 {
                let k = w * 1000 + i;
                db.exec(&format!("INSERT INTO t VALUES ({}, {})", k, i))
                    .unwrap_or_else(|e| panic!("insert {} failed: {}", k, e));
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let r = exec(&db, "SELECT COUNT(*) FROM t");
    assert_eq!(r.rows[0][0], mushfiqdb::types::Value::Int(1000));

    let mut readers = Vec::new();
    for _ in 0..4 {
        let db = db.clone();
        readers.push(std::thread::spawn(move || {
            for _ in 0..50 {
                let r = db.exec("SELECT COUNT(*) FROM t").unwrap();
                assert_eq!(r.rows[0][0], mushfiqdb::types::Value::Int(1000));
            }
        }));
    }
    for h in readers {
        h.join().unwrap();
    }
}
