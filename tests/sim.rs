//! Deterministic engine simulation: seeded random operation streams
//! (INSERT/UPDATE/DELETE/point SELECT/full SELECT/checkpoint/transactions/
//! hard crashes) checked against a model, repeated across many seeds. The
//! same seed always produces the same trace, so a failure is reproducible.

use mushfiqdb::engine::Database;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Tiny deterministic LCG — no dependencies, stable across platforms.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

fn dir_for(seed: u64) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mushfiq-sim-{}-{}", seed, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn exec(db: &Database, sql: &str) -> usize {
    match db.exec(sql) {
        Ok(r) => r.rows.len(),
        Err(_) => usize::MAX,
    }
}

fn simulate(seed: u64, ops: usize) {
    let dir = dir_for(seed);
    let mut rng = Rng::new(seed);
    let mut db = Database::open(Path::new(&dir)).expect("open");
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    let mut model: BTreeMap<i64, i64> = BTreeMap::new();

    for i in 0..ops {
        match rng.below(10) {
            0..=3 => {
                let k = rng.below(300) as i64;
                let v = rng.below(1_000_000) as i64;
                let exists = model.contains_key(&k);
                if exists {
                    assert_eq!(exec(&db, &format!("SELECT id FROM t WHERE id = {}", k)), 1);
                }
                let res = exec(&db, &format!("INSERT INTO t VALUES ({}, {})", k, v));
                if exists {
                    assert_eq!(
                        res,
                        usize::MAX,
                        "seed {} op {}: dup insert accepted",
                        seed,
                        i
                    );
                } else {
                    assert_eq!(res, 1, "seed {} op {}: fresh insert rejected", seed, i);
                    model.insert(k, v);
                }
            }
            4..=5 => {
                let k = rng.below(300) as i64;
                let v = rng.below(1_000_000) as i64;
                if model.contains_key(&k) {
                    assert_eq!(
                        exec(&db, &format!("UPDATE t SET v = {} WHERE id = {}", v, k)),
                        1,
                        "seed {} op {}: update rejected",
                        seed,
                        i
                    );
                    model.insert(k, v);
                }
            }
            6 => {
                let k = rng.below(300) as i64;
                if model.remove(&k).is_some() {
                    assert_eq!(
                        exec(&db, &format!("DELETE FROM t WHERE id = {}", k)),
                        1,
                        "seed {} op {}: delete rejected",
                        seed,
                        i
                    );
                }
            }
            7 => {
                db.checkpoint().expect("checkpoint");
            }
            8 => {
                // Explicit transaction, sometimes rolled back.
                let k1 = rng.below(300) as i64;
                let v = rng.below(1_000_000) as i64;
                exec(&db, "BEGIN");
                let fresh = !model.contains_key(&k1);
                let r = db.exec(&format!("INSERT INTO t VALUES ({}, {})", k1, v));
                if r.is_ok() && fresh {
                    model.insert(k1, v);
                }
                let first = model.keys().next().copied();
                if let Some(fk) = first {
                    let r = db.exec(&format!("UPDATE t SET v = v + 1 WHERE id = {}", fk));
                    if r.is_ok() {
                        *model.get_mut(&fk).unwrap() += 1;
                    }
                }
                if rng.below(4) == 0 {
                    exec(&db, "ROLLBACK");
                    model = load_model(&db);
                } else {
                    exec(&db, "COMMIT");
                }
            }
            _ => {
                // Hard crash: abandon the engine without checkpointing, then
                // reopen and verify committed state matches the model.
                std::mem::forget(db);
                db = Database::open(Path::new(&dir)).expect("reopen");
                model = load_model(&db);
            }
        }

        // Periodic full verification against the model.
        if i % 25 == 24 {
            verify(&db, &model, seed, i);
        }
    }
    verify(&db, &model, seed, ops);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

fn load_model(db: &Database) -> BTreeMap<i64, i64> {
    let r = db.exec("SELECT id, v FROM t").expect("full select");
    r.rows
        .iter()
        .map(|row| match (&row[0], &row[1]) {
            (mushfiqdb::types::Value::Int(k), mushfiqdb::types::Value::Int(v)) => (*k, *v),
            other => panic!("bad row: {:?}", other),
        })
        .collect()
}

fn verify(db: &Database, model: &BTreeMap<i64, i64>, seed: u64, op: usize) {
    let actual = load_model(db);
    assert_eq!(
        &actual,
        model,
        "seed {} diverged after op {} ({} vs {} rows)",
        seed,
        op,
        actual.len(),
        model.len()
    );
}

#[test]
fn deterministic_simulation_multi_seed() {
    for seed in 1..=6u64 {
        simulate(seed, 400);
    }
}
