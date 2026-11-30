//! End-to-end engine tests: SQL surface, MVCC semantics, WAL recovery,
//! and durability across restarts.

use mushfiqdb::engine::{Database, QueryResult};
use mushfiqdb::types::{DbError, Value};
use std::path::PathBuf;

fn tmpdir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mushfiq-e2e-{}-{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn exec(db: &Database, sql: &str) -> QueryResult {
    db.exec(sql)
        .unwrap_or_else(|e| panic!("exec {:?} failed: {}", sql, e))
}

fn must_fail(db: &Database, sql: &str, check: impl Fn(&DbError) -> bool) {
    match db.exec(sql) {
        Ok(_) => panic!("expected failure for {:?}", sql),
        Err(e) => assert!(check(&e), "wrong error for {:?}: {}", sql, e),
    }
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int(i) => *i,
        other => panic!("expected int, got {:?}", other),
    }
}

#[test]
fn sql_lifecycle() {
    let dir = tmpdir("lifecycle");
    let db = Database::open(&dir).unwrap();

    exec(
        &db,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT, active BOOL)",
    );
    exec(&db, "INSERT INTO users VALUES (1, 'Rahim', 30, TRUE), (2, 'Karim', 25, TRUE), (3, 'Salma', 41, FALSE)");

    let res = exec(
        &db,
        "SELECT id, name FROM users WHERE age > 26 ORDER BY id DESC",
    );
    assert_eq!(res.rows.len(), 2);
    assert_eq!(int(&res.rows[0][0]), 3);
    assert_eq!(int(&res.rows[1][0]), 1);

    let res = exec(&db, "SELECT id FROM users WHERE name = 'Karim'");
    assert_eq!(res.rows.len(), 1);
    assert_eq!(int(&res.rows[0][0]), 2);

    exec(&db, "UPDATE users SET age = age + 1 WHERE id = 2");
    let res = exec(&db, "SELECT age FROM users WHERE id = 2");
    assert_eq!(int(&res.rows[0][0]), 26);

    exec(&db, "DELETE FROM users WHERE active = FALSE");
    let res = exec(&db, "SELECT id FROM users");
    assert_eq!(res.rows.len(), 2);

    exec(&db, "DROP TABLE users");
    must_fail(&db, "SELECT * FROM users", |e| {
        matches!(e, DbError::Bind(_))
    });
}

#[test]
fn transactions_commit_and_rollback() {
    let dir = tmpdir("tx");
    let db = Database::open(&dir).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
    exec(&db, "INSERT INTO t VALUES (1, 'a')");

    exec(&db, "BEGIN");
    exec(&db, "INSERT INTO t VALUES (2, 'b')");
    exec(&db, "DELETE FROM t WHERE id = 1");
    // read-your-own-writes inside the transaction
    let res = exec(&db, "SELECT id FROM t");
    assert_eq!(res.rows.len(), 1);
    assert_eq!(int(&res.rows[0][0]), 2);
    exec(&db, "ROLLBACK");

    let res = exec(&db, "SELECT id FROM t");
    assert_eq!(res.rows.len(), 1);
    assert_eq!(int(&res.rows[0][0]), 1);

    exec(&db, "BEGIN");
    exec(&db, "INSERT INTO t VALUES (3, 'c')");
    exec(&db, "UPDATE t SET v = 'x' WHERE id = 3");
    exec(&db, "COMMIT");
    let res = exec(&db, "SELECT v FROM t WHERE id = 3");
    assert_eq!(res.rows[0][0], Value::Text("x".into()));

    must_fail(&db, "COMMIT", |e| matches!(e, DbError::Exec(_)));
    must_fail(
        &db,
        "INSERT INTO t VALUES (1, 'dup')",
        |e| matches!(e, DbError::Exec(m) if m.contains("duplicate")),
    );
}

#[test]
fn wal_recovery_replays_committed_transactions() {
    let dir = tmpdir("recovery");
    {
        let db = Database::open(&dir).unwrap();
        exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
        exec(
            &db,
            "INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')",
        );
        exec(&db, "DELETE FROM t WHERE id = 2");
        exec(&db, "UPDATE t SET v = 'ONE' WHERE id = 1");
        // Simulate a crash: leak the database so Drop's checkpoint never runs
        // and the WAL is the only source of truth.
        std::mem::forget(db);
    }
    // Give the OS a moment; the committed WAL records were already fsynced.
    let db = Database::open(&dir).unwrap();
    let res = exec(&db, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(res.rows.len(), 2);
    assert_eq!(res.rows[0][1], Value::Text("ONE".into()));
    assert_eq!(int(&res.rows[1][0]), 3);

    // A second clean restart must not double-replay.
    drop(db);
    let db = Database::open(&dir).unwrap();
    let res = exec(&db, "SELECT id FROM t ORDER BY id");
    assert_eq!(res.rows.len(), 2);
}

#[test]
fn durability_across_restart() {
    let dir = tmpdir("durability");
    {
        let db = Database::open(&dir).unwrap();
        exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
        for i in 0..500 {
            exec(&db, &format!("INSERT INTO t VALUES ({}, 'row-{}')", i, i));
        }
        db.checkpoint().unwrap();
        for i in 500..600 {
            exec(&db, &format!("INSERT INTO t VALUES ({}, 'row-{}')", i, i));
        }
    }
    let db = Database::open(&dir).unwrap();
    let res = exec(&db, "SELECT id FROM t WHERE id = 599");
    assert_eq!(res.rows.len(), 1);
    let res = exec(&db, "SELECT id FROM t");
    assert_eq!(res.rows.len(), 600);
}

#[test]
fn ddl_and_type_coercion() {
    let dir = tmpdir("ddl");
    let db = Database::open(&dir).unwrap();

    exec(
        &db,
        "CREATE TABLE IF NOT EXISTS m (id INT PRIMARY KEY, x FLOAT, ok BOOL)",
    );
    exec(
        &db,
        "CREATE TABLE IF NOT EXISTS m (id INT PRIMARY KEY, x FLOAT, ok BOOL)",
    );
    must_fail(&db, "CREATE TABLE m (id INT PRIMARY KEY)", |e| {
        matches!(e, DbError::Bind(_))
    });
    must_fail(
        &db,
        "CREATE TABLE bad (id INT PRIMARY KEY, other INT PRIMARY KEY)",
        |e| matches!(e, DbError::Bind(_)),
    );

    exec(&db, "INSERT INTO m VALUES (1, 2.5, TRUE), (2, NULL, FALSE)");
    // INT literal into FLOAT column is promoted
    exec(&db, "INSERT INTO m VALUES (3, 7, TRUE)");
    must_fail(&db, "INSERT INTO m VALUES (4, 'nope', TRUE)", |e| {
        matches!(e, DbError::Bind(_))
    });
    must_fail(&db, "INSERT INTO m VALUES (NULL, 1.0, TRUE)", |e| {
        matches!(e, DbError::Bind(_))
    });

    let res = exec(&db, "SELECT x FROM m WHERE id = 3");
    match &res.rows[0][0] {
        Value::Float(f) => assert!((f - 7.0).abs() < 1e-9),
        other => panic!("expected float, got {:?}", other),
    }
}

#[test]
fn text_primary_keys() {
    let dir = tmpdir("textpk");
    let db = Database::open(&dir).unwrap();
    exec(&db, "CREATE TABLE cities (name TEXT PRIMARY KEY, pop INT)");
    exec(
        &db,
        "INSERT INTO cities VALUES ('Dhaka', 21000000), ('Chattogram', 5000000)",
    );
    let res = exec(&db, "SELECT pop FROM cities WHERE name = 'Dhaka'");
    assert_eq!(int(&res.rows[0][0]), 21000000);
    must_fail(
        &db,
        "INSERT INTO cities VALUES ('Dhaka', 1)",
        |e| matches!(e, DbError::Exec(m) if m.contains("duplicate")),
    );
    let res = exec(&db, "SELECT name FROM cities ORDER BY name DESC");
    assert_eq!(res.rows[0][0], Value::Text("Dhaka".into()));
}

#[test]
fn mvcc_version_chains() {
    use mushfiqdb::mvcc::{self, Version};

    let mut list = Vec::new();
    mvcc::apply_version(
        &mut list,
        Version {
            commit_ts: 1,
            tombstone: false,
            payload: b"v1".to_vec(),
        },
        0,
    );
    mvcc::apply_version(
        &mut list,
        Version {
            commit_ts: 3,
            tombstone: false,
            payload: b"v3".to_vec(),
        },
        0,
    );
    mvcc::apply_version(
        &mut list,
        Version {
            commit_ts: 5,
            tombstone: true,
            payload: Vec::new(),
        },
        0,
    );

    // A snapshot at ts 2 sees v1; at 4 sees v3; at 6 sees the tombstone.
    assert_eq!(mvcc::visible_version(&list, 2).unwrap().payload, b"v1");
    assert_eq!(mvcc::visible_version(&list, 4).unwrap().payload, b"v3");
    assert!(mvcc::visible_version(&list, 6).unwrap().tombstone);
    assert!(mvcc::visible_version(&list, 0).is_none());

    // Round-trip through the on-disk encoding.
    let encoded = mvcc::encode_versions(&list);
    let decoded = mvcc::decode_versions(&encoded).unwrap();
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[0].commit_ts, 5);

    // GC with a snapshot floor at ts 6 keeps versions a live snapshot at
    // ts 6 could still read: v7 (newest) and the tombstone at 5 (newest
    // version at or below the floor), dropping v1 and v3.
    mvcc::apply_version(
        &mut list,
        Version {
            commit_ts: 7,
            tombstone: false,
            payload: b"v7".to_vec(),
        },
        6,
    );
    let kept: Vec<u64> = list.iter().map(|v| v.commit_ts).collect();
    assert_eq!(kept, vec![7, 5]);
}
