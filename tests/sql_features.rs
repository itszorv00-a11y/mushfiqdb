//! Tests for the extended SQL surface: aggregates, GROUP BY/HAVING,
//! LIKE/IN/BETWEEN/IS NULL, JOIN, multi-key ORDER BY, OFFSET.

use mushfiqdb::engine::{Database, QueryResult};
use mushfiqdb::types::Value;
use std::path::PathBuf;

fn tmpdir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mushfiq-sql-{}-{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn exec(db: &Database, sql: &str) -> QueryResult {
    db.exec(sql)
        .unwrap_or_else(|e| panic!("exec {:?} failed: {}", sql, e))
}

fn cell(res: &QueryResult, r: usize, c: usize) -> Value {
    res.rows[r][c].clone()
}

fn seed(db: &Database) {
    exec(
        db,
        "CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, dept TEXT, salary INT, mgr INT)",
    );
    exec(
        db,
        "
        INSERT INTO emp VALUES
            (1, 'Rahim',  'eng', 100, NULL),
            (2, 'Karim',  'eng', 90,  1),
            (3, 'Salma',  'ops', 80,  1),
            (4, 'Juthi',  'ops', 70,  3),
            (5, 'Noman',  'eng', 60,  2),
            (6, 'Pavel',  NULL,  50,  3)",
    );
}

#[test]
fn aggregates_with_and_without_group_by() {
    let db = Database::open(&tmpdir("agg")).unwrap();
    seed(&db);

    let r = exec(
        &db,
        "SELECT COUNT(*), SUM(salary), AVG(salary), MIN(salary), MAX(salary) FROM emp",
    );
    assert_eq!(cell(&r, 0, 0), Value::Int(6));
    assert_eq!(cell(&r, 0, 1), Value::Int(450));
    assert_eq!(cell(&r, 0, 2), Value::Float(75.0));
    assert_eq!(cell(&r, 0, 3), Value::Int(50));
    assert_eq!(cell(&r, 0, 4), Value::Int(100));

    let r = exec(
        &db,
        "SELECT dept, COUNT(*) AS n, SUM(salary) AS total FROM emp GROUP BY dept ORDER BY dept",
    );
    assert_eq!(r.rows.len(), 3);
    assert_eq!(cell(&r, 0, 0), Value::Null);
    assert_eq!(cell(&r, 0, 1), Value::Int(1));
    assert_eq!(cell(&r, 1, 0), Value::Text("eng".into()));
    assert_eq!(cell(&r, 1, 1), Value::Int(3));
    assert_eq!(cell(&r, 1, 2), Value::Int(250));
    assert_eq!(cell(&r, 2, 0), Value::Text("ops".into()));
    assert_eq!(cell(&r, 2, 2), Value::Int(150));

    let r = exec(&db, "SELECT COUNT(*) FROM emp WHERE salary > 1000");
    assert_eq!(cell(&r, 0, 0), Value::Int(0));
    let r = exec(&db, "SELECT SUM(salary) FROM emp WHERE salary > 1000");
    assert_eq!(cell(&r, 0, 0), Value::Null);

    let r = exec(&db, "SELECT COUNT(mgr) FROM emp");
    assert_eq!(cell(&r, 0, 0), Value::Int(5));

    let r = exec(&db, "SELECT dept, SUM(salary) AS t FROM emp GROUP BY dept HAVING SUM(salary) >= 200 ORDER BY dept");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(cell(&r, 0, 0), Value::Text("eng".into()));
}

#[test]
fn like_in_between_is_null() {
    let db = Database::open(&tmpdir("preds")).unwrap();
    seed(&db);

    let r = exec(&db, "SELECT name FROM emp WHERE name LIKE 'k%'");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(cell(&r, 0, 0), Value::Text("Karim".into()));

    let r = exec(
        &db,
        "SELECT name FROM emp WHERE name LIKE '%a_' ORDER BY name",
    );
    assert_eq!(r.rows.len(), 1);
    assert_eq!(cell(&r, 0, 0), Value::Text("Noman".into()));

    let r = exec(&db, "SELECT name FROM emp WHERE name NOT LIKE '%i%'");
    assert_eq!(r.rows.len(), 3);

    let r = exec(&db, "SELECT id FROM emp WHERE dept IS NULL");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(cell(&r, 0, 0), Value::Int(6));

    let r = exec(&db, "SELECT id FROM emp WHERE mgr IS NOT NULL AND mgr = 1");
    assert_eq!(r.rows.len(), 2);

    let r = exec(&db, "SELECT id FROM emp WHERE salary BETWEEN 70 AND 90");
    assert_eq!(r.rows.len(), 3);

    let r = exec(&db, "SELECT id FROM emp WHERE salary NOT BETWEEN 60 AND 90");
    assert_eq!(r.rows.len(), 2);

    let r = exec(
        &db,
        "SELECT id FROM emp WHERE dept IN ('eng', 'ops') ORDER BY id",
    );
    assert_eq!(r.rows.len(), 5);

    let r = exec(
        &db,
        "SELECT id FROM emp WHERE dept NOT IN ('eng') AND dept IS NOT NULL",
    );
    assert_eq!(r.rows.len(), 2);
}

#[test]
fn order_limit_offset_expressions() {
    let db = Database::open(&tmpdir("order")).unwrap();
    seed(&db);

    let r = exec(
        &db,
        "SELECT name, salary FROM emp ORDER BY salary DESC, name ASC",
    );
    assert_eq!(cell(&r, 0, 0), Value::Text("Rahim".into()));
    assert_eq!(cell(&r, 1, 0), Value::Text("Karim".into()));
    assert_eq!(cell(&r, 5, 0), Value::Text("Pavel".into()));

    let r = exec(&db, "SELECT name FROM emp ORDER BY salary LIMIT 2 OFFSET 3");
    assert_eq!(r.rows.len(), 2);
    assert_eq!(cell(&r, 0, 0), Value::Text("Salma".into()));
    assert_eq!(cell(&r, 1, 0), Value::Text("Karim".into()));

    let r = exec(
        &db,
        "SELECT name, salary * 2 AS double_pay FROM emp WHERE id = 3",
    );
    assert_eq!(r.headers[1], "double_pay");
    assert_eq!(cell(&r, 0, 1), Value::Int(160));

    let r = exec(&db, "SELECT name, salary + 5 FROM emp WHERE salary = 90");
    assert_eq!(cell(&r, 0, 1), Value::Int(95));
}

#[test]
fn inner_join_two_tables() {
    let db = Database::open(&tmpdir("join")).unwrap();
    exec(&db, "CREATE TABLE dept (name TEXT PRIMARY KEY, floor INT)");
    exec(&db, "INSERT INTO dept VALUES ('eng', 3), ('ops', 5)");
    seed(&db);

    let r = exec(
        &db,
        "
        SELECT emp.name, dept.floor
        FROM emp JOIN dept ON emp.dept = dept.name
        ORDER BY emp.id",
    );
    assert_eq!(r.rows.len(), 5);
    assert_eq!(cell(&r, 0, 0), Value::Text("Rahim".into()));
    assert_eq!(cell(&r, 0, 1), Value::Int(3));
    assert_eq!(cell(&r, 3, 0), Value::Text("Juthi".into()));
    assert_eq!(cell(&r, 3, 1), Value::Int(5));

    let r = exec(
        &db,
        "
        SELECT d.name, COUNT(*) AS n
        FROM emp AS e JOIN dept AS d ON e.dept = d.name
        GROUP BY d.name
        ORDER BY n DESC, d.name",
    );
    assert_eq!(r.rows.len(), 2);
    assert_eq!(cell(&r, 0, 0), Value::Text("eng".into()));
    assert_eq!(cell(&r, 0, 1), Value::Int(3));

    let r = exec(
        &db,
        "
        SELECT e1.name, e2.name
        FROM emp AS e1 JOIN emp AS e2 ON e1.id = e2.mgr
        WHERE e1.dept = 'eng'
        ORDER BY e1.id, e2.id",
    );
    assert_eq!(r.rows.len(), 3);
    assert_eq!(cell(&r, 0, 0), Value::Text("Rahim".into()));
    assert_eq!(cell(&r, 0, 1), Value::Text("Karim".into()));

    let r = exec(
        &db,
        "SELECT emp.name FROM emp JOIN dept ON emp.dept = dept.name WHERE dept.floor = 5",
    );
    assert_eq!(r.rows.len(), 2);
}

#[test]
fn update_delete_with_new_predicates() {
    let db = Database::open(&tmpdir("upd")).unwrap();
    seed(&db);

    exec(
        &db,
        "UPDATE emp SET salary = salary + 10 WHERE name LIKE 'K%'",
    );
    let r = exec(&db, "SELECT salary FROM emp WHERE name = 'Karim'");
    assert_eq!(cell(&r, 0, 0), Value::Int(100));

    exec(&db, "UPDATE emp SET salary = 0 WHERE dept IN ('ops')");
    let r = exec(
        &db,
        "SELECT COUNT(*) FROM emp WHERE dept = 'ops' AND salary = 0",
    );
    assert_eq!(cell(&r, 0, 0), Value::Int(2));

    exec(&db, "DELETE FROM emp WHERE salary BETWEEN 0 AND 59");
    let r = exec(&db, "SELECT COUNT(*) FROM emp");
    assert_eq!(cell(&r, 0, 0), Value::Int(3));
}

#[test]
fn secondary_index_lookup_and_maintenance() {
    let dir = tmpdir("index");
    let db = Database::open(&dir).unwrap();
    seed(&db);

    exec(&db, "CREATE INDEX idx_dept ON emp (dept)");
    exec(&db, "CREATE INDEX idx_salary ON emp (salary)");

    // Duplicates are fine; lookups return every matching row.
    let r = exec(&db, "SELECT id FROM emp WHERE dept = 'eng' ORDER BY id");
    assert_eq!(r.rows.len(), 3);
    assert_eq!(cell(&r, 0, 0), Value::Int(1));
    assert_eq!(cell(&r, 2, 0), Value::Int(5));

    let r = exec(&db, "SELECT id FROM emp WHERE salary = 80");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(cell(&r, 0, 0), Value::Int(3));

    // UPDATE moves the row between index entries.
    exec(&db, "UPDATE emp SET dept = 'hr' WHERE id = 5");
    let r = exec(&db, "SELECT id FROM emp WHERE dept = 'hr'");
    assert_eq!(r.rows.len(), 1);
    let r = exec(&db, "SELECT id FROM emp WHERE dept = 'eng' ORDER BY id");
    assert_eq!(r.rows.len(), 2);

    // DELETE drops the entry.
    exec(&db, "DELETE FROM emp WHERE id = 2");
    let r = exec(&db, "SELECT id FROM emp WHERE dept = 'eng'");
    assert_eq!(r.rows.len(), 1);

    // INSERT adds a new entry.
    exec(&db, "INSERT INTO emp VALUES (7, 'Alia', 'eng', 55, 4)");
    let r = exec(&db, "SELECT id FROM emp WHERE dept = 'eng' ORDER BY id");
    assert_eq!(r.rows.len(), 2);
    assert_eq!(cell(&r, 1, 0), Value::Int(7));

    // NULL is never matched by an index lookup.
    let r = exec(&db, "SELECT id FROM emp WHERE dept IS NULL");
    assert_eq!(r.rows.len(), 1);

    // The index survives restart and stays consistent.
    drop(db);
    let db = Database::open(&dir).unwrap();
    let r = exec(&db, "SELECT id FROM emp WHERE dept = 'eng' ORDER BY id");
    assert_eq!(r.rows.len(), 2);
    assert_eq!(cell(&r, 0, 0), Value::Int(1));
    let r = exec(&db, "SELECT id FROM emp WHERE salary = 70");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(cell(&r, 0, 0), Value::Int(4));

    exec(&db, "DROP INDEX idx_salary");
    let r = exec(&db, "SELECT id FROM emp WHERE salary = 80 ORDER BY id");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(cell(&r, 0, 0), Value::Int(3));
}

#[test]
fn time_travel_reads() {
    let dir = tmpdir("asof");
    let db = Database::open(&dir).unwrap();
    exec(&db, "CREATE TABLE acc (id INT PRIMARY KEY, balance INT)");
    exec(&db, "INSERT INTO acc VALUES (1, 100)");
    let r = exec(&db, "SHOW COMMIT_TS");
    let ts_before = match cell(&r, 0, 0) {
        Value::Int(n) => n as u64,
        other => panic!("bad commit ts: {:?}", other),
    };

    exec(&db, "UPDATE acc SET balance = 250 WHERE id = 1");

    // Current state reflects the update...
    let r = exec(&db, "SELECT balance FROM acc WHERE id = 1");
    assert_eq!(cell(&r, 0, 0), Value::Int(250));
    // ...while the snapshot at the earlier commit shows the old value.
    let sql = format!("SELECT balance FROM acc AS OF {} WHERE id = 1", ts_before);
    let r = exec(&db, &sql);
    assert_eq!(cell(&r, 0, 0), Value::Int(100));

    // A second insert is invisible at the old snapshot.
    exec(&db, "INSERT INTO acc VALUES (2, 99)");
    let sql = format!("SELECT id FROM acc AS OF {}", ts_before);
    let r = exec(&db, &sql);
    assert_eq!(r.rows.len(), 1);
    let r = exec(&db, "SELECT id FROM acc ORDER BY id");
    assert_eq!(r.rows.len(), 2);

    // Timestamps beyond the last commit are rejected.
    let bad = format!("SELECT id FROM acc AS OF {}", ts_before + 5);
    assert!(db.exec(&bad).is_err());
}

#[test]
fn secondary_index_range_scans() {
    let dir = tmpdir("idxrange");
    let db = Database::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE p (id INT PRIMARY KEY, age INT, city TEXT)",
    );
    for i in 1..=50 {
        let age = i % 40;
        let city = match i % 3 {
            0 => "dhk",
            1 => "ctg",
            _ => "syl",
        };
        let sql = format!("INSERT INTO p VALUES ({}, {}, '{}')", i, age, city);
        exec(&db, &sql);
    }
    exec(&db, "CREATE INDEX age_idx ON p(age)");
    exec(&db, "CREATE INDEX city_idx ON p(city)");

    let count = |d: &Database, sql: &str| -> i64 {
        let r = exec(d, sql);
        match cell(&r, 0, 0) {
            Value::Int(n) => n,
            other => panic!("bad count {:?} for {}", other, sql),
        }
    };

    // Closed and half-open integer windows.
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM p WHERE age >= 30 AND age < 40"),
        10
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM p WHERE age > 35"), 4);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM p WHERE age BETWEEN 10 AND 20"),
        12
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM p WHERE age <= 5"), 11);

    // Open-ended upper bound.
    assert_eq!(count(&db, "SELECT COUNT(*) FROM p WHERE age >= 38"), 2);
    // Open-ended lower bound.
    assert_eq!(count(&db, "SELECT COUNT(*) FROM p WHERE age < 3"), 5);

    // Boundary rows are included / excluded exactly per SQL semantics.
    let r = exec(
        &db,
        "SELECT id FROM p WHERE age >= 30 AND age < 40 ORDER BY id",
    );
    let got: Vec<i64> = r
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::Int(n) => *n,
            other => panic!("bad id {:?}", other),
        })
        .collect();
    let want: Vec<i64> = (30..=39).collect();
    assert_eq!(got, want);

    // Text ranges order lexicographically: 'ctg' <= city < 'dhk'.
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM p WHERE city >= 'ctg' AND city < 'dhk'"
        ),
        17
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM p WHERE city >= 'dhk'"), 33);

    // NULL never satisfies a range (nor an equality), on either index.
    exec(&db, "INSERT INTO p VALUES (51, NULL, NULL)");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM p WHERE age >= 0"), 50);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM p WHERE city >= ''"), 50);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM p WHERE age BETWEEN 0 AND 100"),
        50
    );

    // Ranges survive a restart through the persisted catalog.
    drop(db);
    let db = Database::open(&dir).unwrap();
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM p WHERE age >= 30 AND age < 40"),
        10
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM p WHERE city >= 'ctg' AND city < 'dhk'"
        ),
        17
    );

    // Range + additional filter conjunct stays correct.
    let r = exec(
        &db,
        "SELECT id FROM p WHERE age >= 30 AND age < 40 AND city = 'dhk' ORDER BY id",
    );
    let got: Vec<i64> = r
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::Int(n) => *n,
            other => panic!("bad id {:?}", other),
        })
        .collect();
    let want: Vec<i64> = (30..=39).filter(|i| i % 3 == 0).collect();
    assert_eq!(got, want);
}
