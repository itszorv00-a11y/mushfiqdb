//! Three-node Raft integration test: leader election, replication with
//! majority commit, and convergence across all nodes.

use mushfiqdb::raft::{RaftClient, RaftNode};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn free_ports(n: usize) -> Vec<u16> {
    let listeners: Vec<std::net::TcpListener> = (0..n)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect()
}

fn tmpdir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mushfiq-raft-{}-{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Submit to `addr`, following NOT_LEADER redirects.
fn submit(addr: &str, sql: &str) -> Result<String, mushfiqdb::types::DbError> {
    match RaftClient::submit(addr, sql) {
        Err(mushfiqdb::types::DbError::NotLeader(leader)) if !leader.is_empty() => {
            RaftClient::submit(&leader, sql)
        }
        other => other,
    }
}

#[test]
fn three_node_replication() {
    let ports = free_ports(3);
    let dir = tmpdir("cluster");
    let addrs: Vec<String> = ports.iter().map(|p| format!("127.0.0.1:{}", p)).collect();

    for i in 0..3 {
        RaftNode::spawn(
            (i + 1) as u64,
            addrs[i].clone(),
            vec![
                (1, addrs[0].clone()),
                (2, addrs[1].clone()),
                (3, addrs[2].clone()),
            ],
            dir.join(format!("node{}", i + 1)),
        )
        .unwrap();
    }

    // Wait for a leader to emerge, then run DDL through the cluster.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut created = false;
    while Instant::now() < deadline {
        if submit(&addrs[0], "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").is_ok() {
            created = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(300));
    }
    assert!(created, "no leader was elected in time");

    for i in 0..10 {
        let sql = format!("INSERT INTO t VALUES ({}, 'v{}')", i, i);
        let out = submit(&addrs[1], &sql).expect("insert should commit on majority");
        assert!(!out.contains("ERROR"), "insert {} failed: {}", i, out);
    }

    // Every node must converge to the same state.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut all_converged = false;
    while Instant::now() < deadline {
        let mut ok = true;
        for addr in &addrs {
            let out = submit(addr, "SELECT id FROM t").unwrap_or_default();
            if out.is_empty() || out.contains("ERROR") {
                ok = false;
                continue;
            }
            let rows = out.lines().count().saturating_sub(1);
            if rows < 10 {
                ok = false;
            }
        }
        if ok {
            all_converged = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(all_converged, "nodes did not converge to the same state");

    // A committed point lookup must succeed through the cluster.
    let out = submit(&addrs[2], "SELECT v FROM t WHERE id = 5").unwrap();
    assert!(out.contains("v5"), "point lookup failed: {}", out);
}

fn spawn_nodes(bin: &str, dir: &std::path::Path, addrs: &[String]) -> Vec<Child> {
    let peers_spec = (0..3)
        .map(|i| format!("{}={}", i + 1, addrs[i]))
        .collect::<Vec<_>>()
        .join(",");
    (0..3)
        .map(|i| {
            Command::new(bin)
                .args([
                    "raft",
                    "--id",
                    &(i + 1).to_string(),
                    "--listen",
                    &addrs[i],
                    "--peers",
                    &peers_spec,
                    "--dir",
                    &dir.join(format!("node{}", i + 1)).to_string_lossy(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("failed to start raft node process")
        })
        .collect()
}

fn kill_all(nodes: &mut Vec<Child>) {
    for c in nodes.iter_mut() {
        let _ = c.kill();
    }
    for c in nodes.iter_mut() {
        let _ = c.wait();
    }
    nodes.clear();
}

#[test]
fn state_survives_restart() {
    let bin = env!("CARGO_BIN_EXE_mushfiqdb");
    let dir = tmpdir("restart");
    let addrs: Vec<String> = free_ports(3)
        .iter()
        .map(|p| format!("127.0.0.1:{}", p))
        .collect();
    let mut nodes = spawn_nodes(bin, &dir, &addrs);

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut created = false;
    while Instant::now() < deadline {
        if submit(&addrs[0], "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").is_ok() {
            created = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(300));
    }
    assert!(created, "no leader was elected in time");
    for i in 0..5 {
        let sql = format!("INSERT INTO t VALUES ({}, 'r{}')", i, i);
        assert!(submit(&addrs[1], &sql).is_ok(), "insert {} failed", i);
    }
    let out = submit(&addrs[2], "SELECT COUNT(*) FROM t").unwrap();
    assert!(out.contains("5"), "pre-restart state wrong: {}", out);

    // SIGKILL every node: nothing gets a graceful shutdown, recovery is
    // entirely up to the persisted Raft log/meta and the engine WAL.
    kill_all(&mut nodes);

    let addrs2: Vec<String> = free_ports(3)
        .iter()
        .map(|p| format!("127.0.0.1:{}", p))
        .collect();
    let mut nodes2 = spawn_nodes(bin, &dir, &addrs2);

    // The restarted cluster must serve the previously committed rows.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut recovered = false;
    while Instant::now() < deadline {
        match submit(&addrs2[0], "SELECT id, v FROM t") {
            Ok(out) if !out.contains("ERROR") => {
                let rows = out.lines().count().saturating_sub(1);
                if rows >= 5 {
                    recovered = true;
                    break;
                }
            }
            _ => {}
        }
        std::thread::sleep(Duration::from_millis(300));
    }
    kill_all(&mut nodes2);
    assert!(recovered, "committed state was not recovered after restart");
}
