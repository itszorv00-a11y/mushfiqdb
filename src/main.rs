//! mushfiqdb CLI.
//!
//!   mushfiqdb serve --dir DIR                  interactive SQL REPL
//!   mushfiqdb exec  --dir DIR --sql "..."      run one statement and exit
//!   mushfiqdb raft  --id N --listen H:P --peers "id=H:P,..." [--dir DIR]
//!   mushfiqdb client --addr H:P --sql "..."    send one statement to a raft node

use mushfiqdb::engine::Database;
use mushfiqdb::raft::{format_value, RaftClient, RaftNode};
use mushfiqdb::types::{DbError, Value};
use std::io::{BufRead, Write};
use std::path::PathBuf;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = match run(&args) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("error: {}", e);
            1
        }
    };
    std::process::exit(code);
}

fn run(args: &[String]) -> Result<(), DbError> {
    match args.first().map(String::as_str) {
        Some("serve") => serve(&args[1..]),
        Some("exec") => exec(&args[1..]),
        Some("raft") => raft(&args[1..]),
        Some("client") => client(&args[1..]),
        _ => {
            eprintln!(
                "usage:\n  mushfiqdb serve --dir DIR\n  mushfiqdb exec --dir DIR --sql \"...\"\n  mushfiqdb raft --id N --listen H:P --peers \"id=H:P,...\" --dir DIR\n  mushfiqdb client --addr H:P --sql \"...\""
            );
            Ok(())
        }
    }
}

fn arg_of(args: &[String], flag: &str) -> Option<String> {
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1).cloned())
}

fn exec(args: &[String]) -> Result<(), DbError> {
    let dir = PathBuf::from(arg_of(args, "--dir").unwrap_or_else(|| "mushfiqdb-data".into()));
    let sql = arg_of(args, "--sql").ok_or_else(|| DbError::Exec("missing --sql".into()))?;
    let db = Database::open(&dir)?;
    let res = db.exec(&sql)?;
    print_result(&res.headers, &res.rows, res.rows_affected);
    Ok(())
}

fn serve(args: &[String]) -> Result<(), DbError> {
    let dir = PathBuf::from(arg_of(args, "--dir").unwrap_or_else(|| "mushfiqdb-data".into()));
    let db = Database::open(&dir)?;
    println!("mushfiqdb 0.1.0 — data dir: {}", dir.display());
    println!("type SQL, or .quit / .tables");
    let stdin = std::io::stdin();
    let mut buffer = String::new();
    loop {
        print!("mushfiqdb> ");
        std::io::stdout().flush().ok();
        let mut line = String::new();
        if stdin.lock().read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == ".quit" || trimmed == ".exit" {
            break;
        }
        if trimmed == ".tables" {
            match db.exec("SHOW TABLES") {
                Ok(res) => {
                    print_result(&res.headers, &res.rows, res.rows_affected);
                    continue;
                }
                Err(e) => {
                    println!("error: {}", e);
                    continue;
                }
            }
        }
        buffer.push_str(trimmed);
        if !trimmed.ends_with(';') {
            buffer.push(' ');
            continue;
        }
        let sql = buffer.trim_end().to_string();
        buffer.clear();
        match db.exec(&sql) {
            Ok(res) => print_result(&res.headers, &res.rows, res.rows_affected),
            Err(e) => println!("error: {}", e),
        }
    }
    db.checkpoint()?;
    Ok(())
}

fn print_result(headers: &[String], rows: &[Vec<Value>], affected: u64) {
    if headers.len() == 1 && headers[0] == "rows_affected" {
        return;
    }
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    let cells: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(format_value).collect::<Vec<_>>())
        .collect();
    for row in &cells {
        for (i, c) in row.iter().enumerate() {
            widths[i] = widths[i].max(c.len());
        }
    }
    let sep = |w: &[usize]| {
        let parts: Vec<String> = w.iter().map(|x| "-".repeat(*x + 2)).collect();
        format!("+{}+", parts.join("+"))
    };
    let line_for = |cells: &[String]| -> String {
        let mut out = String::from("|");
        for (i, c) in cells.iter().enumerate() {
            out.push_str(&format!(" {:<width$} |", c, width = widths[i]));
        }
        out
    };
    let header_cells = headers.to_vec();
    println!("{}", sep(&widths));
    println!("{}", line_for(&header_cells));
    println!("{}", sep(&widths));
    for row in &cells {
        println!("{}", line_for(row));
    }
    println!("{}", sep(&widths));
    if affected > 0 {
        println!("({} rows affected)", affected);
    } else {
        println!("({} rows)", rows.len());
    }
}

fn raft(args: &[String]) -> Result<(), DbError> {
    let id: u64 = arg_of(args, "--id")
        .ok_or_else(|| DbError::Exec("missing --id".into()))?
        .parse()
        .map_err(|_| DbError::Exec("--id must be a number".into()))?;
    let listen =
        arg_of(args, "--listen").ok_or_else(|| DbError::Exec("missing --listen".into()))?;
    let peers_spec =
        arg_of(args, "--peers").ok_or_else(|| DbError::Exec("missing --peers".into()))?;
    let dir = PathBuf::from(arg_of(args, "--dir").unwrap_or_else(|| format!("raft-node-{}", id)));
    let mut peers: Vec<(u64, String)> = Vec::new();
    for part in peers_spec.split(',') {
        let kv: Vec<&str> = part.splitn(2, '=').collect();
        if kv.len() == 2 {
            peers.push((kv[0].trim().parse().unwrap_or(0), kv[1].trim().to_string()));
        }
    }
    RaftNode::spawn(id, listen, peers, dir)?;
    println!("raft node {} running; press Ctrl-C to stop", id);
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
    }
}

fn client(args: &[String]) -> Result<(), DbError> {
    let addr = arg_of(args, "--addr").ok_or_else(|| DbError::Exec("missing --addr".into()))?;
    let sql = arg_of(args, "--sql").ok_or_else(|| DbError::Exec("missing --sql".into()))?;
    match RaftClient::submit(&addr, &sql) {
        Ok(out) => {
            print!("{}", out);
            Ok(())
        }
        Err(DbError::NotLeader(leader)) => {
            if leader.is_empty() {
                Err(DbError::NotLeader("unknown leader".into()))
            } else {
                println!("not leader; retrying against {}", leader);
                RaftClient::submit(&leader, &sql).map(|out| {
                    print!("{}", out);
                })
            }
        }
        Err(e) => Err(e),
    }
}
