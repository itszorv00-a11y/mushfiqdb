# mushfiqdb

A SQL database engine written from scratch in Rust — no external
dependencies, only `std`. It implements page-based storage, a B+tree
index, write-ahead logging (WAL), MVCC transactions, a SQL parser,
planner and executor, and — as a bonus — Raft replication over TCP.

```
$ cargo run -- serve
mushfiqdb> CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT);
mushfiqdb> INSERT INTO users VALUES (1, 'Mushfiqur', 30);
mushfiqdb> SELECT name, age FROM users WHERE age > 25 ORDER BY id;
```

## Architecture

```
              ┌────────────────────────────────────────────┐
  SQL text    │  sql.rs        lexer + recursive-descent   │
────────────▶ │                parser → Stmt / ExprAst     │
              ├────────────────────────────────────────────┤
              │  engine.rs     catalog, transactions,      │
              │                plan building, commit path  │
              ├───────────────────┬────────────────────────┤
              │  exec.rs          │  raft.rs (bonus)       │
              │  Expr binding,    │  leader election, log  │
              │  plan interpreter │  replication, apply    │
              ├───────────────────┴────────────────────────┤
              │  mvcc.rs       version chains, Tx buffer   │
              ├────────────────────────────────────────────┤
              │  btree.rs      B+tree on pages             │
              ├────────────────────────────────────────────┤
              │  pager.rs      4 KiB pages, buffer pool,   │
              │                freelist, super page        │
              ├────────────────────────────────────────────┤
              │  wal.rs        CRC'd frames, fsync on      │
              │                commit, checkpoint          │
              └────────────────────────────────────────────┘
```

### Page-based storage (`src/pager.rs`)

- The data file is cut into fixed **4096-byte pages**; page 0 is a super
  page holding magic (`0x4D53464B`), page size, page count, freelist
  head, and a CRC32 checksum.
- A write-back buffer pool caches pages in a `HashMap`; on overflow or
  checkpoint all dirty pages are written and the file is `sync_all`ed.
- Freed pages go onto a singly linked freelist stored inside the pages
  themselves.

### B+tree index (`src/btree.rs`)

- Leaf nodes: `[kind=1][n u16][next u32]` + entries
  `[klen u16][key][vlen u32][value]`, chained through `next` so scans
  walk a single linked list. Internal nodes: `[kind=2][n u16][child0]` +
  entries `[klen u16][key][child u32]`.
- Nodes are parsed into `Node::Leaf`/`Node::Internal` structs, mutated,
  and re-serialized; a split happens when serialization exceeds the page
  with a safety margin. Keys are routed with `key >= sep → right child`.
- Deletion is lazy (tombstone-free: entries are removed, no rebalancing),
  which keeps the code small; the tree never merges nodes.

### WAL (`src/wal.rs`)

- Frames: `[len u32][crc32 u32][payload]`; records:
  `[lsn u64][tx u64][kind u8][data]` with kinds `BEGIN`, `INSERT`,
  `DELETE`, `COMMIT`, `CHECKPOINT`.
- The **COMMIT record is fsynced before the commit is acknowledged**, so
  a crash after the ack never loses a committed transaction.
- Checkpoint flushes all dirty pages, saves the catalog, and truncates
  the log at the CHECKPOINT record; recovery replays committed
  transactions newer than the last checkpoint timestamp, idempotently.

### MVCC (`src/mvcc.rs`)

- Each B+tree value is a version chain
  `[n u16] + ([commit_ts u64][flags u8][len u32][payload])*`,
  newest first; flags bit 0 marks tombstones. Readers pick the newest
  version visible at their snapshot (`commit_ts <= snapshot`).
- Writes are buffered in the transaction (`Tx`) and applied only at
  commit; commits are serialized under the engine mutex with
  **first-committer-wins** conflict detection (`DbError::WriteConflict`).
- Version chains are garbage-collected against the oldest active
  snapshot on every write.

### SQL parser, planner, executor (`src/sql.rs`, `src/exec.rs`, `src/engine.rs`)

- Lexer + recursive-descent parser producing a typed AST
  (`Stmt`, `ExprAst`), bound to column indices before execution.
- Supported statements: `CREATE/DROP TABLE`, `INSERT`, `SELECT`
  (with `WHERE`, `ORDER BY`, `LIMIT`, projections), `UPDATE ... SET`,
  `DELETE`, `BEGIN/COMMIT/ROLLBACK`, `SHOW TABLES`.
- The planner picks an **IndexScan** for `pk = literal` predicates
  (with a read-your-own-writes fallback to the tx write set) and a
  **SeqScan + Filter** otherwise; `Project`, `Sort` and `Limit` stack on
  top. Plans are executed eagerly and materialized.
- Key encoding is order-preserving (`Int` is stored as
  `(i ^ i64::MIN).to_be_bytes()` under a tag byte), so B+tree order
  equals value order for mixed int/text key spaces.

### Raft replication (bonus, `src/raft.rs`)

- One TCP listener per node serves both peer RPCs and clients, with
  CRC-framed messages: `RequestVote`, `AppendEntries`, and client
  `Submit/Result/NotLeader`.
- Randomized election timeouts (300–700 ms), 120 ms heartbeats,
  synchronous RPC per peer, majority commit, and application of
  committed entries in log order through `db.exec(sql)`.
- Clients submitting to a follower receive `NOT_LEADER` with the
  leader's address and retry there.

## CLI

```
mushfiqdb serve                 # interactive REPL (data dir: ./mushfiqdb-data)
mushfiqdb serve --dir ./data
mushfiqdb exec --dir ./data --sql "SELECT * FROM t"
mushfiqdb raft --id 1 --listen 127.0.0.1:9001 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 --dir ./node1
mushfiqdb client --addr 127.0.0.1:9001 --sql "INSERT INTO t VALUES (1, 'x')"
```

## Tests

```
cargo test          # unit tests + 7 engine/e2e tests + 3-node Raft test
```

The Raft test boots a real 3-node cluster on localhost, waits for a
leader, runs DDL and 10 inserts through the cluster, and asserts every
node converges to the same state.

## Known limitations

- Single session per engine instance (commits serialized under a mutex);
  no multi-connection server pool.
- B+tree deletes never merge or rebalance nodes.
- No secondary indexes, expressions in indexes, or joins.
- Raft: retry-after-timeout may double-submit an entry; votes and the
  Raft log are not persisted across node restarts; no snapshotting or
  membership changes.
- The whole database is a single file plus WAL; no compression.
