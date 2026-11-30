# mushfiqdb

A SQL database engine written **from scratch in Rust** — zero dependencies,
only `std`. Page-based storage, B+tree index, crash-safe WAL, MVCC
transactions, a SQL parser + planner + executor, and Raft replication with
**persistent state that survives SIGKILL**. No toy abstractions: every byte
of the on-disk format is designed and tested in this repo.

```
$ cargo run -- serve
mushfiqdb> CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT);
mushfiqdb> INSERT INTO users VALUES (1, 'Mushfiqur', 30);
mushfiqdb> SELECT name, age FROM users WHERE age > 25 ORDER BY id;
```

## Feature matrix

| Layer | What ships | Where |
|---|---|---|
| Storage | 4 KiB pages, super page with CRC32, **bounded clock-sweep buffer pool** (16 MiB, no fsync on eviction), freelist | `src/pager.rs` |
| Index | B+tree with leaf chaining, splits, order-preserving key encoding | `src/btree.rs` |
| Durability | WAL with CRC frames, fsync-before-commit, checkpoint, torn-write recovery | `src/wal.rs` |
| Concurrency | MVCC version chains, snapshot reads, first-committer-wins, GC | `src/mvcc.rs` |
| SQL | CREATE/DROP TABLE, CREATE/DROP INDEX, INSERT (multi-row), SELECT with JOIN / GROUP BY / HAVING / LIKE / IN / BETWEEN / IS NULL / ORDER BY / LIMIT-OFFSET / **AS OF time-travel**, UPDATE, DELETE, BEGIN/COMMIT/ROLLBACK, PRAGMA | `src/sql.rs`, `src/exec.rs` |
| Indexing | secondary B+tree indexes with automatic maintenance on INSERT/UPDATE/DELETE, index-backed **equality lookups and range scans** (`>`, `>=`, `<`, `<=`, `BETWEEN`), index persistence across restart | `src/catalog.rs`, `src/engine.rs` |
| Time travel | `SELECT ... AS OF <commit_ts>` reads any past MVCC snapshot (version chains already in the tree) | `src/mvcc.rs`, `src/sql.rs` |
| Planner | pk-literal → IndexScan, indexed col → IndexProbe (eq) or IndexRange (`>/>=/</<=/BETWEEN`), else SeqScan + Filter; Project / Sort / Limit pipeline | `src/engine.rs`, `src/exec.rs` |
| Replication | Raft over TCP: elections, log matching, majority commit, **PreVote (Ongaro §9.6)**, persistent term/vote/log + crash restart | `src/raft.rs` |

## Architecture

```
              ┌──────────────────────────────────────────┐
  SQL text    │  sql.rs        lexer + recursive-descent │
────────────▶ │                parser → Stmt / ExprAst   │
              ├──────────────────────────────────────────┤
              │  engine.rs     catalog, transactions,    │
              │                plan building, commit path│
              ├─────────────────────┬────────────────────┤
              │  exec.rs            │  raft.rs (Raft)    │
              │  Expr binding,      │  leader election,  │
              │  plan interpreter   │  log replication   │
              ├─────────────────────┴────────────────────┤
              │  mvcc.rs       version chains, Tx buffer │
              ├──────────────────────────────────────────┤
              │  btree.rs      B+tree on pages           │
              ├──────────────────────────────────────────┤
              │  pager.rs      4 KiB pages, buffer pool, │
              │                freelist, super page      │
              ├──────────────────────────────────────────┤
              │  wal.rs        CRC'd frames, fsync on    │
              │                commit, checkpoint        │
              └──────────────────────────────────────────┘
```

### Page-based storage (`src/pager.rs`)

- The data file is cut into fixed **4096-byte pages**; page 0 is a super
  page holding magic (`0x4D53464B`), page size, page count, freelist
  head, and a CRC32 checksum.
- A bounded **clock-sweep buffer pool** (4096 pages = 16 MiB) caches pages.
  Eviction clears referenced bits and writes back only dirty victims — never
  fsyncs, because the WAL is the durability record and replay is idempotent.
  Checkpoints write all dirty pages and `sync_all`.
- Freed pages go onto a singly linked freelist stored inside the pages
  themselves.

### B+tree index (`src/btree.rs`)

- Leaf nodes: `[kind=1][n u16][next u32]` + entries
  `[klen u16][key][vlen u32][value]`, chained through `next` so scans
  walk a single linked list. Internal nodes: `[kind=2][n u16][child0]` +
  entries `[klen u16][key][child u32]`.
- Nodes are parsed into `Node::Leaf`/`Node::Internal`, mutated, and
  re-serialized; a split happens when serialization exceeds the page
  with a safety margin. Keys are routed with `key >= sep → right child`.
- Deletion is lazy (entries removed, no rebalancing), which keeps the
  code small; the tree never merges nodes.

### WAL (`src/wal.rs`)

- Frames: `[len u32][crc32 u32][payload]`; records:
  `[lsn u64][tx u64][kind u8][data]` with kinds `BEGIN`, `INSERT`,
  `DELETE`, `COMMIT`, `CHECKPOINT`.
- The **COMMIT record is fsynced before the commit is acknowledged**, so
  a crash after the ack never loses a committed transaction.
- Checkpoint flushes all dirty pages, saves the catalog, and truncates
  the log at the CHECKPOINT record; recovery replays committed
  transactions newer than the last checkpoint timestamp, idempotently.
- `PRAGMA synchronous = FULL | NORMAL | OFF` mirrors SQLite: FULL
  (default) fsyncs per commit; NORMAL/OFF skip the per-commit fsync and
  only sync at checkpoints.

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
- The planner picks an **IndexScan** for `pk = literal` predicates
  (with a read-your-own-writes fallback to the tx write set) and a
  **SeqScan + Filter** otherwise; `Project`, `Sort` and `Limit` stack on
  top. `GROUP BY` aggregates (COUNT/SUM/AVG/MIN/MAX) and `INNER JOIN`
  are planned and evaluated in the volcano-style executor.
- Key encoding is order-preserving (`Int` is stored as
  `(i ^ i64::MIN).to_be_bytes()` under a tag byte), so B+tree order
  equals value order for mixed int/text key spaces.

### Raft replication (`src/raft.rs`)

- One TCP listener per node serves both peer RPCs and clients, with
  CRC-framed messages: `RequestVote`, `AppendEntries`, and client
  `Submit/Result/NotLeader`.
- Randomized election timeouts (300–700 ms), 120 ms heartbeats,
  synchronous RPC per peer, majority commit, and application of
  committed entries in log order through `db.exec(sql)`.
- **Persistent Raft state**: `raft_meta` (term, voted_for, commit index,
  applied index — written atomically via temp-file + rename) and
  `raft_log` (append-only CRC frames; conflicting suffixes truncated at
  recorded frame offsets). A node killed with SIGKILL and restarted
  rejoins with its log and vote history intact — see the
  `state_survives_restart` test.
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

## Library use

```rust
use mushfiqdb::engine::Database;

let db = Database::open(std::path::Path::new("./my-data"))?;
db.exec("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")?;
db.exec("INSERT INTO t VALUES (1, 'hello')")?;
let rows = db.exec("SELECT id, v FROM t WHERE id = 1")?;
```

## Tests

```
cargo test              # everything below
cargo run --release --example bench   # throughput benchmark
```

| Suite | What it proves |
|---|---|
| `tests/engine.rs` | end-to-end SQL: DDL, joins, aggregates, transactions, conflicts |
| `tests/sql_features.rs` | LIKE/IN/BETWEEN/HAVING/LIMIT, secondary indexes (maintenance + restart + **range scans**), time travel |
| `tests/pager.rs` | buffer pool stays bounded under eviction; dirty victims never lose data after flush/reopen |
| `tests/sim.rs` | **deterministic simulation**: 6 seeded traces × 400 ops mixing inserts, updates, deletes, transactions, rollbacks, checkpoints, and hard crashes — every trace verified against a model |
| `tests/stress.rs` | model-based B+tree fuzz, crash-recovery fuzz (kill mid-commit, replay must converge), concurrent sessions |
| `tests/raft.rs` | live 3-node cluster: election, replication, convergence + **SIGKILL all nodes, restart, committed state survives**; PreVote grant rules unit-tested in `src/raft.rs` |

## Benchmarks

`cargo run --release --example bench` (50k-row table, single-threaded):

```
insert (sync=FULL)      2000 rows         ~780 rows/s   fsync per commit
insert (sync=NORMAL)   48000 rows        ~6.6k rows/s
point lookup           20000 qry        ~120k qry/s
range scan             20000 rows          ~30 ms
group aggregate         1000 grps          ~63 ms
update                  5000 stmt         ~5k stmt/s
```

The sandbox container used for these numbers charges ~80 µs per small
`write` syscall, which bounds the WAL-bound lines; on regular local disks
the same code is substantially faster. Point lookups (pure in-memory
B+tree descent) show the engine's real speed.

## How it compares

| | mushfiqdb | [cstack/db_tutorial](https://github.com/cstack/db_tutorial) | [erikgrinaker/toydb](https://github.com/erikgrinaker/toydb) | [tursodatabase/limbo](https://github.com/tursodatabase/limbo) |
|---|---|---|---|---|
| Page storage + B+tree from scratch | ✅ | ✅ | ❌ (pluggable KV) | ✅ |
| WAL with fsync-before-ack | ✅ | ❌ | ✅ (Raft log) | ✅ |
| MVCC snapshot isolation | ✅ | ❌ | ✅ | ✅ |
| Secondary indexes (equality) | ✅ | ❌ | ✅ | ✅ |
| Secondary indexes (range scans) | ✅ | ❌ | ❌ | ✅ |
| Bounded buffer pool with eviction | ✅ | ❌ (in-memory) | ✅ | ✅ |
| Raft PreVote (no disruptive restarts) | ✅ | ❌ | ❌ | ❌ |
| Time-travel queries (`AS OF`) | ✅ | ❌ | ✅ | ❌ |
| Raft replication w/ persistent log | ✅ | ❌ | ✅ | ❌ (single-node) |
| SIGKILL-crash recovery tests | ✅ | ❌ | ✅ (simulated) | ✅ |
| Deterministic seeded simulation | ✅ | ❌ | ✅ | ✅ |
| Dependencies | **0** | 0 | 0 | several |

Where mushfiqdb is genuinely ahead of the field: it is the only project in
this class that combines **from-scratch page storage + B+tree + MVCC +
secondary indexes + time travel + a Raft layer whose log, votes, and commit
index all survive SIGKILL** — and it does it with zero dependencies.

## Known limitations

- Single session per engine instance (commits serialized under a mutex);
  no multi-connection server pool.
- B+tree deletes never merge or rebalance nodes.
- Secondary indexes are single-column (INT/TEXT) and are not MVCC-versioned
  (visibility is resolved on the main tree).
- Raft: retry-after-timeout may double-submit an entry; no snapshotting,
  membership changes, or CheckQuorum yet (PreVote is in).

## Research grounding

The design decisions are mapped against ~50 papers (LeanStore/Umbra MVCC GC,
ARIES, Ongaro's dissertation, SIGMOD'25 commit protocols, and more) with an
honest shipped-vs-roadmap status per paper: see [docs/RESEARCH.md](docs/RESEARCH.md).
- The whole database is a single file plus WAL; no compression.
