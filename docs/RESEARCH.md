# mushfiqdb — Research Paper Survey

~50 papers that shaped (or will shape) this engine. Each entry states the one
idea mushfiqdb takes from it and an **honest** status:

- **Shipped** — the idea is in this repo today, with a machine-verified test.
- **Partial** — a first version is in, the full technique is not.
- **Roadmap** — planned; explicitly NOT implemented yet. No fake claims.

Selection bias is declared up front: mushfiqdb is a single-node B+tree engine
with a WAL, MVCC, a SQL stack and optional Raft replication. So the survey
weights (a) B+tree/paged storage, (b) MVCC + GC, (c) commit/recovery
protocols, (d) Raft hardening, (e) query execution, and (f) LSM work mainly as
a map of the adjacent design space we chose *not* to build (yet).

---

## A. Storage & buffer management

| # | Paper | Idea we take | Status |
|---|-------|--------------|--------|
| 1 | Comer, *The Ubiquitous B-Tree*, ACM Computing Surveys 1979 | B+tree as the canonical index; high fanout, ordered leaves | **Shipped** (`src/btree.rs`) |
| 2 | Lehman & Yao, *Efficient Locking for Concurrent Operations on B-Trees*, TODS 1981 | Order-preserving key encoding; split safety; sibling chaining for range scans | **Partial** — leaf chaining + order-preserving keys shipped; latch-free concurrency is Roadmap (single mutex today) |
| 3 | Graefe, *Modern B-Tree Techniques*, Foundations & Trends in Databases 2011 | Design space checklist: prefix compression, bounded splits, index-only scans | Roadmap (prefix compression for Text keys) |
| 4 | Hellerstein, Stonebraker & Hamilton, *Architecture of a Database System*, FnTDB 2007 | The five-component blueprint (parser → planner → executor → transactions → shared memory) this repo literally follows | **Shipped** (module map mirrors it) |
| 5 | Neumann et al., *LeanStore* (VLDB 2020; *The Evolution of LeanStore*, BTW 2023; final version VLDB 2024) | Buffer manager with cheap eviction bookkeeping | **Partial** — bounded clock-sweep pool (16 MiB, 4096 pages) shipped; pointer swizzling is Roadmap |
| 6 | Haas & Leis, *What Modern NVMe Storage Can Do*, VLDB 2023 | Batched deep IO queues beat single-page syscalls | Roadmap (IO batching in the pager) |
| 7 | Effelsberg & Lomet, *Principles of Database Buffer Management*, TODS 1984 | Clock/LRU variants and when each wins | **Shipped** — clock-sweep eviction with referenced bits (`src/pager.rs`) |
| 8 | O'Neil et al., *The LRU-K Page Replacement Algorithm*, SIGMOD 1993 | Recency beyond the last single reference | Roadmap |
| 9 | Megiddo & Modha, *ARC: Adaptive Replacement Cache*, FAST 2003 | Adapt between recency and frequency | Roadmap |
| 10 | Freitag, Pirk & Neumann, *Umbra: A Disk-Based Engine with a Memory-Optimized Storage Architecture*, SIGMOD 2020 | Variable-size pages; hybrid memory/disk footprint | Roadmap |
| 11 | Levandoski et al., *The Bw-Tree* (ICDE 2013) + *Building a Bw-Tree Takes More Than Just Buzz Words* (CIDR 2017) | Delta/append updates to avoid page rewrites | Rejected for now (complexity > benefit at this scale — stated honestly) |
| 12 | Leis et al., *The ART of Practical Synchronization*, ICDE 2013 | Adaptive radix tree as a memory-optimized secondary index | Roadmap (secondary indexes currently B+trees) |
| 13 | Kraska et al., *The Case for Learned Index Structures*, SIGMOD 2018 | Models as index structures | Roadmap |
| 14 | Ferragina & Vinciguerra, *The PGM-index*, SIGMOD 2020 | Piecewise-geometric learned index | Roadmap |
| 15 | Bloom, *Space/Time Trade-offs in Hash Coding with Allowable Errors*, CACM 1970 | Bloom filters to kill negative lookups | Roadmap (index probes currently go straight to the tree) |

## B. WAL, recovery & commit protocols

| # | Paper | Idea we take | Status |
|---|-------|--------------|--------|
| 16 | Mohan et al., *ARIES*, TODS 1992 | Write-ahead rule (log before data), idempotent redo, CRC-protected log records | **Shipped** — WAL frames are `[len][crc]`, commit fsync before ack (`SyncMode::Full`), replay is idempotent |
| 17 | Stonebraker, *Operating System Support for Database Management*, CACM 1981 | The DB owns its buffer pool and does direct file IO — never trust the OS page cache for commit ordering | **Shipped** (own pool, explicit fsync discipline) |
| 18 | Leutenegger & Levy, *The Performance of Group Commit*, VLDB 1994 | Batch many transactions per fsync | Roadmap — blocked by the single-mutex exec path (see #30) |
| 19 | Tao, Alhomassi, Leis et al., *Moving on From Group Commit: Autonomous Commit*, SIGMOD 2025 | Decouple commit acks from a shared log flush without weakening durability | Roadmap — same blocker as #18; this is the modern target design |
| 20 | Haas, Alhomassi & Leis, recovery design in LeanStore (VLDB 2024) | Recovery time proportional to checkpoint interval, not database size | **Partial** — checkpoint every 2048 ops bounds replay; fuzzy checkpoints are Roadmap |

## C. MVCC & transactions

| # | Paper | Idea we take | Status |
|---|-------|--------------|--------|
| 21 | Reed, *Naming and Synchronization in a Decentralized Computer System*, MIT PhD thesis 1978 | Multiversion objects with read/write timestamps | **Shipped** (version chains per key, `src/mvcc.rs`) |
| 22 | Berenson et al., *A Critique of ANSI SQL Isolation Levels*, SIGMOD 1995 | Precisely name what snapshot isolation gives and withholds | **Shipped + documented** — snapshot isolation with first-committer-wins (no lost updates; write skew possible, stated in README) |
| 23 | Cahill, Röhm & Fekete, *Serializable Isolation for Snapshot Databases*, SIGMOD 2008 | SSI via read/write dependency tracking | Roadmap |
| 24 | Ports & Grittner, *Serializable Snapshot Isolation in PostgreSQL*, VLDB 2012 | Production SSI | Roadmap |
| 25 | Wu, Arulraj, Lin, Xian & Pavlo, *An Empirical Evaluation of In-Memory MVCC*, VLDB 2017 | The MVCC design matrix (version storage / GC / index management) | **Shipped** — newest-first chains + per-commit pruning follow its recommended point |
| 26 | Böttcher, Leis, Neumann & Kemper, *Scalable Garbage Collection for In-Memory MVCC*, VLDB 2019 | Prune obsolete versions eagerly against the oldest active snapshot | **Shipped** — `snapshot_floor` GC prunes on every version apply |
| 27 | Diaconu et al., *Hekaton: SQL Server's Memory-Optimized OLTP Engine*, SIGMOD 2013 | Newest-first version chains; GC driven by transaction end times | **Shipped** (chain layout) |
| 28 | Kemper & Neumann, *HyPer*, ICDE 2011 | Snapshot reads without blocking writers | **Shipped** (readers never block writers) |
| 29 | Neumann, Mühlbauer & Kemper, *Fast Serializable MVCC for Main-Memory DBs*, SIGMOD 2015 | Precision locking for serializability | Roadmap |
| 30 | Yu et al., *Staring into the Abyss: Concurrency Control with 1000 Cores*, VLDB 2014 | Where contention control collapses | Roadmap note — the single-mutex `Inner` caps multicore scaling; engine sharding is the long-term fix |
| 31 | Alhomssi & Leis, *Scalable and Robust Snapshot Isolation for High-Performance Storage Engines*, VLDB 2023 | Watermark-based version GC that stays robust under long-running readers | **Shipped** — `snapshot_floor` is exactly the oldest-active-snapshot watermark |
| 32 | Freitag & Neumann, *Memory-Optimized MVCC for Disk-Based Database Systems*, VLDB 2022 | Version-based GC for disk engines (not just in-memory) | **Shipped** (same family; disk-resident chains) |
| 33 | Alhomassi & Leis, *Generic Version Control*, CIDR 2025 | One uniform version metadata format for all structures | Roadmap (indexes currently unversioned) |
| 34 | Adya, *Weak Consistency: A Generalized Theory…*, MIT PhD thesis 1999 | Formal isolation vocabulary | Roadmap (docs) |

## D. Query processing

| # | Paper | Idea we take | Status |
|---|-------|--------------|--------|
| 35 | Chamberlin & Boyce, *SEQUEL: A Structured English Query Language*, FJCC 1974 | The SQL surface itself | **Shipped** (subset, honestly documented) |
| 36 | Selinger et al., *Access Path Selection in a Relational Database Management System*, SIGMOD 1979 | Cost-based access path selection | **Partial** — heuristic planner picks pk-eq → secondary-eq → secondary-range → seq scan; a cost model is Roadmap |
| 37 | Graefe & McKenna, *The Volcano Optimizer Generator*, ICDE 1993 | Volcano-style plan trees of composable operators | **Shipped** (`src/exec.rs` `Plan` tree) |
| 38 | Graefe, *Query Evaluation Techniques for Large Databases*, ACM Computing Surveys 1993 | The executor reference: selection pushdown, hash join, sort-merge | **Shipped** (selection pushdown + hash join fast path) |
| 39 | Boncz, Zukowski & Nes, *MonetDB/X100*, CIDR 2005 | Vectorized execution beats tuple-at-a-time for scans | Roadmap |
| 40 | Kersten et al., *Everything You Always Wanted to Know About Compiled and Vectorized Queries…*, VLDB 2018 | Honest vectorized-vs-compiled comparison | Roadmap (docs) |
| 41 | Neumann, *Efficiently Compiling Efficient Query Plans for Modern Hardware*, VLDB 2011 | Data-centric code generation | Roadmap |
| 42 | Leis et al., *Morsel-Driven Parallelism*, SIGMOD 2014 | NUMA-aware parallel query scheduling | Roadmap |
| 43 | Raasveldt & Mühleisen, *DuckDB*, SIGMOD 2019 | Embeddable single-file SQL as a product shape | **Shipped** (library + CLI, zero dependencies, single data dir) |
| 44 | Moerkotte & Neumann, *Analysis of Two Existing and One New Dynamic Programming Algorithm for Join Order Optimization*, ICDE 2006 | Bushy vs zig-zag join order search | Roadmap (joins currently nested-loop/hash, fixed order) |

## E. Consensus & replication

| # | Paper | Idea we take | Status |
|---|-------|--------------|--------|
| 45 | Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm (Raft)*, USENIX ATC 2014 | Leader election, log matching, majority commit | **Shipped** (`src/raft.rs`, TCP, persistent log) |
| 46 | Ongaro, *Consensus: Bridging Theory and Practice*, PhD dissertation 2014 | §9.6 **PreVote**: probe without raising term; also CheckQuorum, snapshots (§7), leadership transfer | **Shipped** — PreVote with leader-stickiness (a node that still hears a leader — or *is* one — denies prevotes, so a partitioned/restarted node cannot depose a healthy leader); snapshot/compaction and CheckQuorum are Roadmap |
| 47 | Lamport, *Paxos Made Simple*, SIGACT News 2001 | The problem Raft makes readable | Roadmap (docs) |
| 48 | Chandra, Griesemer & Redstone, *Paxos Made Live*, PODC 2007 | Production gaps: disk corruption, torn writes | **Shipped** — CRC on every WAL frame, Raft frame, data page, plus atomic temp+rename for Raft meta |
| 49 | Hunt et al., *ZooKeeper: Wait-free Coordination…*, USENIX ATC 2010 | Linearizable writes, coherent reads on the leader | **Partial** — writes only via leader; reads are snapshot reads served locally |
| 50 | Davis, Demirbas & Deng, *LeaseGuard: Raft Leases Done Right*, arXiv 2512.15659 (2025) | Leader leases for zero-roundtrip consistent reads; leaders must deny prevotes while holding a lease | **Partial** — the leader prevote-stickiness rule is in; full leases are Roadmap |
| 51 | Howard & Mortier, *Paxos vs Raft: Have We Reached Consensus on Distributed Consensus?* (2020) | Formal protocol equivalence checking | Roadmap (docs) |

## F. LSM & write amplification (adjacent family, mapped not built)

| # | Paper | Idea we take | Status |
|---|-------|--------------|--------|
| 52 | O'Neil, Cheng, Wang & Copeland, *The Log-Structured Merge-Tree (LSM-Tree)*, Acta Informatica 1996 | The write-optimized alternative we consciously did **not** build | Roadmap note |
| 53 | Sears et al., *Dostoevsky: Better Space-Time Trade-Offs for LSM-Tree Based Key-Value Stores*, VLDB 2018 | Lazy leveling; write/space amplification math | Roadmap note |
| 54 | *Poly-LSM: Scaling Analytical Workloads with Partitioned LSM-Trees*, SIGMOD 2025 | Partitioned LSM for HTAP | Roadmap note |
| 55 | *Disco: Enabling a Compact and Read-Optimized LSM-Store Index*, SIGMOD 2025 | Compact index layers in LSM stores | Roadmap note |
| 56 | *Mnemosyne: Optimizing Bloom Filters in LSM-trees*, SIGMOD 2025 | Adaptive filter tuning under skew | Roadmap note |

---

## What the survey actually changed in the code

Three ideas from this list were implemented immediately, each with tests:

1. **Clock-sweep buffer eviction** (#5, #7) — `src/pager.rs` previously had an
   unbounded cache and, on overflow, flushed *and fsynced* everything. Now the
   pool is bounded (4096 pages), eviction clears referenced bits and writes
   back only dirty victims (no fsync — the WAL owns durability), tested by
   `tests/pager.rs`.
2. **Secondary-index range scans** (#2, #36) — the planner now lowers
   `>`, `>=`, `<`, `<=` and `BETWEEN` on indexed columns into a bounded
   `scan_until` over the index tree with byte-precise start/stop keys derived
   from the delimited key encoding (`Plan::IndexRange`), tested end-to-end in
   `tests/sql_features.rs` and at the planner level in `src/engine.rs` unit
   tests.
3. **Raft PreVote + leader stickiness** (#46, #50) — a candidacy probes peers
   with the next term without raising its own; peers deny while a leader (or
   they themselves) is believed current. A partitioned or restarted node can
   no longer inflate its term and depose a healthy leader. Tested by unit
   rules in `src/raft.rs` plus the existing 3-node cluster and SIGKILL-restart
   integration tests.

## Honest gaps this survey exposed (kept as roadmap, not claims)

- Group/autonomous commit (#18, #19) needs the exec path off the single
  mutex; measured in this sandbox, the fsync syscall dominates commits today.
- Full serializability (SSI) — current isolation is snapshot isolation with
  first-committer-wins.
- Raft snapshots/log compaction (#46 §7) — the log still starts at index 1.
- Lease-based consistent follower reads (#50).
- Cost-based planning (#36) and vectorized execution (#39).
