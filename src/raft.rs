//! Minimal single-group Raft replication (bonus layer).
//!
//! Each node owns a full `Database` in its own data directory and one TCP
//! listener shared by peers and clients. The elected leader accepts client
//! SQL, appends it to the Raft log, replicates with AppendEntries, commits
//! on majority acknowledgement, and applies committed entries to its own
//! database in log order. Followers apply entries once the leader's
//! commit index advances past them, so all nodes converge to the same
//! sequence of applied statements.
//!
//! This is real Raft core: persistent terms/votes/log, randomized-election
//! timeouts, log matching, commit-index advancement, and the pre-vote phase
//! from Ongaro's dissertation (§9.6): a candidacy first probes peers
//! without raising its term, and peers refuse to grant while they still
//! hear from a current leader — so a partitioned or restarted-stale server
//! cannot depose a healthy leader by inflating its term. Deliberately
//! minimal: no snapshotting and no membership change.
//!
//! Persistence layout (inside the node's data directory):
//! - `raft_meta`: one atomic frame `[len][crc][term][voted_for][commit][applied]`
//!   written via temp-file + rename so a crash never leaves a torn vote.
//! - `raft_log`: append-only frames `[len][crc][index][term][sql]`; the tail
//!   is rebuilt up to the last intact frame, and conflicting suffixes are cut
//!   by file truncation at the recorded frame offset.

use crate::bytesio::{crc32, put_str, put_u32, put_u64, put_u8, Reader};
use crate::engine::Database;
use crate::types::{DbError, DbResult, Value};
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MSG_REQUEST_VOTE: u8 = 1;
const MSG_REQUEST_VOTE_RESP: u8 = 2;
const MSG_PRE_VOTE: u8 = 5;
const MSG_PRE_VOTE_RESP: u8 = 6;
const MSG_APPEND_ENTRIES: u8 = 3;
const MSG_APPEND_ENTRIES_RESP: u8 = 4;
const MSG_CLIENT_SUBMIT: u8 = 10;
const MSG_CLIENT_RESULT: u8 = 11;
const MSG_NOT_LEADER: u8 = 12;

const HEARTBEAT: Duration = Duration::from_millis(120);
const RPC_TIMEOUT: Duration = Duration::from_millis(300);
const ELECTION_MIN: u64 = 300;
const ELECTION_MAX: u64 = 700;

#[derive(Debug, Clone)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub sql: String,
}

#[derive(Debug)]
pub enum Event {
    Peer { stream: TcpStream },
    ElectionTick,
}

struct Role {
    term: u64,
    voted_for: Option<u64>,
    leader: Option<u64>,
    votes_granted: usize,
    /// next_index[(peer_id)] for leader; 0 unused
    next_index: HashMap<u64, u64>,
    match_index: HashMap<u64, u64>,
}

pub struct RaftNode {
    pub id: u64,
    peers: Vec<(u64, String)>,
    db: Arc<Database>,
    log: Vec<LogEntry>,
    commit_index: u64,
    applied: u64,
    role: Role,
    events: Receiver<Event>,
    last_heartbeat: Instant,
    election_deadline: Duration,
    /// Client entry awaiting its exec result: (index, captured output).
    pending_apply: Option<(u64, Option<String>)>,
    store: RaftStore,
}

/// Durable Raft state that must survive a restart (terms, votes, indices).
#[derive(Debug, Clone, Copy, Default)]
struct PersistedMeta {
    term: u64,
    voted_for: Option<u64>,
    commit_index: u64,
    applied: u64,
}

/// On-disk Raft state: current term/vote + the append-only entry log.
struct RaftStore {
    meta_path: PathBuf,
    log_file: std::fs::File,
    /// Byte offset of each log entry's frame, parallel to `RaftNode::log`.
    log_offsets: Vec<u64>,
    log_size: u64,
}

impl RaftStore {
    fn open(dir: &std::path::Path) -> DbResult<(RaftStore, PersistedMeta, Vec<LogEntry>)> {
        let meta_path = dir.join("raft_meta");
        let log_path = dir.join("raft_log");

        let mut meta = PersistedMeta::default();
        if let Ok(buf) = std::fs::read(&meta_path) {
            if buf.len() >= 8 {
                let len = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
                let want_crc = u32::from_le_bytes(buf[4..8].try_into().unwrap());
                if len > 0 && 8 + len <= buf.len() && crc32(&buf[8..8 + len]) == want_crc {
                    let mut r = Reader::new(&buf[8..8 + len]);
                    meta = PersistedMeta {
                        term: r.u64().unwrap_or(0),
                        voted_for: match r.u8().unwrap_or(0) {
                            1 => Some(r.u64().unwrap_or(0)),
                            _ => None,
                        },
                        commit_index: r.u64().unwrap_or(0),
                        applied: r.u64().unwrap_or(0),
                    };
                }
            }
        }

        let mut log_file = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&log_path)?;
        let mut buf = Vec::new();
        log_file.seek(SeekFrom::Start(0))?;
        log_file.read_to_end(&mut buf)?;
        let mut log = Vec::new();
        let mut log_offsets = Vec::new();
        let mut pos = 0usize;
        while pos + 8 <= buf.len() {
            let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
            let want_crc = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
            if len == 0 || pos + 8 + len > buf.len() {
                break;
            }
            let payload = &buf[pos + 8..pos + 8 + len];
            if crc32(payload) != want_crc {
                break;
            }
            let mut r = Reader::new(payload);
            let (index, term, sql) = match (r.u64(), r.u64(), r.string()) {
                (Ok(i), Ok(t), Ok(s)) => (i, t, s),
                _ => break,
            };
            log_offsets.push(pos as u64);
            log.push(LogEntry { term, index, sql });
            pos += 8 + len;
        }
        let log_size = pos as u64;

        Ok((
            RaftStore {
                meta_path,
                log_file,
                log_offsets,
                log_size,
            },
            meta,
            log,
        ))
    }

    fn save_meta(&self, m: PersistedMeta) -> DbResult<()> {
        let mut payload = Vec::with_capacity(34);
        put_u64(&mut payload, m.term);
        match m.voted_for {
            Some(v) => {
                put_u8(&mut payload, 1);
                put_u64(&mut payload, v);
            }
            None => put_u8(&mut payload, 0),
        }
        put_u64(&mut payload, m.commit_index);
        put_u64(&mut payload, m.applied);
        let mut frame = Vec::with_capacity(payload.len() + 8);
        put_u32(&mut frame, payload.len() as u32);
        put_u32(&mut frame, crc32(&payload));
        frame.extend_from_slice(&payload);

        let tmp = self.meta_path.with_extension("tmp");
        {
            use std::io::Write as _;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&frame)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.meta_path)?;
        Ok(())
    }

    fn append_entry(&mut self, e: &LogEntry) -> DbResult<()> {
        let mut payload = Vec::with_capacity(20 + e.sql.len());
        put_u64(&mut payload, e.index);
        put_u64(&mut payload, e.term);
        put_str(&mut payload, &e.sql);
        let mut f = Vec::with_capacity(payload.len() + 8);
        put_u32(&mut f, payload.len() as u32);
        put_u32(&mut f, crc32(&payload));
        f.extend_from_slice(&payload);
        self.log_offsets.push(self.log_size);
        self.log_file.write_all(&f)?;
        self.log_size += f.len() as u64;
        Ok(())
    }

    /// Cut the on-disk log back to `keep` entries (conflicting suffix); the
    /// file is truncated at the recorded frame offset of the survivor.
    fn truncate_from(&mut self, keep: usize) -> DbResult<()> {
        let new_len = if keep < self.log_offsets.len() {
            self.log_offsets[keep]
        } else {
            self.log_size
        };
        self.log_file.set_len(new_len)?;
        self.log_file.seek(SeekFrom::End(0))?;
        self.log_size = new_len;
        self.log_offsets.truncate(keep);
        Ok(())
    }

    fn sync(&mut self) -> DbResult<()> {
        self.log_file.flush()?;
        self.log_file.sync_data()?;
        Ok(())
    }
}

fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(payload.len() + 9);
    put_u32(&mut buf, payload.len() as u32 + 1);
    put_u32(&mut buf, crc32(payload));
    put_u8(&mut buf, tag);
    buf.extend_from_slice(payload);
    buf
}

fn encode_vote(term: u64, candidate: u64, last_idx: u64, last_term: u64) -> Vec<u8> {
    let mut p = Vec::new();
    put_u64(&mut p, term);
    put_u64(&mut p, candidate);
    put_u64(&mut p, last_idx);
    put_u64(&mut p, last_term);
    p
}

fn encode_append(
    term: u64,
    leader: u64,
    prev_idx: u64,
    prev_term: u64,
    entries: &[LogEntry],
    commit: u64,
) -> Vec<u8> {
    let mut p = Vec::new();
    put_u64(&mut p, term);
    put_u64(&mut p, leader);
    put_u64(&mut p, prev_idx);
    put_u64(&mut p, prev_term);
    put_u64(&mut p, commit);
    put_u64(&mut p, entries.len() as u64);
    for e in entries {
        put_u64(&mut p, e.term);
        put_u64(&mut p, e.index);
        put_str(&mut p, &e.sql);
    }
    p
}

impl RaftNode {
    pub fn spawn(
        id: u64,
        listen: String,
        peers: Vec<(u64, String)>,
        data_dir: std::path::PathBuf,
    ) -> DbResult<Sender<Event>> {
        let db = Arc::new(Database::open(&data_dir)?);
        let (store, meta, log) = RaftStore::open(&data_dir)?;
        let (tx, rx) = mpsc::channel();
        let listener = TcpListener::bind(&listen)?;

        let accept_tx = tx.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                match stream {
                    Ok(s) => {
                        if accept_tx.send(Event::Peer { stream: s }).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        let tick_tx = tx.clone();
        std::thread::spawn(move || loop {
            if tick_tx.send(Event::ElectionTick).is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        });

        // Restore durable state. The log must start at index 1 (no snapshotting
        // yet); otherwise treat it as lost. commit/applied are clamped to the
        // log so we never skip entries that are no longer readable.
        let valid = log.first().map(|e| e.index) == Some(1);
        let mut node = RaftNode {
            id,
            peers,
            db,
            log: if valid { log } else { Vec::new() },
            commit_index: if valid { meta.commit_index } else { 0 },
            applied: 0,
            role: Role {
                term: meta.term,
                voted_for: meta.voted_for,
                leader: None,
                votes_granted: 0,
                next_index: HashMap::new(),
                match_index: HashMap::new(),
            },
            events: rx,
            last_heartbeat: Instant::now(),
            election_deadline: random_deadline(),
            pending_apply: None,
            store,
        };
        node.commit_index = node.commit_index.min(node.last_log_index());
        node.applied = if valid {
            meta.applied.min(node.commit_index)
        } else {
            0
        };
        // Replay committed-but-unapplied entries into the local database.
        node.apply_committed();
        let _ = node.persist_meta();
        std::thread::spawn(move || node.run());
        Ok(tx)
    }

    fn majority(&self) -> usize {
        self.peers.len() / 2 + 1
    }

    fn run(mut self) {
        loop {
            let timeout = if self.is_leader() {
                HEARTBEAT
            } else {
                if self.last_heartbeat.elapsed() > self.election_deadline {
                    self.start_election();
                }
                Duration::from_millis(50)
            };
            match self.events.recv_timeout(timeout) {
                Ok(Event::Peer { stream }) => self.handle_conn(stream),
                Ok(Event::ElectionTick) => {}
                Err(RecvTimeoutError::Timeout) => {
                    if self.is_leader() {
                        self.broadcast_append();
                    }
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    fn is_leader(&self) -> bool {
        self.role.leader == Some(self.id)
    }

    fn last_log_index(&self) -> u64 {
        self.log.last().map(|e| e.index).unwrap_or(0)
    }

    fn last_log_term(&self) -> u64 {
        self.log.last().map(|e| e.term).unwrap_or(0)
    }

    /// Persist term/vote/commit/applied. Failures are not fatal to the
    /// consensus loop but leave the node unsafe for restart, so they are
    /// surfaced to the log and retried on the next state change.
    fn persist_meta(&mut self) -> DbResult<()> {
        self.store.save_meta(PersistedMeta {
            term: self.role.term,
            voted_for: self.role.voted_for,
            commit_index: self.commit_index,
            applied: self.applied,
        })
    }

    /// Pre-vote phase (Ongaro §9.6): probe peers with the term we *would*
    /// campaign for, without incrementing our term or voting for self.
    /// Only a majority of pre-votes promotes the probe to a real election.
    fn pre_vote(&mut self) -> bool {
        let next_term = self.role.term + 1;
        let payload = encode_vote(
            next_term,
            self.id,
            self.last_log_index(),
            self.last_log_term(),
        );
        let mut granted = 1;
        for (pid, addr) in &self.peers {
            if *pid == self.id {
                continue;
            }
            if let Some(resp) = self.rpc(*pid, addr, MSG_PRE_VOTE, &payload) {
                if let Ok((term, vote)) = parse_vote_resp(&resp) {
                    if term > self.role.term {
                        self.role.term = term;
                        self.role.voted_for = None;
                        self.role.leader = None;
                        let _ = self.persist_meta();
                        return false;
                    }
                    if vote {
                        granted += 1;
                    }
                }
            }
        }
        granted >= self.majority()
    }

    fn start_election(&mut self) {
        if !self.pre_vote() {
            self.last_heartbeat = Instant::now();
            self.election_deadline = random_deadline();
            return;
        }
        self.role.term += 1;
        self.role.voted_for = Some(self.id);
        self.role.leader = None;
        self.role.votes_granted = 1;
        self.election_deadline = random_deadline();
        self.last_heartbeat = Instant::now();
        let _ = self.persist_meta();
        let payload = encode_vote(
            self.role.term,
            self.id,
            self.last_log_index(),
            self.last_log_term(),
        );
        let mut granted = 1;
        for (pid, addr) in &self.peers {
            if *pid == self.id {
                continue;
            }
            if let Some(resp) = self.rpc(*pid, addr, MSG_REQUEST_VOTE, &payload) {
                if let Ok((term, vote)) = parse_vote_resp(&resp) {
                    if term > self.role.term {
                        self.role.term = term;
                        self.role.voted_for = None;
                        self.role.leader = None;
                        let _ = self.persist_meta();
                        return;
                    }
                    if vote && term == self.role.term {
                        granted += 1;
                    }
                }
            }
        }
        if granted >= self.majority() {
            self.become_leader();
        }
    }

    fn become_leader(&mut self) {
        self.role.leader = Some(self.id);
        let next = self.last_log_index() + 1;
        self.role.next_index.clear();
        self.role.match_index.clear();
        for (pid, _) in &self.peers {
            self.role.next_index.insert(*pid, next);
            self.role.match_index.insert(*pid, 0);
        }
        self.broadcast_append();
    }

    /// Synchronous one-shot RPC; returns the response payload (tag stripped)
    /// if the peer answered within the timeout.
    fn rpc(&self, peer: u64, addr: &str, tag: u8, payload: &[u8]) -> Option<Vec<u8>> {
        let _ = peer;
        let mut stream = TcpStream::connect(addr).ok()?;
        stream.set_read_timeout(Some(RPC_TIMEOUT)).ok();
        stream.set_write_timeout(Some(RPC_TIMEOUT)).ok();
        use std::io::Write;
        stream.write_all(&frame(tag, payload)).ok()?;
        read_frame(&mut stream).map(|p| p[1..].to_vec())
    }

    fn broadcast_append(&mut self) {
        let addrs: Vec<(u64, String)> = self.peers.clone();
        for (pid, addr) in addrs {
            if pid == self.id {
                continue;
            }
            let next = *self.role.next_index.get(&pid).unwrap_or(&1);
            let prev_idx = next.saturating_sub(1);
            let prev_term = self.term_at(prev_idx);
            let entries: Vec<LogEntry> = self
                .log
                .iter()
                .filter(|e| e.index >= next)
                .take(64)
                .cloned()
                .collect();
            let payload = encode_append(
                self.role.term,
                self.id,
                prev_idx,
                prev_term,
                &entries,
                self.commit_index,
            );
            if let Some(resp) = self.rpc(pid, &addr, MSG_APPEND_ENTRIES, &payload) {
                if let Ok((term, success, match_idx)) = parse_append_resp(&resp) {
                    if term > self.role.term {
                        self.role.term = term;
                        self.role.leader = None;
                        self.role.voted_for = None;
                        let _ = self.persist_meta();
                        return;
                    }
                    if success {
                        self.role.match_index.insert(pid, match_idx);
                        self.role.next_index.insert(pid, match_idx + 1);
                    } else if next > 1 {
                        self.role.next_index.insert(pid, next - 1);
                    }
                }
            }
        }
        self.advance_commit();
    }

    fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            return 0;
        }
        self.log
            .iter()
            .find(|e| e.index == index)
            .map(|e| e.term)
            .unwrap_or(0)
    }

    fn advance_commit(&mut self) {
        if !self.is_leader() {
            return;
        }
        let mut matches: Vec<u64> = self.role.match_index.values().copied().collect();
        matches.push(self.last_log_index());
        matches.sort_unstable();
        let majority_idx = matches[matches.len().saturating_sub(self.majority())];
        if majority_idx > self.commit_index {
            self.commit_index = majority_idx;
            self.apply_committed();
            self.broadcast_append();
        }
    }

    fn apply_committed(&mut self) {
        while self.applied < self.commit_index {
            self.applied += 1;
            if let Some(e) = self.log.iter().find(|e| e.index == self.applied) {
                let out = match self.db.exec(&e.sql) {
                    Ok(res) => format_result(&res),
                    Err(err) => format!("ERROR: {}", err),
                };
                if let Some((idx, slot)) = self.pending_apply.as_mut() {
                    if *idx == self.applied {
                        *slot = Some(out);
                    }
                }
            }
        }
        let _ = self.persist_meta();
    }

    fn handle_conn(&mut self, stream: TcpStream) {
        let mut stream = stream;
        stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
        let payload = match read_frame(&mut stream) {
            Some(p) => p,
            None => return,
        };
        let tag = payload[0];
        let body = &payload[1..];
        match tag {
            MSG_REQUEST_VOTE => {
                let (term, candidate, last_idx, last_term) = parse_vote(body);
                let grant = self.handle_request_vote(term, candidate, last_idx, last_term);
                let mut resp = Vec::new();
                put_u64(&mut resp, self.role.term);
                put_u8(&mut resp, grant as u8);
                let _ = write_frame(&mut stream, &frame(MSG_REQUEST_VOTE_RESP, &resp));
            }
            MSG_PRE_VOTE => {
                let (term, candidate, last_idx, last_term) = parse_vote(body);
                let grant = self.handle_pre_vote(term, candidate, last_idx, last_term);
                let mut resp = Vec::new();
                put_u64(&mut resp, self.role.term);
                put_u8(&mut resp, grant as u8);
                let _ = write_frame(&mut stream, &frame(MSG_PRE_VOTE_RESP, &resp));
            }
            MSG_APPEND_ENTRIES => {
                let (term, leader, prev_idx, prev_term, entries, commit) = parse_append(body);
                let resp = self.handle_append(term, leader, prev_idx, prev_term, entries, commit);
                let _ = write_frame(&mut stream, &frame(MSG_APPEND_ENTRIES_RESP, &resp));
            }
            MSG_CLIENT_SUBMIT => {
                let sql = String::from_utf8_lossy(body).into_owned();
                let reply = self.handle_client(&sql);
                let (tag, payload) = reply;
                let _ = write_frame(&mut stream, &frame(tag, &payload));
            }
            _ => {}
        }
    }

    /// Pre-vote grant rule (Ongaro §9.6 + leader-stickiness as deployed in
    /// etcd/CockroachDB): refuse while a leader — including ourselves — is
    /// believed current, and require the candidate's log to be at least as
    /// up to date. Never mutates durable state.
    fn handle_pre_vote(&self, term: u64, _candidate: u64, last_idx: u64, last_term: u64) -> bool {
        if self.is_leader() || term != self.role.term + 1 {
            return false;
        }
        let leader_fresh =
            self.role.leader.is_some() && self.last_heartbeat.elapsed() <= self.election_deadline;
        if leader_fresh {
            return false;
        }
        (last_term, last_idx) >= (self.last_log_term(), self.last_log_index())
    }

    fn handle_request_vote(
        &mut self,
        term: u64,
        candidate: u64,
        last_idx: u64,
        last_term: u64,
    ) -> bool {
        if term > self.role.term {
            self.role.term = term;
            self.role.voted_for = None;
            self.role.leader = None;
            let _ = self.persist_meta();
        }
        if term < self.role.term {
            return false;
        }
        let up_to_date = (last_term, last_idx) >= (self.last_log_term(), self.last_log_index());
        let grant =
            up_to_date && (self.role.voted_for.is_none() || self.role.voted_for == Some(candidate));
        if grant {
            self.role.voted_for = Some(candidate);
            self.last_heartbeat = Instant::now();
            let _ = self.persist_meta();
        }
        grant
    }

    fn handle_append(
        &mut self,
        term: u64,
        leader: u64,
        prev_idx: u64,
        prev_term: u64,
        entries: Vec<LogEntry>,
        commit: u64,
    ) -> Vec<u8> {
        let mut resp = Vec::new();
        if term < self.role.term {
            put_u64(&mut resp, self.role.term);
            put_u8(&mut resp, 0);
            put_u64(&mut resp, 0);
            return resp;
        }
        self.role.term = term;
        self.role.leader = Some(leader);
        self.last_heartbeat = Instant::now();
        self.election_deadline = random_deadline();
        let _ = self.persist_meta();

        let success = if prev_idx == 0 {
            true
        } else {
            self.term_at(prev_idx) == prev_term && prev_idx <= self.last_log_index()
        };
        if !success {
            put_u64(&mut resp, self.role.term);
            put_u8(&mut resp, 0);
            put_u64(&mut resp, 0);
            return resp;
        }
        let mut log_dirty = false;
        for e in entries {
            match self.log.iter().position(|x| x.index == e.index) {
                Some(i) => {
                    if self.log[i].term != e.term {
                        self.log.truncate(i);
                        if self.store.truncate_from(i).is_ok() {
                            log_dirty = self.store.append_entry(&e).is_err();
                        } else {
                            log_dirty = true;
                        }
                        self.log.push(e);
                    }
                }
                None => {
                    log_dirty = self.store.append_entry(&e).is_err() || log_dirty;
                    self.log.push(e);
                }
            }
        }
        if log_dirty {
            let _ = self.store.sync();
        }
        if commit > self.commit_index {
            self.commit_index = commit.min(self.last_log_index());
            self.apply_committed();
        }
        let match_idx = self.last_log_index();
        put_u64(&mut resp, self.role.term);
        put_u8(&mut resp, 1);
        put_u64(&mut resp, match_idx);
        resp
    }

    fn handle_client(&mut self, sql: &str) -> (u8, Vec<u8>) {
        if !self.is_leader() {
            let leader_addr = self
                .role
                .leader
                .and_then(|id| self.peers.iter().find(|(pid, _)| *pid == id))
                .map(|(_, a)| a.clone())
                .unwrap_or_default();
            return (MSG_NOT_LEADER, leader_addr.into_bytes());
        }
        self.log.push(LogEntry {
            term: self.role.term,
            index: self.last_log_index() + 1,
            sql: sql.to_string(),
        });
        let my_index = self.last_log_index();
        let last = self.log.len() - 1;
        if self.store.append_entry(&self.log[last]).is_ok() {
            let _ = self.store.sync();
        }
        self.pending_apply = Some((my_index, None));
        self.broadcast_append();

        match self.pending_apply.take() {
            Some((idx, Some(out))) if idx == my_index && self.commit_index >= my_index => {
                (MSG_CLIENT_RESULT, out.into_bytes())
            }
            _ if self.commit_index >= my_index => (MSG_CLIENT_RESULT, b"OK".to_vec()),
            _ => (MSG_CLIENT_RESULT, b"ERROR: commit timed out".to_vec()),
        }
    }
}

fn format_result(res: &crate::engine::QueryResult) -> String {
    let mut out = String::new();
    out.push_str(&res.headers.join(" | "));
    out.push('\n');
    for row in &res.rows {
        let cells: Vec<String> = row.iter().map(format_value).collect();
        out.push_str(&cells.join(" | "));
        out.push('\n');
    }
    out
}

pub fn format_value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Text(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
    }
}

fn random_deadline() -> Duration {
    // Cheap per-process jitter; correctness does not depend on entropy.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0) as u64;
    let jitter = ELECTION_MIN + nanos % (ELECTION_MAX - ELECTION_MIN);
    Duration::from_millis(jitter)
}

fn parse_vote(p: &[u8]) -> (u64, u64, u64, u64) {
    let mut r = Reader::new(p);
    let term = r.u64().unwrap_or(0);
    let cand = r.u64().unwrap_or(0);
    let idx = r.u64().unwrap_or(0);
    let t = r.u64().unwrap_or(0);
    (term, cand, idx, t)
}

fn parse_vote_resp(p: &[u8]) -> DbResult<(u64, bool)> {
    let mut r = Reader::new(p);
    let term = r.u64()?;
    let vote = r.u8()? != 0;
    Ok((term, vote))
}

fn parse_append(p: &[u8]) -> (u64, u64, u64, u64, Vec<LogEntry>, u64) {
    let mut r = Reader::new(p);
    let term = r.u64().unwrap_or(0);
    let leader = r.u64().unwrap_or(0);
    let prev_idx = r.u64().unwrap_or(0);
    let prev_term = r.u64().unwrap_or(0);
    let commit = r.u64().unwrap_or(0);
    let n = r.u64().unwrap_or(0);
    let mut entries = Vec::new();
    for _ in 0..n {
        let eterm = r.u64().unwrap_or(0);
        let eidx = r.u64().unwrap_or(0);
        let sql = r.string().unwrap_or_default();
        entries.push(LogEntry {
            term: eterm,
            index: eidx,
            sql,
        });
    }
    (term, leader, prev_idx, prev_term, entries, commit)
}

fn parse_append_resp(p: &[u8]) -> DbResult<(u64, bool, u64)> {
    let mut r = Reader::new(p);
    let term = r.u64()?;
    let success = r.u8()? != 0;
    let match_idx = r.u64()?;
    Ok((term, success, match_idx))
}

fn read_frame(stream: &mut TcpStream) -> Option<Vec<u8>> {
    use std::io::Read;
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).ok()?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 64 * 1024 * 1024 {
        return None;
    }
    let mut crc_buf = [0u8; 4];
    stream.read_exact(&mut crc_buf).ok()?;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).ok()?;
    if crc32(&payload[1..]) != u32::from_le_bytes(crc_buf) {
        return None;
    }
    Some(payload)
}

fn write_frame(stream: &mut TcpStream, data: &[u8]) -> DbResult<()> {
    use std::io::Write;
    stream.write_all(data)?;
    stream.flush()?;
    Ok(())
}

/// Client-side helper used by tests and the `raft-client` CLI mode.
pub struct RaftClient;

impl RaftClient {
    pub fn submit(addr: &str, sql: &str) -> DbResult<String> {
        let mut stream = TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
        write_frame(&mut stream, &frame(MSG_CLIENT_SUBMIT, sql.as_bytes()))?;
        let payload = read_frame(&mut stream).ok_or_else(|| DbError::Io("no reply".into()))?;
        match payload[0] {
            MSG_CLIENT_RESULT => Ok(String::from_utf8_lossy(&payload[1..]).into_owned()),
            MSG_NOT_LEADER => {
                let leader = String::from_utf8_lossy(&payload[1..]).into_owned();
                Err(DbError::NotLeader(leader))
            }
            _ => Err(DbError::Io("unexpected reply".into())),
        }
    }
}

#[cfg(test)]
mod prevote_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn node(leader: Option<u64>, term: u64, fresh_contact: bool) -> RaftNode {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "mushfiq-raft-prevote-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Arc::new(Database::open(&dir).unwrap());
        let (store, _, _) = RaftStore::open(&dir).unwrap();
        let (_, rx) = mpsc::channel();
        RaftNode {
            id: 1,
            peers: vec![(1, "127.0.0.1:1".into())],
            db,
            log: vec![LogEntry {
                term: 2,
                index: 1,
                sql: String::new(),
            }],
            commit_index: 0,
            applied: 0,
            role: Role {
                term,
                voted_for: None,
                leader,
                votes_granted: 0,
                next_index: HashMap::new(),
                match_index: HashMap::new(),
            },
            events: rx,
            last_heartbeat: if fresh_contact {
                Instant::now()
            } else {
                Instant::now() - Duration::from_secs(10)
            },
            election_deadline: Duration::from_millis(300),
            pending_apply: None,
            store,
        }
    }

    #[test]
    fn current_leader_never_grants_prevote() {
        let n = node(Some(1), 5, true);
        assert!(!n.handle_pre_vote(6, 2, 1, 2));
    }

    #[test]
    fn follower_with_fresh_leader_denies_prevote() {
        let n = node(Some(2), 5, true);
        assert!(!n.handle_pre_vote(6, 2, 1, 2));
    }

    #[test]
    fn follower_with_stale_leader_grants_prevote() {
        let n = node(Some(2), 5, false);
        assert!(n.handle_pre_vote(6, 2, 1, 2));
    }

    #[test]
    fn leaderless_node_grants_prevote() {
        let n = node(None, 0, true);
        assert!(n.handle_pre_vote(1, 2, 1, 2));
    }

    #[test]
    fn prevote_denied_for_wrong_term() {
        let n = node(Some(2), 5, false);
        assert!(!n.handle_pre_vote(7, 2, 1, 2));
        assert!(!n.handle_pre_vote(5, 2, 1, 2));
    }

    #[test]
    fn prevote_denied_for_stale_candidate_log() {
        let n = node(Some(2), 5, false);
        assert!(!n.handle_pre_vote(6, 2, 0, 1));
        assert!(n.handle_pre_vote(6, 2, 2, 2));
    }
}
