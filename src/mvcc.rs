//! MVCC version chains and transaction bookkeeping.
//!
//! Every B+tree value is a version list, newest first:
//! `[n u16]` then n entries of `[commit_ts u64][flags u8][len u32][payload]`
//! where flags bit 0 marks a tombstone. A reader picks the first version
//! with `commit_ts <= snapshot_ts`; a tombstone means the row is deleted
//! for that snapshot.
//!
//! Writes are buffered in the transaction and applied at commit time, so
//! no uncommitted data ever reaches a page. Commits are serialized under
//! the engine lock and use first-committer-wins conflict detection.

use crate::bytesio::{put_u16, put_u32, put_u64, put_u8, Reader};
use crate::types::{DbError, DbResult};
use std::collections::HashMap;

pub const FLAG_TOMBSTONE: u8 = 1;

#[derive(Debug, Clone)]
pub struct Version {
    pub commit_ts: u64,
    pub tombstone: bool,
    pub payload: Vec<u8>,
}

pub fn decode_versions(list: &[u8]) -> DbResult<Vec<Version>> {
    let mut r = Reader::new(list);
    let n = r.u16()? as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let commit_ts = r.u64()?;
        let flags = r.u8()?;
        let payload = r.bytes()?;
        out.push(Version {
            commit_ts,
            tombstone: flags & FLAG_TOMBSTONE != 0,
            payload,
        });
    }
    Ok(out)
}

pub fn encode_versions(versions: &[Version]) -> Vec<u8> {
    let mut out = Vec::new();
    put_u16(&mut out, versions.len() as u16);
    for v in versions {
        put_u64(&mut out, v.commit_ts);
        put_u8(&mut out, if v.tombstone { FLAG_TOMBSTONE } else { 0 });
        put_u32(&mut out, v.payload.len() as u32);
        out.extend_from_slice(&v.payload);
    }
    out
}

/// Read the version visible at `snapshot_ts`.
pub fn visible_version<'a>(
    versions: &'a [Version],
    snapshot_ts: u64,
) -> Option<&'a Version> {
    versions.iter().find(|v| v.commit_ts <= snapshot_ts)
}

/// Prepend a new version, dropping one it replaces, and garbage-collect
/// versions no live snapshot can see. Keeps the newest version at or below
/// `snapshot_floor` so long-running readers still resolve their snapshot.
pub fn apply_version(
    versions: &mut Vec<Version>,
    new: Version,
    snapshot_floor: u64,
) {
    if versions.first().map(|v| v.commit_ts) == Some(new.commit_ts) {
        versions[0] = new;
    } else {
        versions.insert(0, new);
    }
    // Find the newest version <= snapshot_floor.
    let mut anchor = None;
    for i in 0..versions.len() {
        if versions[i].commit_ts <= snapshot_floor {
            anchor = Some(i);
            break;
        }
    }
    let anchor = anchor.unwrap_or(versions.len().saturating_sub(1));
    let mut kept: Vec<Version> = Vec::new();
    for (i, v) in versions.iter().enumerate() {
        let is_anchor = i == anchor;
        let newer_than_floor = v.commit_ts > snapshot_floor;
        if is_anchor || newer_than_floor {
            kept.push(v.clone());
        }
    }
    *versions = kept;
}

#[derive(Debug, Clone)]
pub enum WriteOp {
    Put(Vec<Value>),
    Del,
}

use crate::types::Value;

#[derive(Debug)]
pub struct Tx {
    pub id: u64,
    pub begin_ts: u64,
    /// table_id -> key -> operation, in first-write order per key.
    pub writes: HashMap<u32, HashMap<Vec<u8>, WriteOp>>,
    pub order: Vec<(u32, Vec<u8>)>,
}

impl Tx {
    pub fn new(id: u64, begin_ts: u64) -> Tx {
        Tx {
            id,
            begin_ts,
            writes: HashMap::new(),
            order: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    pub fn write(&mut self, table_id: u32, key: Vec<u8>, op: WriteOp) {
        let entry = self.writes.entry(table_id).or_default();
        if !entry.contains_key(&key) {
            self.order.push((table_id, key.clone()));
        }
        entry.insert(key, op);
    }

    /// A write set entry shadows reads of the same key made earlier in
    /// this transaction (read-your-own-writes).
    pub fn read_own_write(&self, table_id: u32, key: &[u8]) -> Option<&WriteOp> {
        self.writes.get(&table_id).and_then(|m| m.get(key))
    }
}

pub fn new_tx_err() -> DbError {
    DbError::WriteConflict
}
