//! Write-ahead log.
//!
//! Physical layout: a sequence of frames, each
//! `[payload_len u32][crc32 u32][payload]`.
//!
//! Logical record payload: `[lsn u64][tx u64][kind u8][data]` with kinds:
//! BEGIN (no data), INSERT ([table u32][key][row]), DELETE ([table u32][key]),
//! COMMIT ([commit_ts u64]), CHECKPOINT ([last_commit_ts u64]).
//!
//! Durability protocol: the COMMIT frame is fsynced before a transaction is
//! acknowledged. Data pages are only flushed at checkpoints/close, always
//! after the commit record is durable. Recovery replays every committed
//! transaction found in the log; replay is idempotent because MVCC version
//! application skips a version whose commit timestamp already exists.

use crate::bytesio::{crc32, put_bytes, put_u32, put_u64, put_u8, Reader};
use crate::types::DbResult;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

pub const REC_BEGIN: u8 = 1;
pub const REC_INSERT: u8 = 2;
pub const REC_DELETE: u8 = 3;
pub const REC_COMMIT: u8 = 4;
pub const REC_CHECKPOINT: u8 = 5;

pub struct Wal {
    file: File,
    pub next_lsn: u64,
}

#[derive(Debug, Clone)]
pub struct WalRecord {
    pub lsn: u64,
    pub tx: u64,
    pub kind: u8,
    pub data: Vec<u8>,
}

impl Wal {
    pub fn open(path: &Path) -> DbResult<Wal> {
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        Ok(Wal { file, next_lsn: 1 })
    }

    pub fn append(&mut self, tx: u64, kind: u8, data: &[u8]) -> DbResult<u64> {
        let lsn = self.next_lsn;
        self.next_lsn += 1;
        let mut payload = Vec::with_capacity(17 + data.len());
        put_u64(&mut payload, lsn);
        put_u64(&mut payload, tx);
        put_u8(&mut payload, kind);
        payload.extend_from_slice(data);
        let mut frame = Vec::with_capacity(payload.len() + 8);
        put_u32(&mut frame, payload.len() as u32);
        put_u32(&mut frame, crc32(&payload));
        frame.extend_from_slice(&payload);
        self.file.write_all(&frame)?;
        Ok(lsn)
    }

    pub fn flush(&mut self) -> DbResult<()> {
        self.file.flush()?;
        self.file.sync_data()?;
        Ok(())
    }

    /// Push buffered frames to the OS without an fsync (used when the
    /// synchronous pragma is NORMAL/OFF).
    pub fn flush_buf(&mut self) -> DbResult<()> {
        self.file.flush()?;
        Ok(())
    }

    pub fn append_and_flush(&mut self, tx: u64, kind: u8, data: &[u8]) -> DbResult<u64> {
        let lsn = self.append(tx, kind, data)?;
        self.flush()?;
        Ok(lsn)
    }

    /// Read every intact frame in the log; stops at the first torn frame.
    pub fn scan(&mut self) -> DbResult<Vec<WalRecord>> {
        let mut buf = Vec::new();
        self.file.seek(SeekFrom::Start(0))?;
        self.file.read_to_end(&mut buf)?;
        let mut out = Vec::new();
        let mut pos = 0usize;
        let mut max_lsn = 0u64;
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
            let lsn = r.u64()?;
            let tx = r.u64()?;
            let kind = r.u8()?;
            let data = payload[r.pos..].to_vec();
            max_lsn = max_lsn.max(lsn);
            out.push(WalRecord {
                lsn,
                tx,
                kind,
                data,
            });
            pos += 8 + len;
        }
        self.next_lsn = max_lsn + 1;
        Ok(out)
    }

    /// After flushing all pages: write a checkpoint record, sync, then keep
    /// only the tail of the log starting at that record.
    pub fn checkpoint(&mut self, last_commit_ts: u64) -> DbResult<()> {
        let mut data = Vec::new();
        put_u64(&mut data, last_commit_ts);
        self.append(0, REC_CHECKPOINT, &data)?;
        self.flush()?;

        let mut buf = Vec::new();
        self.file.seek(SeekFrom::Start(0))?;
        self.file.read_to_end(&mut buf)?;
        let mut keep_from = None;
        let mut pos = 0usize;
        while pos + 8 <= buf.len() {
            let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
            let want_crc = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
            if len == 0
                || pos + 8 + len > buf.len()
                || crc32(&buf[pos + 8..pos + 8 + len]) != want_crc
            {
                break;
            }
            let payload = &buf[pos + 8..pos + 8 + len];
            if payload.len() >= 17 && payload[16] == REC_CHECKPOINT {
                keep_from = Some(pos);
            }
            pos += 8 + len;
        }
        if let Some(keep) = keep_from {
            let kept = buf[keep..].to_vec();
            self.file.set_len(0)?;
            self.file.seek(SeekFrom::Start(0))?;
            self.file.write_all(&kept)?;
            self.file.flush()?;
            self.file.sync_all()?;
            let mut max_lsn = 0u64;
            let mut p = 0usize;
            while p + 8 <= kept.len() {
                let len = u32::from_le_bytes(kept[p..p + 4].try_into().unwrap()) as usize;
                let payload = &kept[p + 8..p + 8 + len];
                let mut r = Reader::new(payload);
                max_lsn = max_lsn.max(r.u64()?);
                p += 8 + len;
            }
            self.next_lsn = max_lsn + 1;
        }
        self.file.seek(SeekFrom::End(0))?;
        Ok(())
    }

    pub fn append_insert_data(table_id: u32, key: &[u8], row: &[u8]) -> Vec<u8> {
        let mut d = Vec::new();
        put_u32(&mut d, table_id);
        put_bytes(&mut d, key);
        put_bytes(&mut d, row);
        d
    }

    pub fn append_delete_data(table_id: u32, key: &[u8]) -> Vec<u8> {
        let mut d = Vec::new();
        put_u32(&mut d, table_id);
        put_bytes(&mut d, key);
        d
    }
}

pub fn parse_insert_data(data: &[u8]) -> DbResult<(u32, Vec<u8>, Vec<u8>)> {
    let mut r = Reader::new(data);
    let t = r.u32()?;
    let key = r.bytes()?;
    let row = r.bytes()?;
    Ok((t, key, row))
}

pub fn parse_delete_data(data: &[u8]) -> DbResult<(u32, Vec<u8>)> {
    let mut r = Reader::new(data);
    let t = r.u32()?;
    let key = r.bytes()?;
    Ok((t, key))
}
