//! Page-based storage: a file cut into fixed-size pages plus a bounded
//! write-back buffer pool with clock-sweep eviction.
//!
//! Page 0 is the super page: magic, page size, page count, freelist head.
//! Freed pages are kept on a singly linked freelist inside the file.
//!
//! Eviction follows the classical clock-sweep algorithm (an approximation
//! of LRU in the spirit of LeanStore's buffer management): every cached
//! page carries a referenced bit, the hand clears it on the first pass and
//! evicts on the second. Dirty victims are written back (never fsynced —
//! the WAL is the durability record and recovery replay is idempotent),
//! so a busy cache no longer forces a full flush+fsync of every page.

use crate::bytesio::{crc32, put_u32, Reader};
use crate::types::{DbError, DbResult};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

pub const PAGE_SIZE: usize = 4096;
/// Buffer pool capacity in pages (4096 x 4 KiB = 16 MiB).
pub const MAX_CACHE_PAGES: usize = 4096;
const MAGIC: u32 = 0x4D53_464B; // "MSFK"

pub struct Pager {
    file: File,
    path: std::path::PathBuf,
    pub num_pages: u32,
    freelist_head: u32,
    cache: HashMap<u32, PageBuf>,
    /// Circular eviction order over cached page ids (clock hand = index).
    clock: Vec<u32>,
    hand: usize,
    max_cache: usize,
}

struct PageBuf {
    data: Box<[u8; PAGE_SIZE]>,
    dirty: bool,
    referenced: bool,
}

impl Pager {
    pub fn open(path: &Path) -> DbResult<Pager> {
        let exists = path.exists();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let (num_pages, freelist_head) = if exists && file.metadata()?.len() > 0 {
            let mut buf = vec![0u8; PAGE_SIZE];
            file.read_exact(&mut buf)?;
            let mut r = Reader::new(&buf);
            let magic = r.u32()?;
            if magic != MAGIC {
                return Err(DbError::Corrupt("bad magic in data file".into()));
            }
            let ps = r.u32()? as usize;
            if ps != PAGE_SIZE {
                return Err(DbError::Corrupt(format!(
                    "page size {} != {}",
                    ps, PAGE_SIZE
                )));
            }
            (r.u32()?, r.u32()?)
        } else {
            (1, 0) // just the super page
        };
        Ok(Pager {
            file,
            path: path.to_path_buf(),
            num_pages,
            freelist_head,
            cache: HashMap::new(),
            clock: Vec::new(),
            hand: 0,
            max_cache: MAX_CACHE_PAGES,
        })
    }

    /// Number of pages currently resident in the buffer pool.
    pub fn cached_pages(&self) -> usize {
        self.cache.len()
    }

    /// Override the buffer pool capacity (used by tests to exercise
    /// eviction without allocating thousands of pages).
    pub fn set_cache_limit(&mut self, pages: usize) {
        self.max_cache = pages.max(1);
    }

    fn cache_insert(&mut self, id: u32, data: Box<[u8; PAGE_SIZE]>, dirty: bool) -> DbResult<()> {
        if let Some(pb) = self.cache.get_mut(&id) {
            pb.data = data;
            pb.dirty = pb.dirty || dirty;
            pb.referenced = true;
            return Ok(());
        }
        while self.cache.len() >= self.max_cache {
            self.evict_one()?;
        }
        self.cache.insert(
            id,
            PageBuf {
                data,
                dirty,
                referenced: true,
            },
        );
        self.clock.push(id);
        Ok(())
    }

    /// One clock-sweep step: advance the hand, clearing referenced bits,
    /// until a victim is found; flush it if dirty and drop it.
    fn evict_one(&mut self) -> DbResult<()> {
        loop {
            if self.clock.is_empty() {
                return Ok(());
            }
            if self.hand >= self.clock.len() {
                self.hand = 0;
            }
            let id = self.clock[self.hand];
            let Some(pb) = self.cache.get(&id) else {
                self.clock.swap_remove(self.hand);
                continue;
            };
            if pb.referenced {
                self.cache.get_mut(&id).unwrap().referenced = false;
                self.hand += 1;
                continue;
            }
            if pb.dirty {
                self.flush_page(id)?;
            }
            self.cache.remove(&id);
            self.clock.swap_remove(self.hand);
            return Ok(());
        }
    }

    pub fn read_page(&mut self, id: u32) -> DbResult<Vec<u8>> {
        if id == 0 || id >= self.num_pages {
            return Err(DbError::Corrupt(format!("page id {} out of range", id)));
        }
        if let Some(pb) = self.cache.get(&id) {
            let copy = pb.data.as_ref().to_vec();
            self.cache.get_mut(&id).unwrap().referenced = true;
            return Ok(copy);
        }
        let mut buf = vec![0u8; PAGE_SIZE];
        self.file
            .read_exact_at(&mut buf, id as u64 * PAGE_SIZE as u64)?;
        self.cache_insert(id, Box::new(buf.as_slice().try_into().unwrap()), false)?;
        Ok(buf)
    }

    pub fn write_page(&mut self, id: u32, data: &[u8]) -> DbResult<()> {
        if id == 0 || id >= self.num_pages {
            return Err(DbError::Corrupt(format!("page id {} out of range", id)));
        }
        let mut data_buf = Box::new([0u8; PAGE_SIZE]);
        data_buf[..data.len().min(PAGE_SIZE)].copy_from_slice(&data[..data.len().min(PAGE_SIZE)]);
        self.cache_insert(id, data_buf, true)?;
        Ok(())
    }

    pub fn alloc_page(&mut self) -> DbResult<u32> {
        let id = if self.freelist_head != 0 {
            let head = self.freelist_head;
            let page = self.read_page(head)?;
            let mut r = Reader::new(&page);
            self.freelist_head = r.u32()?;
            head
        } else {
            self.num_pages
        };
        if id == self.num_pages {
            self.num_pages += 1;
        }
        self.cache_insert(id, Box::new([0u8; PAGE_SIZE]), true)?;
        Ok(id)
    }

    pub fn free_page(&mut self, id: u32) -> DbResult<()> {
        if id == 0 {
            return Ok(());
        }
        let mut head = Vec::new();
        put_u32(&mut head, self.freelist_head);
        self.write_page(id, &head)?;
        self.freelist_head = id;
        Ok(())
    }

    fn write_super(&mut self) -> DbResult<()> {
        let mut buf = Vec::with_capacity(20);
        put_u32(&mut buf, MAGIC);
        put_u32(&mut buf, PAGE_SIZE as u32);
        put_u32(&mut buf, self.num_pages);
        put_u32(&mut buf, self.freelist_head);
        let sum = crc32(&buf);
        put_u32(&mut buf, sum);
        buf.resize(PAGE_SIZE, 0);
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&buf)?;
        Ok(())
    }

    pub fn flush_page(&mut self, id: u32) -> DbResult<()> {
        if let Some(pb) = self.cache.get_mut(&id) {
            if pb.dirty {
                self.file
                    .write_all_at(pb.data.as_ref(), id as u64 * PAGE_SIZE as u64)?;
                pb.dirty = false;
            }
        }
        Ok(())
    }

    pub fn flush_all(&mut self) -> DbResult<()> {
        let ids: Vec<u32> = self.cache.keys().copied().collect();
        for id in ids {
            self.flush_page(id)?;
        }
        self.file.seek(SeekFrom::Start(0))?;
        self.write_super()?;
        self.file.flush()?;
        self.file.sync_all()?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

trait FileExt {
    fn read_exact_at(&mut self, buf: &mut [u8], off: u64) -> std::io::Result<()>;
    fn write_all_at(&mut self, buf: &[u8], off: u64) -> std::io::Result<()>;
}

impl FileExt for File {
    fn read_exact_at(&mut self, buf: &mut [u8], off: u64) -> std::io::Result<()> {
        self.seek(SeekFrom::Start(off))?;
        self.read_exact(buf)
    }

    fn write_all_at(&mut self, buf: &[u8], off: u64) -> std::io::Result<()> {
        self.seek(SeekFrom::Start(off))?;
        self.write_all(buf)
    }
}
