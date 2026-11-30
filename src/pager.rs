//! Page-based storage: a file cut into fixed-size pages plus a simple
//! write-back buffer pool.
//!
//! Page 0 is the super page: magic, page size, page count, freelist head.
//! Freed pages are kept on a singly linked freelist inside the file.

use crate::bytesio::{crc32, put_u32, Reader};
use crate::types::{DbError, DbResult};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

pub const PAGE_SIZE: usize = 4096;
const MAGIC: u32 = 0x4D53_464B; // "MSFK"

pub struct Pager {
    file: File,
    path: std::path::PathBuf,
    pub num_pages: u32,
    freelist_head: u32,
    cache: HashMap<u32, PageBuf>,
}

struct PageBuf {
    data: Box<[u8; PAGE_SIZE]>,
    dirty: bool,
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
        })
    }

    pub fn read_page(&mut self, id: u32) -> DbResult<Vec<u8>> {
        if id == 0 || id >= self.num_pages {
            return Err(DbError::Corrupt(format!("page id {} out of range", id)));
        }
        if let Some(pb) = self.cache.get(&id) {
            return Ok(pb.data.as_ref().to_vec());
        }
        let mut buf = vec![0u8; PAGE_SIZE];
        self.file
            .read_exact_at(&mut buf, id as u64 * PAGE_SIZE as u64)?;
        if self.cache.len() > 4096 {
            self.flush_all()?;
        }
        self.cache.insert(
            id,
            PageBuf {
                data: Box::new(buf.as_slice().try_into().unwrap()),
                dirty: false,
            },
        );
        Ok(buf)
    }

    pub fn write_page(&mut self, id: u32, data: &[u8]) -> DbResult<()> {
        if id == 0 || id >= self.num_pages {
            return Err(DbError::Corrupt(format!("page id {} out of range", id)));
        }
        let mut pb = PageBuf {
            data: Box::new([0u8; PAGE_SIZE]),
            dirty: true,
        };
        pb.data[..data.len().min(PAGE_SIZE)].copy_from_slice(&data[..data.len().min(PAGE_SIZE)]);
        self.cache.insert(id, pb);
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
        self.cache.insert(
            id,
            PageBuf {
                data: Box::new([0u8; PAGE_SIZE]),
                dirty: true,
            },
        );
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
