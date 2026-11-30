//! Buffer pool tests: clock-sweep eviction must keep the cache bounded
//! while preserving on-disk contents exactly.

use mushfiqdb::pager::{Pager, PAGE_SIZE};
use std::collections::HashMap;
use std::path::PathBuf;

fn tmppath(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mushfiq-pager-{}-{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("data.db")
}

fn pattern(page: u32, byte: usize) -> u8 {
    ((page as usize * 31 + byte) % 251) as u8
}

#[test]
fn clock_eviction_bounds_cache_and_preserves_data() {
    let path = tmppath("evict");
    let mut pager = Pager::open(&path).unwrap();
    pager.set_cache_limit(32);

    let mut written: HashMap<u32, Vec<u8>> = HashMap::new();
    for i in 1..=200u32 {
        let id = pager.alloc_page().unwrap();
        let data: Vec<u8> = (0..PAGE_SIZE).map(|b| pattern(i, b)).collect();
        pager.write_page(id, &data).unwrap();
        written.insert(id, data);
    }
    assert!(
        pager.cached_pages() <= 32,
        "cache grew past its limit: {}",
        pager.cached_pages()
    );

    // Every page must read back correctly, whether it is still cached or
    // was flushed to the file by eviction.
    for (id, want) in &written {
        let got = pager.read_page(*id).unwrap();
        assert_eq!(&got, want, "page {} corrupted after eviction", id);
    }
    assert!(
        pager.cached_pages() <= 32,
        "cache grew past its limit during reads: {}",
        pager.cached_pages()
    );

    pager.flush_all().unwrap();
    drop(pager);
    let mut pager = Pager::open(&path).unwrap();
    for (id, want) in &written {
        let got = pager.read_page(*id).unwrap();
        assert_eq!(&got, want, "page {} wrong after reopen", id);
    }
}

#[test]
fn eviction_never_loses_dirty_updates() {
    let path = tmppath("dirty");
    let mut pager = Pager::open(&path).unwrap();
    pager.set_cache_limit(8);

    let mut ids = Vec::new();
    for i in 0..100u32 {
        let id = pager.alloc_page().unwrap();
        ids.push(id);
        pager.write_page(id, &(i as u64).to_le_bytes()).unwrap();
        // Overwrite half the pages to exercise the dirty-bit update path.
        if i % 2 == 0 {
            pager
                .write_page(id, &(i as u64 + 1000).to_le_bytes())
                .unwrap();
        }
    }
    assert!(pager.cached_pages() <= 8);

    pager.flush_all().unwrap();
    drop(pager);
    let mut pager = Pager::open(&path).unwrap();
    for (i, id) in ids.iter().enumerate() {
        let got = pager.read_page(*id).unwrap();
        let want = if (i as u32).is_multiple_of(2) {
            (i as u64 + 1000).to_le_bytes()
        } else {
            (i as u64).to_le_bytes()
        };
        assert_eq!(&got[..8], &want, "page {} wrong after reopen", id);
    }
}
