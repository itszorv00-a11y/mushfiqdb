//! On-disk B+tree index stored in fixed-size pages through the pager.
//!
//! Leaf node:   [kind u8 = 1][n u16][next_leaf u32] then n entries
//!              entry = [klen u16][key][vlen u32][value]
//! Internal:    [kind u8 = 2][n u16][child0 u32] then n entries
//!              entry = [klen u16][key][child u32]
//!
//! Nodes are parsed into an in-memory form, mutated, and serialized back.
//! Splits propagate upward and a new root is allocated when the old root
//! splits. Deletions are lazy: entries are removed from their leaf, leaves
//! are never merged or rebalanced.

use crate::bytesio::{put_u16, put_u32, Reader};
use crate::pager::Pager;
use crate::types::{DbError, DbResult};

pub const LEAF: u8 = 1;
pub const INTERNAL: u8 = 2;
const HEADER: usize = 7;
/// An entry plus node overhead must fit a page; anything bigger is rejected.
const MAX_ENTRY: usize = 2000;
/// Serialize the node only if it fits with this margin left over.
const PAGE_MARGIN: usize = 16;

#[derive(Debug, Clone)]
pub struct Leaf {
    pub entries: Vec<(Vec<u8>, Vec<u8>)>,
    pub next: u32,
}

#[derive(Debug, Clone)]
pub struct Internal {
    /// children[0] < keys[0] <= children[1] < keys[1] <= ...
    pub children: Vec<u32>,
    pub keys: Vec<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub enum Node {
    Leaf(Leaf),
    Internal(Internal),
}

impl Node {
    pub fn kind(&self) -> u8 {
        match self {
            Node::Leaf(_) => LEAF,
            Node::Internal(_) => INTERNAL,
        }
    }

    pub fn parse(buf: &[u8]) -> DbResult<Node> {
        if buf.len() < HEADER {
            return Err(DbError::Corrupt("node shorter than header".into()));
        }
        let n = u16::from_le_bytes([buf[1], buf[2]]) as usize;
        match buf[0] {
            LEAF => {
                let next = u32::from_le_bytes(buf[3..7].try_into().unwrap());
                let mut r = Reader::new(&buf[HEADER..]);
                let mut entries = Vec::with_capacity(n);
                for _ in 0..n {
                    let klen = r.u16()? as usize;
                    let key = r.take(klen)?.to_vec();
                    let vlen = r.u32()? as usize;
                    let value = r.take(vlen)?.to_vec();
                    entries.push((key, value));
                }
                Ok(Node::Leaf(Leaf { entries, next }))
            }
            INTERNAL => {
                let child0 = u32::from_le_bytes(buf[3..7].try_into().unwrap());
                let mut r = Reader::new(&buf[HEADER..]);
                let mut children = Vec::with_capacity(n + 1);
                let mut keys = Vec::with_capacity(n);
                children.push(child0);
                for _ in 0..n {
                    let klen = r.u16()? as usize;
                    let key = r.take(klen)?.to_vec();
                    let child = r.u32()?;
                    keys.push(key);
                    children.push(child);
                }
                Ok(Node::Internal(Internal { children, keys }))
            }
            k => Err(DbError::Corrupt(format!("unknown node kind {}", k))),
        }
    }

    pub fn serialize(&self) -> DbResult<Vec<u8>> {
        let mut out = Vec::with_capacity(crate::pager::PAGE_SIZE);
        match self {
            Node::Leaf(l) => {
                out.push(LEAF);
                put_u16(&mut out, l.entries.len() as u16);
                put_u32(&mut out, l.next);
                for (k, v) in &l.entries {
                    if 2 + k.len() + 4 + v.len() > MAX_ENTRY {
                        return Err(DbError::RowTooLarge);
                    }
                    put_u16(&mut out, k.len() as u16);
                    out.extend_from_slice(k);
                    put_u32(&mut out, v.len() as u32);
                    out.extend_from_slice(v);
                }
            }
            Node::Internal(i) => {
                if i.keys.is_empty() {
                    return Err(DbError::Corrupt("empty internal node".into()));
                }
                out.push(INTERNAL);
                put_u16(&mut out, i.keys.len() as u16);
                put_u32(&mut out, i.children[0]);
                for (k, c) in i.keys.iter().zip(i.children[1..].iter()) {
                    put_u16(&mut out, k.len() as u16);
                    out.extend_from_slice(k);
                    put_u32(&mut out, *c);
                }
            }
        }
        if out.len() + PAGE_MARGIN > crate::pager::PAGE_SIZE {
            return Err(DbError::RowTooLarge);
        }
        Ok(out)
    }
}

pub fn read_node(pager: &mut Pager, page: u32) -> DbResult<Node> {
    let buf = pager.read_page(page)?;
    Node::parse(&buf)
}

pub fn write_node(pager: &mut Pager, page: u32, node: &Node) -> DbResult<()> {
    pager.write_page(page, &node.serialize()?)
}

pub fn create_empty_root(pager: &mut Pager) -> DbResult<u32> {
    let root = pager.alloc_page()?;
    write_node(
        pager,
        root,
        &Node::Leaf(Leaf {
            entries: Vec::new(),
            next: 0,
        }),
    )?;
    Ok(root)
}

/// Insert or replace `value` under `key`; returns the (possibly new) root.
pub fn insert(pager: &mut Pager, root: u32, key: &[u8], value: &[u8]) -> DbResult<u32> {
    if 2 + key.len() + 4 + value.len() > MAX_ENTRY {
        return Err(DbError::RowTooLarge);
    }
    match insert_rec(pager, root, key, value)? {
        None => Ok(root),
        Some((sep, right)) => {
            let node = Node::Internal(Internal {
                children: vec![root, right],
                keys: vec![sep],
            });
            let new_root = pager.alloc_page()?;
            write_node(pager, new_root, &node)?;
            Ok(new_root)
        }
    }
}

fn insert_rec(
    pager: &mut Pager,
    page: u32,
    key: &[u8],
    value: &[u8],
) -> DbResult<Option<(Vec<u8>, u32)>> {
    let node = read_node(pager, page)?;
    match node {
        Node::Leaf(mut leaf) => {
            let pos = leaf.entries.partition_point(|(k, _)| k.as_slice() < key);
            if pos < leaf.entries.len() && leaf.entries[pos].0 == key {
                leaf.entries[pos].1 = value.to_vec();
                if let Some(right) = try_split_leaf(pager, page, &mut leaf)? {
                    return Ok(Some(right));
                }
                write_node(pager, page, &Node::Leaf(leaf))?;
                return Ok(None);
            }
            leaf.entries.insert(pos, (key.to_vec(), value.to_vec()));
            if let Some(right) = try_split_leaf(pager, page, &mut leaf)? {
                return Ok(Some(right));
            }
            write_node(pager, page, &Node::Leaf(leaf))?;
            Ok(None)
        }
        Node::Internal(mut node) => {
            let child = node_child(&node, key);
            if let Some((sep, right_page)) = insert_rec(pager, child, key, value)? {
                let pos = node
                    .keys
                    .partition_point(|k| k.as_slice() <= sep.as_slice());
                node.keys.insert(pos, sep);
                node.children.insert(pos + 1, right_page);
                if let Some((up_sep, up_right)) = try_split_internal(pager, page, &node)? {
                    return Ok(Some((up_sep, up_right)));
                }
                write_node(pager, page, &Node::Internal(node))?;
            }
            Ok(None)
        }
    }
}

fn node_child(node: &Internal, key: &[u8]) -> u32 {
    let idx = node.keys.partition_point(|k| k.as_slice() <= key);
    node.children[idx]
}

/// If the leaf no longer fits a page, split it in half by entry count,
/// write both halves, and return the separator + right page id.
fn try_split_leaf(
    pager: &mut Pager,
    page: u32,
    leaf: &mut Leaf,
) -> DbResult<Option<(Vec<u8>, u32)>> {
    if Node::Leaf(leaf.clone()).serialize().is_ok() {
        return Ok(None);
    }
    let half = leaf.entries.len() / 2 + 1;
    if half >= leaf.entries.len() {
        return Err(DbError::RowTooLarge);
    }
    let right_entries = leaf.entries.split_off(half);
    let sep = right_entries[0].0.clone();
    let new_page = pager.alloc_page()?;
    let old_next = leaf.next;
    leaf.next = new_page;
    let right = Leaf {
        entries: right_entries,
        next: old_next,
    };
    write_node(pager, page, &Node::Leaf(leaf.clone()))?;
    write_node(pager, new_page, &Node::Leaf(right))?;
    Ok(Some((sep, new_page)))
}

fn try_split_internal(
    pager: &mut Pager,
    page: u32,
    node: &Internal,
) -> DbResult<Option<(Vec<u8>, u32)>> {
    let fits = Node::Internal(node.clone()).serialize().is_ok();
    if fits {
        return Ok(None);
    }
    let mid = node.keys.len() / 2;
    let up_sep = node.keys[mid].clone();
    let left = Internal {
        children: node.children[..=mid].to_vec(),
        keys: node.keys[..mid].to_vec(),
    };
    let right = Internal {
        children: node.children[mid + 1..].to_vec(),
        keys: node.keys[mid + 1..].to_vec(),
    };
    let new_page = pager.alloc_page()?;
    write_node(pager, page, &Node::Internal(left))?;
    write_node(pager, new_page, &Node::Internal(right))?;
    Ok(Some((up_sep, new_page)))
}

pub fn search(pager: &mut Pager, root: u32, key: &[u8]) -> DbResult<Option<Vec<u8>>> {
    let mut page = root;
    loop {
        let node = read_node(pager, page)?;
        match node {
            Node::Leaf(leaf) => {
                let pos = leaf.entries.partition_point(|(k, _)| k.as_slice() < key);
                return Ok(if pos < leaf.entries.len() && leaf.entries[pos].0 == key {
                    Some(leaf.entries[pos].1.clone())
                } else {
                    None
                });
            }
            Node::Internal(internal) => {
                page = node_child(&internal, key);
            }
        }
    }
}

/// Remove the entry for `key` if present. Lazy: no rebalancing.
pub fn delete(pager: &mut Pager, root: u32, key: &[u8]) -> DbResult<()> {
    let mut page = root;
    loop {
        let node = read_node(pager, page)?;
        match node {
            Node::Leaf(mut leaf) => {
                let pos = leaf.entries.partition_point(|(k, _)| k.as_slice() < key);
                if pos < leaf.entries.len() && leaf.entries[pos].0 == key {
                    leaf.entries.remove(pos);
                    write_node(pager, page, &Node::Leaf(leaf))?;
                }
                return Ok(());
            }
            Node::Internal(internal) => {
                page = node_child(&internal, key);
            }
        }
    }
}

/// Collect every (key, value) pair with key >= start, in key order.
pub fn scan(
    pager: &mut Pager,
    root: u32,
    start: Option<&[u8]>,
) -> DbResult<Vec<(Vec<u8>, Vec<u8>)>> {
    scan_until(pager, root, start, None)
}

/// Collect (key, value) pairs in key order from `start` up to (exclusive)
/// `stop`. `None` bounds mean "beginning of tree" / "end of tree". Used by
/// range scans over secondary indexes where the caller derives byte bounds
/// from the delimited key encoding.
pub fn scan_until(
    pager: &mut Pager,
    root: u32,
    start: Option<&[u8]>,
    stop_exclusive: Option<&[u8]>,
) -> DbResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    let mut page = match start {
        Some(k) => {
            let mut p = root;
            loop {
                let node = read_node(pager, p)?;
                match node {
                    Node::Leaf(_) => break p,
                    Node::Internal(internal) => p = node_child(&internal, k),
                }
            }
        }
        None => {
            let mut p = root;
            loop {
                let node = read_node(pager, p)?;
                match node {
                    Node::Leaf(_) => break p,
                    Node::Internal(internal) => p = internal.children[0],
                }
            }
        }
    };
    loop {
        let node = read_node(pager, page)?;
        let leaf = match node {
            Node::Leaf(l) => l,
            Node::Internal(_) => {
                return Err(DbError::Corrupt("leaf chain hit internal node".into()))
            }
        };
        for (k, v) in &leaf.entries {
            if let Some(s) = start {
                if k.as_slice() < s {
                    continue;
                }
            }
            if let Some(e) = stop_exclusive {
                if k.as_slice() >= e {
                    return Ok(out);
                }
            }
            out.push((k.clone(), v.clone()));
        }
        if leaf.next == 0 {
            break;
        }
        page = leaf.next;
    }
    Ok(out)
}

pub fn drop_tree(pager: &mut Pager, root: u32) -> DbResult<()> {
    let node = read_node(pager, root)?;
    if let Node::Internal(internal) = &node {
        for child in &internal.children {
            drop_tree(pager, *child)?;
        }
    }
    pager.free_page(root)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key_of(i: u64) -> Vec<u8> {
        let mut k = Vec::new();
        k.push(1u8);
        k.extend_from_slice(&((i as i64) ^ i64::MIN).to_be_bytes());
        k
    }

    fn value_of(i: u64) -> Vec<u8> {
        i.to_le_bytes().to_vec()
    }

    #[test]
    fn insert_search_scan_many_keys() {
        let dir = std::env::temp_dir().join(format!("mushfiq-btree-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.db");
        let _ = std::fs::remove_file(&path);
        let mut pager = Pager::open(&path).unwrap();
        let mut root = create_empty_root(&mut pager).unwrap();

        for i in 0..2000u64 {
            root = insert(&mut pager, root, &key_of(i), &value_of(i)).unwrap();
        }
        for i in 0..2000u64 {
            let got = search(&mut pager, root, &key_of(i)).unwrap().unwrap();
            assert_eq!(&got[..8], &i.to_le_bytes());
        }
        let all = scan(&mut pager, root, None).unwrap();
        assert_eq!(all.len(), 2000);
        let mut prev: Vec<u8> = Vec::new();
        for (k, _) in &all {
            assert!(k.as_slice() > prev.as_slice(), "keys must be sorted");
            prev = k.clone();
        }
        let some = scan(&mut pager, root, Some(&key_of(1990))).unwrap();
        assert_eq!(some.len(), 10);
        assert_eq!(&some[0].1[..8], &1990u64.to_le_bytes());

        for i in (0..2000u64).step_by(3) {
            delete(&mut pager, root, &key_of(i)).unwrap();
        }
        for i in 0..2000u64 {
            let got = search(&mut pager, root, &key_of(i)).unwrap();
            assert_eq!(got.is_some(), i % 3 != 0);
        }
        let rest = scan(&mut pager, root, None).unwrap();
        assert_eq!(rest.len(), 2000 - 667);

        // Re-open from disk to prove durability of page contents.
        pager.flush_all().unwrap();
        drop(pager);
        let mut pager = Pager::open(&path).unwrap();
        let got = search(&mut pager, root, &key_of(1999)).unwrap().unwrap();
        assert_eq!(&got[..8], &1999u64.to_le_bytes());
        std::fs::remove_dir_all(&dir).ok();
    }
}
