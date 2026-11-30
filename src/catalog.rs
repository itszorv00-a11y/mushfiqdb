//! Persistent catalog: table metadata (columns, types, root page) stored in
//! a small line-based text file next to the data file.

use crate::types::{DbError, DbResult, Type};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub ty: Type,
    pub primary: bool,
}

#[derive(Debug, Clone)]
pub struct IndexMeta {
    pub name: String,
    pub column: String,
    pub root: u32,
}

#[derive(Debug, Clone)]
pub struct TableMeta {
    pub id: u32,
    pub name: String,
    pub root: u32,
    pub columns: Vec<Column>,
    pub indexes: Vec<IndexMeta>,
}

impl TableMeta {
    pub fn pk_index(&self) -> Option<usize> {
        self.columns.iter().position(|c| c.primary)
    }

    pub fn col_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
    }

    pub fn index_by_name(&self, name: &str) -> Option<usize> {
        self.indexes
            .iter()
            .position(|i| i.name.eq_ignore_ascii_case(name))
    }
}

#[derive(Debug, Default)]
pub struct Catalog {
    pub tables: Vec<TableMeta>,
    pub next_table_id: u32,
    pub last_commit_ts: u64,
}

impl Catalog {
    pub fn table(&self, name: &str) -> Option<&TableMeta> {
        self.tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(name))
    }

    pub fn table_by_id(&self, id: u32) -> Option<&TableMeta> {
        self.tables.iter().find(|t| t.id == id)
    }

    fn file_path(dir: &Path) -> PathBuf {
        dir.join("catalog.txt")
    }

    pub fn load(dir: &Path) -> DbResult<Catalog> {
        let path = Self::file_path(dir);
        let mut cat = Catalog {
            tables: Vec::new(),
            next_table_id: 1,
            last_commit_ts: 0,
        };
        if !path.exists() {
            return Ok(cat);
        }
        let text = fs::read_to_string(&path)?;
        let mut current: Option<TableMeta> = None;
        for line in text.lines() {
            let parts: Vec<&str> = line.split_whitespace().collect();
            match parts.as_slice() {
                ["last_commit_ts", ts] => {
                    cat.last_commit_ts = ts
                        .parse()
                        .map_err(|_| DbError::Corrupt("bad last_commit_ts in catalog".into()))?;
                }
                ["next_table_id", id] => {
                    cat.next_table_id = id
                        .parse()
                        .map_err(|_| DbError::Corrupt("bad next_table_id".into()))?;
                }
                ["table", id, name, root, _ncols] => {
                    current = Some(TableMeta {
                        id: id
                            .parse()
                            .map_err(|_| DbError::Corrupt("bad table id".into()))?,
                        name: name.to_string(),
                        root: root
                            .parse()
                            .map_err(|_| DbError::Corrupt("bad root page".into()))?,
                        columns: Vec::new(),
                        indexes: Vec::new(),
                    });
                }
                ["col", name, ty, pk] => {
                    if let Some(t) = current.as_mut() {
                        t.columns.push(Column {
                            name: name.to_string(),
                            ty: Type::parse(ty).ok_or_else(|| {
                                DbError::Corrupt(format!("bad column type {}", ty))
                            })?,
                            primary: *pk == "1",
                        });
                    }
                }
                ["index", name, column, root] => {
                    if let Some(t) = current.as_mut() {
                        t.indexes.push(IndexMeta {
                            name: name.to_string(),
                            column: column.to_string(),
                            root: root
                                .parse()
                                .map_err(|_| DbError::Corrupt("bad index root".into()))?,
                        });
                    }
                }
                ["end"] => {
                    if let Some(t) = current.take() {
                        cat.next_table_id = cat.next_table_id.max(t.id + 1);
                        cat.tables.push(t);
                    }
                }
                [] => {}
                other => {
                    return Err(DbError::Corrupt(format!(
                        "bad catalog line: {:?}",
                        other.first().unwrap_or(&"")
                    )))
                }
            }
        }
        Ok(cat)
    }

    pub fn save(&self, dir: &Path) -> DbResult<()> {
        let mut out = String::new();
        out.push_str(&format!("last_commit_ts {}\n", self.last_commit_ts));
        out.push_str(&format!("next_table_id {}\n", self.next_table_id));
        for t in &self.tables {
            out.push_str(&format!(
                "table {} {} {} {}\n",
                t.id,
                t.name,
                t.root,
                t.columns.len()
            ));
            for c in &t.columns {
                out.push_str(&format!(
                    "col {} {} {}\n",
                    c.name,
                    c.ty.name(),
                    c.primary as u8
                ));
            }
            for i in &t.indexes {
                out.push_str(&format!("index {} {} {}\n", i.name, i.column, i.root));
            }
            out.push_str("end\n");
        }
        let tmp = Self::file_path(dir).with_extension("tmp");
        fs::write(&tmp, out)?;
        fs::rename(&tmp, Self::file_path(dir))?;
        Ok(())
    }
}
