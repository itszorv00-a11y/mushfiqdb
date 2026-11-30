//! The database engine: ties together pager, B+tree, WAL, catalog, and
//! MVCC transactions behind one public `exec(sql)` API.
//!
//! Concurrency model: commits are serialized under the engine mutex and
//! use first-committer-wins conflict detection; readers work on snapshots.
//! Uncommitted writes stay in the transaction buffer, so pages only ever
//! contain committed data.

use crate::btree;
use crate::catalog::{Catalog, TableMeta};
use crate::exec::{Plan, ExprAst};
use crate::mvcc::{self, Tx, Version, WriteOp};
use crate::pager::Pager;
use crate::sql::{parse_statements, Stmt};
use crate::types::{decode_row, encode_row, DbError, DbResult, Type, Value};
use crate::wal::{
    self, Wal, REC_COMMIT, REC_DELETE, REC_INSERT,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const CHECKPOINT_EVERY: usize = 2048;

#[derive(Debug)]
pub struct QueryResult {
    pub headers: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub rows_affected: u64,
}

impl QueryResult {
    fn status(msg: &str) -> QueryResult {
        QueryResult {
            headers: vec!["status".into()],
            rows: vec![vec![Value::Text(msg.to_string())]],
            rows_affected: 0,
        }
    }

    fn affected(n: u64) -> QueryResult {
        QueryResult {
            headers: vec!["rows_affected".into()],
            rows: vec![vec![Value::Int(n as i64)]],
            rows_affected: n,
        }
    }
}

pub struct Inner {
    pub dir: PathBuf,
    pub pager: Pager,
    pub cat: Catalog,
    pub wal: Wal,
    pub tx: Option<Tx>,
    pub explicit_tx: bool,
    pub next_tx_id: u64,
    pub since_checkpoint: usize,
}

pub struct Database {
    inner: Mutex<Inner>,
}

impl Database {
    pub fn open(dir: &Path) -> DbResult<Database> {
        std::fs::create_dir_all(dir)?;
        let mut pager = Pager::open(&dir.join("data.db"))?;
        let mut cat = Catalog::load(dir)?;
        let mut wal = Wal::open(&dir.join("wal.log"))?;

        // Recovery: replay every committed transaction in the log that is
        // newer than the last checkpoint timestamp. Replay is idempotent.
        // A root page can exist only in the lost page cache if the process
        // died after a split; clamp and let the WAL replay rebuild it.
        for t in cat.tables.iter_mut() {
            if t.root >= pager.num_pages {
                t.root = 0;
            }
        }
        for i in 0..cat.tables.len() {
            if cat.tables[i].root == 0 {
                cat.tables[i].root = btree::create_empty_root(&mut pager)?;
            }
        }

        let records = wal.scan()?;
        let mut pending: HashMap<u64, Vec<wal::WalRecord>> = HashMap::new();
        for rec in records {
            match rec.kind {
                wal::REC_BEGIN => {}
                wal::REC_COMMIT => {
                    let mut r = crate::bytesio::Reader::new(&rec.data);
                    let commit_ts = r.u64()?;
                    if commit_ts > cat.last_commit_ts {
                        if let Some(ops) = pending.remove(&rec.tx) {
                        for op in ops {
                                replay(&mut pager, &mut cat, op, commit_ts)?;
                            }
                        }
                        cat.last_commit_ts = commit_ts;
                    }
                }
                _ => {
                    pending.entry(rec.tx).or_default().push(rec);
                }
            }
        }
        pager.flush_all()?;
        cat.save(dir)?;
        wal.checkpoint(cat.last_commit_ts)?;

        Ok(Database {
            inner: Mutex::new(Inner {
                dir: dir.to_path_buf(),
                pager,
                cat,
                wal,
                tx: None,
                explicit_tx: false,
                next_tx_id: 1,
                since_checkpoint: 0,
            }),
        })
    }

    pub fn exec(&self, sql: &str) -> DbResult<QueryResult> {
        let stmts = parse_statements(sql)?;
        let mut inner = self.inner.lock().map_err(|_| DbError::Exec("lock poisoned".into()))?;
        let mut last = QueryResult::status("OK");
        for stmt in stmts {
            last = Self::exec_stmt(&mut inner, stmt)?;
        }
        Ok(last)
    }

    pub fn checkpoint(&self) -> DbResult<()> {
        let mut inner = self.inner.lock().map_err(|_| DbError::Exec("lock poisoned".into()))?;
        if inner.tx.is_some() {
            return Err(DbError::Exec("cannot checkpoint inside a transaction".into()));
        }
        inner.checkpoint()
    }

    fn exec_stmt(inner: &mut Inner, stmt: Stmt) -> DbResult<QueryResult> {
        match stmt {
            Stmt::Begin => {
                if inner.tx.is_some() {
                    return Err(DbError::Exec("transaction already active".into()));
                }
                let id = inner.next_tx_id;
                inner.next_tx_id += 1;
                inner.tx = Some(Tx::new(id, inner.cat.last_commit_ts));
                inner.explicit_tx = true;
                Ok(QueryResult::status("BEGIN"))
            }
            Stmt::Commit => {
                let tx = inner
                    .tx
                    .take()
                    .ok_or_else(|| DbError::Exec("no active transaction".into()))?;
                inner.explicit_tx = false;
                inner.commit_tx(tx)?;
                Ok(QueryResult::status("COMMIT"))
            }
            Stmt::Rollback => {
                inner
                    .tx
                    .take()
                    .ok_or_else(|| DbError::Exec("no active transaction".into()))?;
                inner.explicit_tx = false;
                Ok(QueryResult::status("ROLLBACK"))
            }
            Stmt::CreateTable { name, cols, if_not_exists } => {
                create_table(inner, name, cols, if_not_exists)
            }
            Stmt::DropTable { name } => drop_table(inner, name),
            Stmt::ShowTables => show_tables(inner),
            Stmt::Insert { table, values } => exec_insert(inner, &table, values),
            Stmt::Select { table, columns, star, selection, order, limit } => {
                exec_select(inner, &table, columns, star, selection, order, limit)
            }
            Stmt::Update { table, sets, selection } => exec_update(inner, &table, sets, selection),
            Stmt::Delete { table, selection } => exec_delete(inner, &table, selection),
        }
    }
}

fn table_idx(inner: &Inner, name: &str) -> DbResult<usize> {
    inner
        .cat
        .tables
        .iter()
        .position(|t| t.name.eq_ignore_ascii_case(name))
        .ok_or_else(|| DbError::Bind(format!("no such table '{}'", name)))
}

fn create_table(
    inner: &mut Inner,
    name: String,
    cols: Vec<crate::sql::ColDef>,
    if_not_exists: bool,
) -> DbResult<QueryResult> {
    if inner.cat.table(&name).is_some() {
        if if_not_exists {
            return Ok(QueryResult::status("EXISTS"));
        }
        return Err(DbError::Bind(format!("table '{}' already exists", name)));
    }
    if inner
        .cat
        .tables
        .iter()
        .any(|t| t.name.eq_ignore_ascii_case(&name))
    {
        return Err(DbError::Bind(format!("table '{}' already exists", name)));
    }
    let pk_count = cols.iter().filter(|c| c.primary).count();
    if pk_count != 1 {
        return Err(DbError::Bind(
            "table must declare exactly one INTEGER or TEXT PRIMARY KEY column".into(),
        ));
    }
    let root = btree::create_empty_root(&mut inner.pager)?;
    let meta = TableMeta {
        id: inner.cat.next_table_id,
        name,
        root,
        columns: cols
            .into_iter()
            .map(|c| crate::catalog::Column {
                name: c.name,
                ty: c.ty,
                primary: c.primary,
            })
            .collect(),
    };
    inner.cat.next_table_id += 1;
    inner.cat.tables.push(meta);
    inner.checkpoint()?;
    Ok(QueryResult::status("OK"))
}

fn drop_table(inner: &mut Inner, name: String) -> DbResult<QueryResult> {
    let idx = table_idx(inner, &name)?;
    let meta = inner.cat.tables[idx].clone();
    btree::drop_tree(&mut inner.pager, meta.root)?;
    inner.cat.tables.remove(idx);
    inner.checkpoint()?;
    if let Some(tx) = inner.tx.as_mut() {
        tx.writes.remove(&meta.id);
        tx.order.retain(|(tid, _)| *tid != meta.id);
    }
    Ok(QueryResult::status("OK"))
}

fn show_tables(inner: &Inner) -> DbResult<QueryResult> {
    Ok(QueryResult {
        headers: vec!["name".into()],
        rows: inner
            .cat
            .tables
            .iter()
            .map(|t| vec![Value::Text(t.name.clone())])
            .collect(),
        rows_affected: 0,
    })
}

fn coerce(v: Value, ty: Type) -> DbResult<Value> {
    if matches!(v, Value::Null) {
        return Ok(Value::Null);
    }
    let fits = matches!(
        (&v, ty),
        (Value::Int(_), Type::Int)
            | (Value::Float(_), Type::Float)
            | (Value::Text(_), Type::Text)
            | (Value::Bool(_), Type::Bool)
    );
    if fits {
        return Ok(v);
    }
    if matches!(v, Value::Int(_)) && ty == Type::Float {
        return Ok(Value::Float(v.as_f64()));
    }
    Err(DbError::Bind(format!(
        "cannot store {} value into {} column",
        v.type_name(),
        ty.name()
    )))
}

fn exec_insert(
    inner: &mut Inner,
    table: &str,
    values: Vec<Vec<Value>>,
) -> DbResult<QueryResult> {
    let tidx = table_idx(inner, table)?;
    let meta = inner.cat.tables[tidx].clone();
    let pk = meta
        .pk_index()
        .ok_or_else(|| DbError::Bind("table has no primary key".into()))?;

    let explicit = inner.tx.is_some();
    let mut tx = match inner.tx.take() {
        Some(t) => t,
        None => {
            let id = inner.next_tx_id;
            inner.next_tx_id += 1;
            Tx::new(id, inner.cat.last_commit_ts)
        }
    };

    for vals in &values {
        if vals.len() != meta.columns.len() {
            inner.tx = Some(tx);
            return Err(DbError::Bind(format!(
                "expected {} values, got {}",
                meta.columns.len(),
                vals.len()
            )));
        }
        let mut row = Vec::with_capacity(vals.len());
        for (i, v) in vals.iter().enumerate() {
            row.push(coerce(v.clone(), meta.columns[i].ty)?);
        }
        if matches!(row[pk], Value::Null) {
            inner.tx = Some(tx);
            return Err(DbError::Bind("primary key cannot be NULL".into()));
        }
        let key = row[pk].encode_key()?;

        let exists = read_committed_row(inner, tidx, &key, tx.begin_ts)?.is_some()
            || matches!(
                tx.read_own_write(meta.id, &key),
                Some(WriteOp::Put(_))
            );
        if exists {
            if explicit {
                inner.tx = Some(tx);
            }
            return Err(DbError::Exec(format!(
                "duplicate key {} in table '{}'",
                match &row[pk] {
                    Value::Int(i) => i.to_string(),
                    Value::Text(s) => s.clone(),
                    _ => "?".into(),
                },
                meta.name
            )));
        }
        tx.write(meta.id, key, WriteOp::Put(row));
    }

    if explicit {
        inner.tx = Some(tx);
        Ok(QueryResult::affected(values.len() as u64))
    } else {
        inner.commit_tx(tx)?;
        Ok(QueryResult::affected(values.len() as u64))
    }
}

fn read_committed_row(
    inner: &mut Inner,
    tidx: usize,
    key: &[u8],
    snapshot: u64,
) -> DbResult<Option<Vec<Value>>> {
    let meta = inner.cat.tables[tidx].clone();
    match btree::search(&mut inner.pager, meta.root, key)? {
        Some(raw) => {
            let versions = mvcc::decode_versions(&raw)?;
            Ok(match mvcc::visible_version(&versions, snapshot) {
                Some(v) if !v.tombstone => Some(decode_row(&v.payload)?),
                _ => None,
            })
        }
        None => Ok(None),
    }
}

fn build_scan_plan(
    inner: &Inner,
    tidx: usize,
    selection: &Option<ExprAst>,
) -> DbResult<Plan> {
    let meta = &inner.cat.tables[tidx];
    let base = match selection {
        Some(e) => match e.as_pk_lookup(meta) {
            Some(key) => Plan::IndexScan { table: tidx, key },
            None => Plan::Filter {
                src: Box::new(Plan::SeqScan { table: tidx }),
                expr: e.bind(meta)?,
            },
        },
        None => Plan::SeqScan { table: tidx },
    };
    Ok(base)
}

fn exec_select(
    inner: &mut Inner,
    table: &str,
    columns: Vec<String>,
    star: bool,
    selection: Option<ExprAst>,
    order: Option<(String, bool)>,
    limit: Option<u64>,
) -> DbResult<QueryResult> {
    let tidx = table_idx(inner, table)?;
    let snapshot = inner
        .tx
        .as_ref()
        .map(|t| t.begin_ts)
        .unwrap_or(inner.cat.last_commit_ts);
    let tx = inner.tx.as_ref();
    let mut plan = build_scan_plan(inner, tidx, &selection)?;
    let meta = inner.cat.tables[tidx].clone();

    if !star {
        let mut exprs = Vec::new();
        for c in &columns {
            let idx = meta.col_index(c).ok_or_else(|| {
                DbError::Bind(format!("no such column '{}' in table '{}'", c, meta.name))
            })?;
            exprs.push(crate::exec::Expr::Col(idx));
        }
        plan = Plan::Project {
            src: Box::new(plan),
            exprs,
        };
    }
    if let Some((col, asc)) = &order {
        let idx = meta.col_index(col).ok_or_else(|| {
            DbError::Bind(format!("no such column '{}' in table '{}'", col, meta.name))
        })?;
        plan = Plan::Sort {
            src: Box::new(plan),
            col: idx,
            desc: !asc,
        };
    }
    if let Some(n) = limit {
        plan = Plan::Limit { src: Box::new(plan), n };
    }

    let rows = crate::exec::run_plan(
        &mut inner.pager,
        &inner.cat.tables,
        tx,
        snapshot,
        &plan,
    )?;
    let headers = if star {
        meta.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        columns
    };
    Ok(QueryResult {
        headers,
        rows,
        rows_affected: 0,
    })
}

fn exec_update(
    inner: &mut Inner,
    table: &str,
    sets: Vec<(String, ExprAst)>,
    selection: Option<ExprAst>,
) -> DbResult<QueryResult> {
    let tidx = table_idx(inner, table)?;
    let meta = inner.cat.tables[tidx].clone();
    let pk = meta
        .pk_index()
        .ok_or_else(|| DbError::Bind("table has no primary key".into()))?;
    let mut bound_sets = Vec::with_capacity(sets.len());
    for (col, e) in &sets {
        if meta.col_index(col) == Some(pk) {
            return Err(DbError::Bind("cannot update the primary key".into()));
        }
        let idx = meta.col_index(col).ok_or_else(|| {
            DbError::Bind(format!("no such column '{}' in table '{}'", col, meta.name))
        })?;
        bound_sets.push((idx, e.bind(&meta)?));
    }

    let plan = build_scan_plan(inner, tidx, &selection)?;
    let snapshot = inner
        .tx
        .as_ref()
        .map(|t| t.begin_ts)
        .unwrap_or(inner.cat.last_commit_ts);
    let tx_ref = inner.tx.as_ref();
    let rows = crate::exec::run_plan(
        &mut inner.pager,
        &inner.cat.tables,
        tx_ref,
        snapshot,
        &plan,
    )?;

    let explicit = inner.tx.is_some();
    let mut tx = match inner.tx.take() {
        Some(t) => t,
        None => {
            let id = inner.next_tx_id;
            inner.next_tx_id += 1;
            Tx::new(id, inner.cat.last_commit_ts)
        }
    };
    for old_row in rows {
        let mut new_row = old_row.clone();
        for (idx, e) in &bound_sets {
            let v = crate::exec::eval(e, &old_row)?;
            new_row[*idx] = coerce(v, meta.columns[*idx].ty)?;
        }
        let key = old_row[pk].encode_key()?;
        tx.write(meta.id, key, WriteOp::Put(new_row));
    }
    let n = tx.order.len() as u64;
    if explicit {
        inner.tx = Some(tx);
    } else {
        inner.commit_tx(tx)?;
    }
    Ok(QueryResult::affected(n))
}

fn exec_delete(
    inner: &mut Inner,
    table: &str,
    selection: Option<ExprAst>,
) -> DbResult<QueryResult> {
    let tidx = table_idx(inner, table)?;
    let meta = inner.cat.tables[tidx].clone();
    let pk = meta
        .pk_index()
        .ok_or_else(|| DbError::Bind("table has no primary key".into()))?;

    let plan = build_scan_plan(inner, tidx, &selection)?;
    let snapshot = inner
        .tx
        .as_ref()
        .map(|t| t.begin_ts)
        .unwrap_or(inner.cat.last_commit_ts);
    let tx_ref = inner.tx.as_ref();
    let rows = crate::exec::run_plan(
        &mut inner.pager,
        &inner.cat.tables,
        tx_ref,
        snapshot,
        &plan,
    )?;

    let explicit = inner.tx.is_some();
    let mut tx = match inner.tx.take() {
        Some(t) => t,
        None => {
            let id = inner.next_tx_id;
            inner.next_tx_id += 1;
            Tx::new(id, inner.cat.last_commit_ts)
        }
    };
    for row in rows {
        let key = row[pk].encode_key()?;
        tx.write(meta.id, key, WriteOp::Del);
    }
    let n = tx.order.len() as u64;
    if explicit {
        inner.tx = Some(tx);
    } else {
        inner.commit_tx(tx)?;
    }
    Ok(QueryResult::affected(n))
}

fn replay(
    pager: &mut Pager,
    cat: &mut Catalog,
    rec: wal::WalRecord,
    commit_ts: u64,
) -> DbResult<()> {
    match rec.kind {
        REC_INSERT => {
            let (table_id, key, row) = wal::parse_insert_data(&rec.data)?;
            apply_put(pager, cat, table_id, &key, commit_ts, &row, commit_ts)
        }
        REC_DELETE => {
            let (table_id, key) = wal::parse_delete_data(&rec.data)?;
            apply_del(pager, cat, table_id, &key, commit_ts, commit_ts)
        }
        _ => Ok(()),
    }
}

pub fn apply_put(
    pager: &mut Pager,
    cat: &mut Catalog,
    table_id: u32,
    key: &[u8],
    commit_ts: u64,
    row_payload: &[u8],
    snapshot_floor: u64,
) -> DbResult<()> {
    let tidx = match cat.tables.iter().position(|t| t.id == table_id) {
        Some(i) => i,
        None => return Ok(()),
    };
    let root = cat.tables[tidx].root;
    let mut versions = match btree::search(pager, root, key)? {
        Some(raw) => mvcc::decode_versions(&raw)?,
        None => Vec::new(),
    };
    mvcc::apply_version(
        &mut versions,
        Version {
            commit_ts,
            tombstone: false,
            payload: row_payload.to_vec(),
        },
        snapshot_floor,
    );
    let new_root = btree::insert(pager, root, key, &mvcc::encode_versions(&versions))?;
    cat.tables[tidx].root = new_root;
    Ok(())
}

pub fn apply_del(
    pager: &mut Pager,
    cat: &mut Catalog,
    table_id: u32,
    key: &[u8],
    commit_ts: u64,
    snapshot_floor: u64,
) -> DbResult<()> {
    let tidx = match cat.tables.iter().position(|t| t.id == table_id) {
        Some(i) => i,
        None => return Ok(()),
    };
    let root = cat.tables[tidx].root;
    let mut versions = match btree::search(pager, root, key)? {
        Some(raw) => mvcc::decode_versions(&raw)?,
        None => Vec::new(),
    };
    mvcc::apply_version(
        &mut versions,
        Version {
            commit_ts,
            tombstone: true,
            payload: Vec::new(),
        },
        snapshot_floor,
    );
    let new_root = btree::insert(pager, root, key, &mvcc::encode_versions(&versions))?;
    cat.tables[tidx].root = new_root;
    Ok(())
}

impl Inner {
    pub fn checkpoint(&mut self) -> DbResult<()> {
        self.pager.flush_all()?;
        self.cat.save(&self.dir)?;
        self.wal.checkpoint(self.cat.last_commit_ts)?;
        self.since_checkpoint = 0;
        Ok(())
    }

    pub fn commit_tx(&mut self, tx: Tx) -> DbResult<u64> {
        if tx.is_empty() {
            return Ok(self.cat.last_commit_ts);
        }
        // First-committer-wins: reject if any key in the write set gained a
        // committed version after this transaction began.
        for (tid, key) in &tx.order {
            let tidx = match self.cat.tables.iter().position(|t| t.id == *tid) {
                Some(i) => i,
                None => continue,
            };
            let root = self.cat.tables[tidx].root;
            if let Some(raw) = btree::search(&mut self.pager, root, key)? {
                let versions = mvcc::decode_versions(&raw)?;
                if let Some(newest) = versions.first() {
                    if newest.commit_ts > tx.begin_ts {
                        return Err(DbError::WriteConflict);
                    }
                }
            }
        }

        let commit_ts = self.cat.last_commit_ts + 1;
        let floor = self.cat.last_commit_ts;
        for (tid, key) in &tx.order {
            let op = tx
                .writes
                .get(tid)
                .and_then(|m| m.get(key))
                .expect("write set entry");
            match op {
                WriteOp::Put(row) => {
                    let payload = encode_row(row);
                    self.wal.append(
                        tx.id,
                        REC_INSERT,
                        &wal::Wal::append_insert_data(*tid, key, &payload),
                    )?;
                    apply_put(
                        &mut self.pager,
                        &mut self.cat,
                        *tid,
                        key,
                        commit_ts,
                        &payload,
                        floor,
                    )?;
                }
                WriteOp::Del => {
                    self.wal.append(
                        tx.id,
                        REC_DELETE,
                        &wal::Wal::append_delete_data(*tid, key),
                    )?;
                    apply_del(&mut self.pager, &mut self.cat, *tid, key, commit_ts, floor)?;
                }
            }
        }
        let mut d = Vec::new();
        crate::bytesio::put_u64(&mut d, commit_ts);
        self.wal.append_and_flush(tx.id, REC_COMMIT, &d)?;
        self.cat.last_commit_ts = commit_ts;
        self.since_checkpoint += tx.order.len() + 1;
        if self.since_checkpoint >= CHECKPOINT_EVERY {
            self.checkpoint()?;
        }
        Ok(commit_ts)
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.inner.lock() {
            if inner.tx.is_none() {
                let _ = inner.checkpoint();
            }
        }
    }
}
