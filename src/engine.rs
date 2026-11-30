//! The database engine: ties together pager, B+tree, WAL, catalog, and
//! MVCC transactions behind one public `exec(sql)` API.
//!
//! Concurrency model: commits are serialized under the engine mutex and
//! use first-committer-wins conflict detection; readers work on snapshots.
//! Uncommitted writes stay in the transaction buffer, so pages only ever
//! contain committed data.

use crate::btree;
use crate::catalog::{Catalog, TableMeta};
use crate::exec::{AggFunc, ExprAst, Plan, RangeBound, Schema};
use crate::mvcc::{self, Tx, Version, WriteOp};
use crate::pager::Pager;
use crate::sql::{parse_statements, FromClause, SelectItem, SelectStmt, Stmt};
use crate::types::{decode_row, encode_row, DbError, DbResult, Type, Value};
use crate::wal::{self, Wal, REC_COMMIT, REC_DELETE, REC_INSERT};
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
    pub sync: SyncMode,
}

/// Durability knob, mirroring SQLite's `PRAGMA synchronous`. FULL fsyncs the
/// WAL before every commit ack; NORMAL/OFF push bytes to the OS and only
/// fsync at checkpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    Off,
    Normal,
    Full,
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
                sync: SyncMode::Full,
            }),
        })
    }

    pub fn exec(&self, sql: &str) -> DbResult<QueryResult> {
        let stmts = parse_statements(sql)?;
        let mut inner = self
            .inner
            .lock()
            .map_err(|_| DbError::Exec("lock poisoned".into()))?;
        let mut last = QueryResult::status("OK");
        for stmt in stmts {
            last = Self::exec_stmt(&mut inner, stmt)?;
        }
        Ok(last)
    }

    pub fn checkpoint(&self) -> DbResult<()> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|_| DbError::Exec("lock poisoned".into()))?;
        if inner.tx.is_some() {
            return Err(DbError::Exec(
                "cannot checkpoint inside a transaction".into(),
            ));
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
            Stmt::CreateTable {
                name,
                cols,
                if_not_exists,
            } => create_table(inner, name, cols, if_not_exists),
            Stmt::DropTable { name } => drop_table(inner, name),
            Stmt::ShowTables => show_tables(inner),
            Stmt::Insert { table, values } => exec_insert(inner, &table, values),
            Stmt::Select(stmt) => exec_select(inner, stmt),
            Stmt::Update {
                table,
                sets,
                selection,
            } => exec_update(inner, &table, sets, selection),
            Stmt::Delete { table, selection } => exec_delete(inner, &table, selection),
            Stmt::Pragma { name, value } => exec_pragma(inner, &name, &value),
            Stmt::CreateIndex {
                name,
                table,
                column,
            } => create_index(inner, name, table, column),
            Stmt::DropIndex { name } => drop_index(inner, name),
            Stmt::ShowCommitTs => show_commit_ts(inner),
        }
    }
}

fn exec_pragma(inner: &mut Inner, name: &str, value: &str) -> DbResult<QueryResult> {
    if name.eq_ignore_ascii_case("synchronous") {
        inner.sync = match value.to_ascii_uppercase().as_str() {
            "0" | "OFF" => SyncMode::Off,
            "1" | "NORMAL" => SyncMode::Normal,
            "2" | "FULL" => SyncMode::Full,
            other => {
                return Err(DbError::Exec(format!(
                    "unknown synchronous mode '{}'",
                    other
                )))
            }
        };
        return Ok(QueryResult::status("OK"));
    }
    Err(DbError::Exec(format!("unsupported pragma '{}'", name)))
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
        indexes: Vec::new(),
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
    for i in &meta.indexes {
        btree::drop_tree(&mut inner.pager, i.root)?;
    }
    inner.cat.tables.remove(idx);
    inner.checkpoint()?;
    if let Some(tx) = inner.tx.as_mut() {
        tx.writes.remove(&meta.id);
        tx.order.retain(|(tid, _)| *tid != meta.id);
    }
    Ok(QueryResult::status("OK"))
}

fn create_index(
    inner: &mut Inner,
    name: String,
    table: String,
    column: String,
) -> DbResult<QueryResult> {
    let tidx = table_idx(inner, &table)?;
    for t in &inner.cat.tables {
        if t.index_by_name(&name).is_some() {
            return Err(DbError::Bind(format!("index '{}' already exists", name)));
        }
    }
    let icol = inner.cat.tables[tidx].col_index(&column).ok_or_else(|| {
        DbError::Bind(format!("no such column '{}' in table '{}'", column, table))
    })?;
    let ty = inner.cat.tables[tidx].columns[icol].ty;
    if !matches!(ty, crate::types::Type::Int | crate::types::Type::Text) {
        return Err(DbError::Bind(format!(
            "column '{}' cannot be indexed (only INT/TEXT)",
            column
        )));
    }

    let snapshot = inner.cat.last_commit_ts;
    let meta = inner.cat.tables[tidx].clone();
    let iroot = btree::create_empty_root(&mut inner.pager)?;
    let entries = btree::scan(&mut inner.pager, meta.root, None)?;
    for (k, raw) in entries {
        let versions = mvcc::decode_versions(&raw)?;
        if let Some(v) = mvcc::visible_version(&versions, snapshot) {
            if !v.tombstone {
                let row = decode_row(&v.payload)?;
                index_add(&mut inner.pager, iroot, &row[icol], &k)?;
            }
        }
    }
    inner.cat.tables[tidx]
        .indexes
        .push(crate::catalog::IndexMeta {
            name,
            column,
            root: iroot,
        });
    inner.checkpoint()?;
    Ok(QueryResult::status("OK"))
}

fn drop_index(inner: &mut Inner, name: String) -> DbResult<QueryResult> {
    for t in &mut inner.cat.tables {
        if let Some(ii) = t.index_by_name(&name) {
            let root = t.indexes[ii].root;
            btree::drop_tree(&mut inner.pager, root)?;
            t.indexes.remove(ii);
            inner.checkpoint()?;
            return Ok(QueryResult::status("OK"));
        }
    }
    Err(DbError::Bind(format!("no such index '{}'", name)))
}

fn show_commit_ts(inner: &Inner) -> DbResult<QueryResult> {
    Ok(QueryResult {
        headers: vec!["commit_ts".into()],
        rows: vec![vec![Value::Int(inner.cat.last_commit_ts as i64)]],
        rows_affected: 0,
    })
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

fn exec_insert(inner: &mut Inner, table: &str, values: Vec<Vec<Value>>) -> DbResult<QueryResult> {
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
            || matches!(tx.read_own_write(meta.id, &key), Some(WriteOp::Put(_)));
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

/// Build the base scan for one table: a `pk = literal` conjunct becomes an
/// index scan with the remaining conjuncts pushed down as a filter.
fn build_scan_plan(
    tidx: usize,
    meta: &TableMeta,
    schema: &Schema,
    selection: Option<&ExprAst>,
) -> DbResult<Plan> {
    let pk = meta
        .pk_index()
        .ok_or_else(|| DbError::Bind("table has no primary key".into()))?;
    Ok(match selection {
        Some(e) => {
            let mut conjuncts = ExprAst::conjuncts(e);
            let mut base = None;
            if let Some((pos, key)) = ExprAst::find_pk_eq_pos(&conjuncts, schema, pk) {
                conjuncts.remove(pos);
                base = Some(Plan::IndexScan { table: tidx, key });
            }
            if base.is_none() {
                for (ii, im) in meta.indexes.iter().enumerate() {
                    let Some(cpos) = meta.col_index(&im.column) else {
                        continue;
                    };
                    if let Some((pos, key)) = ExprAst::find_col_eq_pos(&conjuncts, schema, cpos) {
                        let ty = meta.columns[cpos].ty;
                        let Ok(coerced) = coerce(key.clone(), ty) else {
                            continue;
                        };
                        conjuncts.remove(pos);
                        base = Some(Plan::IndexProbe {
                            table: tidx,
                            index: ii,
                            key: coerced,
                        });
                        break;
                    }
                    if let Some((mut positions, lo, hi)) =
                        ExprAst::find_col_range(&conjuncts, schema, cpos)
                    {
                        let ty = meta.columns[cpos].ty;
                        let coerce_bound = |b: RangeBound| -> Option<RangeBound> {
                            coerce(b.val.clone(), ty)
                                .ok()
                                .map(|val| RangeBound { val, inc: b.inc })
                        };
                        let (lo, hi) = match (lo.map(coerce_bound), hi.map(coerce_bound)) {
                            (Some(lo), Some(hi)) => (lo, hi),
                            _ => continue,
                        };
                        if lo.is_none() && hi.is_none() {
                            continue;
                        }
                        positions.sort_unstable();
                        positions.dedup();
                        for &p in positions.iter().rev() {
                            conjuncts.remove(p);
                        }
                        base = Some(Plan::IndexRange {
                            table: tidx,
                            index: ii,
                            lo,
                            hi,
                        });
                        break;
                    }
                }
            }
            let base = base.unwrap_or(Plan::SeqScan { table: tidx });
            match ExprAst::and_all(conjuncts) {
                Some(rest) => Plan::Filter {
                    src: Box::new(base),
                    expr: rest.bind(schema)?,
                },
                None => base,
            }
        }
        None => Plan::SeqScan { table: tidx },
    })
}

struct FromSide {
    tidx: usize,
    schema: Schema,
}

fn resolve_from(inner: &Inner, from: &FromClause) -> DbResult<(FromSide, Option<FromSide>)> {
    let side = |name: &str, alias: &Option<String>| -> DbResult<FromSide> {
        let tidx = table_idx(inner, name)?;
        let schema = Schema::from_table(&inner.cat.tables[tidx], alias.as_deref());
        Ok(FromSide { tidx, schema })
    };
    match from {
        FromClause::Table { name, alias } => Ok((side(name, alias)?, None)),
        FromClause::Join { left, join } => {
            let l = match left.as_ref() {
                FromClause::Table { name, alias } => side(name, alias)?,
                FromClause::Join { .. } => {
                    return Err(DbError::Bind("only one JOIN is supported".into()))
                }
            };
            let r = side(&join.name, &join.alias)?;
            Ok((l, Some(r)))
        }
    }
}

fn bind_col(table: Option<&str>, name: &str) -> DbError {
    match table {
        Some(t) => DbError::Bind(format!("no such column '{}.{}'", t, name)),
        None => DbError::Bind(format!("no such column '{}' in query", name)),
    }
}

fn exec_select(inner: &mut Inner, stmt: SelectStmt) -> DbResult<QueryResult> {
    let snapshot = match stmt.as_of {
        Some(ts) => {
            if ts > inner.cat.last_commit_ts {
                return Err(DbError::Bind(format!(
                    "AS OF {} is in the future (last commit ts = {})",
                    ts, inner.cat.last_commit_ts
                )));
            }
            ts
        }
        None => inner
            .tx
            .as_ref()
            .map(|t| t.begin_ts)
            .unwrap_or(inner.cat.last_commit_ts),
    };
    // Time-travel reads see only committed history, not the tx write set.
    let tx = if stmt.as_of.is_some() {
        None
    } else {
        inner.tx.as_ref()
    };

    let (left, right) = resolve_from(inner, &stmt.from)?;
    let mut schema = left.schema.clone();
    let mut base = match &right {
        None => build_scan_plan(
            left.tidx,
            &inner.cat.tables[left.tidx],
            &schema,
            stmt.selection.as_ref(),
        )?,
        Some(r) => {
            schema = Schema::concat(&left.schema, &r.schema);
            let join = match &stmt.from {
                FromClause::Join { join, .. } => join,
                _ => unreachable!(),
            };
            let on = join.on.bind(&schema)?;
            let mut plan = Plan::Join {
                left: Box::new(Plan::SeqScan { table: left.tidx }),
                right: Box::new(Plan::SeqScan { table: r.tidx }),
                left_width: left.schema.len(),
                on,
            };
            if let Some(e) = &stmt.selection {
                plan = Plan::Filter {
                    src: Box::new(plan),
                    expr: e.bind(&schema)?,
                };
            }
            plan
        }
    };

    let mut has_agg = !stmt.group_by.is_empty() || stmt.having.is_some();
    for item in &stmt.items {
        if let SelectItem::Expr { expr, .. } = item {
            let mut aggs = Vec::new();
            ExprAst::collect_aggs(expr, &mut aggs);
            if !aggs.is_empty() {
                has_agg = true;
            }
        }
    }
    if has_agg {
        return exec_select_agg(
            &mut inner.pager,
            &inner.cat.tables,
            stmt,
            schema,
            base,
            tx,
            snapshot,
        );
    }
    if stmt.having.is_some() {
        return Err(DbError::Bind(
            "HAVING requires GROUP BY or aggregates".into(),
        ));
    }

    let mut headers = Vec::new();
    let mut project = false;
    let mut exprs = Vec::new();
    for item in &stmt.items {
        match item {
            SelectItem::Star => {
                for (t, n) in &schema.cols {
                    let dup = schema.cols.iter().filter(|(_, n2)| n2 == n).count() > 1;
                    headers.push(match (t, dup) {
                        (Some(t), true) => format!("{}.{}", t, n),
                        _ => n.clone(),
                    });
                }
            }
            SelectItem::Expr { expr, label } => {
                project = true;
                exprs.push(expr.bind(&schema)?);
                headers.push(
                    label
                        .clone()
                        .unwrap_or_else(|| crate::sql::expr_label(expr)),
                );
            }
        }
    }

    let mut keys = Vec::new();
    for (e, asc) in &stmt.order {
        let idx = match e {
            ExprAst::QCol { table, name } => schema
                .resolve(table.as_deref(), name)
                .ok_or_else(|| bind_col(table.as_deref(), name))?,
            _ => return Err(DbError::Bind("ORDER BY supports column names".into())),
        };
        keys.push((idx, !*asc));
    }
    if !keys.is_empty() {
        base = Plan::Sort {
            src: Box::new(base),
            keys,
        };
    }
    if project {
        base = Plan::Project {
            src: Box::new(base),
            exprs,
        };
    }
    if stmt.limit.is_some() || stmt.offset.is_some() {
        base = Plan::Limit {
            src: Box::new(base),
            n: stmt.limit.unwrap_or(u64::MAX),
            offset: stmt.offset.unwrap_or(0),
        };
    }

    let rows = crate::exec::run_plan(&mut inner.pager, &inner.cat.tables, tx, snapshot, &base)?;
    Ok(QueryResult {
        headers,
        rows,
        rows_affected: 0,
    })
}

/// Bind an expression against the output of an Aggregate node: column refs
/// must name a grouping column; aggregate calls resolve to their slot.
fn bind_over_output(
    e: &ExprAst,
    group_cols: &[(String, usize)],
    aggs: &[ExprAst],
) -> DbResult<crate::exec::Expr> {
    use crate::exec::Expr;
    Ok(match e {
        ExprAst::AggCall { func, arg } => {
            if !matches!(func, AggFunc::Count) && arg.is_none() {
                return Err(DbError::Bind(format!(
                    "{} requires an argument",
                    func.name()
                )));
            }
            let label = crate::sql::expr_label(e);
            let slot = aggs
                .iter()
                .position(|a| crate::sql::expr_label(a) == label)
                .ok_or_else(|| DbError::Bind(format!("unknown aggregate {}", label)))?;
            Expr::Col(group_cols.len() + slot)
        }
        ExprAst::QCol { name, .. } => {
            match group_cols
                .iter()
                .position(|(n, _)| name.eq_ignore_ascii_case(n))
            {
                Some(pos) => Expr::Col(pos),
                None => {
                    return Err(DbError::Bind(format!(
                        "column '{}' must appear in GROUP BY or be an aggregate",
                        name
                    )))
                }
            }
        }
        ExprAst::Lit(v) => Expr::Lit(v.clone()),
        ExprAst::Cmp { op, l, r } => Expr::Cmp {
            op: *op,
            l: Box::new(bind_over_output(l, group_cols, aggs)?),
            r: Box::new(bind_over_output(r, group_cols, aggs)?),
        },
        ExprAst::Arith { op, l, r } => Expr::Arith {
            op: *op,
            l: Box::new(bind_over_output(l, group_cols, aggs)?),
            r: Box::new(bind_over_output(r, group_cols, aggs)?),
        },
        ExprAst::And(l, r) => Expr::And(
            Box::new(bind_over_output(l, group_cols, aggs)?),
            Box::new(bind_over_output(r, group_cols, aggs)?),
        ),
        ExprAst::Or(l, r) => Expr::Or(
            Box::new(bind_over_output(l, group_cols, aggs)?),
            Box::new(bind_over_output(r, group_cols, aggs)?),
        ),
        ExprAst::Not(e2) => Expr::Not(Box::new(bind_over_output(e2, group_cols, aggs)?)),
        ExprAst::IsNull { e: e2, negated } => Expr::IsNull {
            e: Box::new(bind_over_output(e2, group_cols, aggs)?),
            negated: *negated,
        },
        ExprAst::Like {
            e: e2,
            pattern,
            negated,
        } => Expr::Like {
            e: Box::new(bind_over_output(e2, group_cols, aggs)?),
            pattern: pattern.clone(),
            negated: *negated,
        },
        ExprAst::Between {
            e: e2,
            lo,
            hi,
            negated,
        } => Expr::Between {
            e: Box::new(bind_over_output(e2, group_cols, aggs)?),
            lo: Box::new(bind_over_output(lo, group_cols, aggs)?),
            hi: Box::new(bind_over_output(hi, group_cols, aggs)?),
            negated: *negated,
        },
        ExprAst::InList {
            e: e2,
            vals,
            negated,
        } => Expr::InList {
            e: Box::new(bind_over_output(e2, group_cols, aggs)?),
            vals: vals.clone(),
            negated: *negated,
        },
    })
}

fn exec_select_agg(
    pager: &mut Pager,
    tables: &[TableMeta],
    stmt: SelectStmt,
    schema: Schema,
    base: Plan,
    tx: Option<&Tx>,
    snapshot: u64,
) -> DbResult<QueryResult> {
    let mut group_cols: Vec<(String, usize)> = Vec::new();
    for g in &stmt.group_by {
        let (table, name) = match g {
            ExprAst::QCol { table, name } => (table.as_deref(), name.clone()),
            _ => return Err(DbError::Bind("GROUP BY supports column names".into())),
        };
        let idx = schema
            .resolve(table, &name)
            .ok_or_else(|| bind_col(table, &name))?;
        if group_cols
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case(&name))
        {
            return Err(DbError::Bind(format!(
                "duplicate GROUP BY column '{}'",
                name
            )));
        }
        group_cols.push((name, idx));
    }

    let mut agg_asts: Vec<ExprAst> = Vec::new();
    for item in &stmt.items {
        if let SelectItem::Expr { expr, .. } = item {
            ExprAst::collect_aggs(expr, &mut agg_asts);
        }
    }
    if let Some(h) = &stmt.having {
        ExprAst::collect_aggs(h, &mut agg_asts);
    }
    let mut aggs = Vec::with_capacity(agg_asts.len());
    for a in &agg_asts {
        if let ExprAst::AggCall { func, arg } = a {
            if !matches!(func, AggFunc::Count) && arg.is_none() {
                return Err(DbError::Bind(format!(
                    "{} requires an argument",
                    func.name()
                )));
            }
            let bound = match arg {
                Some(e) => Some(e.bind(&schema)?),
                None => None,
            };
            aggs.push((*func, bound));
        }
    }

    let group_idx: Vec<usize> = group_cols.iter().map(|(_, i)| *i).collect();
    let mut plan = Plan::Aggregate {
        src: Box::new(base),
        group: group_idx,
        aggs,
    };
    if let Some(h) = &stmt.having {
        plan = Plan::Filter {
            src: Box::new(plan),
            expr: bind_over_output(h, &group_cols, &agg_asts)?,
        };
    }

    let out_name = |i: usize| -> String {
        if i < group_cols.len() {
            group_cols[i].0.clone()
        } else {
            crate::sql::expr_label(&agg_asts[i - group_cols.len()])
        }
    };
    let mut keys = Vec::new();
    for (e, asc) in &stmt.order {
        let name = match e {
            ExprAst::QCol { name, .. } => name,
            _ => return Err(DbError::Bind("ORDER BY supports column names".into())),
        };
        let mut idx = group_cols
            .iter()
            .position(|(n, _)| n.eq_ignore_ascii_case(name));
        if idx.is_none() {
            for (item_pos, item) in stmt.items.iter().enumerate() {
                if let SelectItem::Expr { expr, label } = item {
                    let lbl = label
                        .clone()
                        .unwrap_or_else(|| crate::sql::expr_label(expr));
                    if !lbl.eq_ignore_ascii_case(name) {
                        continue;
                    }
                    if let ExprAst::AggCall { .. } = expr {
                        let slot = agg_asts
                            .iter()
                            .position(|a| crate::sql::expr_label(a) == crate::sql::expr_label(expr))
                            .ok_or_else(|| bind_col(None, name))?;
                        idx = Some(group_cols.len() + slot);
                    } else {
                        idx = Some(item_pos.min(group_cols.len().saturating_sub(1)));
                    }
                    break;
                }
            }
        }
        if idx.is_none() {
            idx = (0..group_cols.len() + agg_asts.len())
                .find(|i| out_name(*i).eq_ignore_ascii_case(name));
        }
        let idx = idx.ok_or_else(|| bind_col(None, name))?;
        keys.push((idx, !*asc));
    }
    if !keys.is_empty() {
        plan = Plan::Sort {
            src: Box::new(plan),
            keys,
        };
    }

    let mut headers = Vec::new();
    let mut exprs = Vec::new();
    for item in &stmt.items {
        match item {
            SelectItem::Star => {
                return Err(DbError::Bind(
                    "SELECT * is not supported with GROUP BY or aggregates".into(),
                ));
            }
            SelectItem::Expr { expr, label } => {
                exprs.push(bind_over_output(expr, &group_cols, &agg_asts)?);
                headers.push(
                    label
                        .clone()
                        .unwrap_or_else(|| crate::sql::expr_label(expr)),
                );
            }
        }
    }
    plan = Plan::Project {
        src: Box::new(plan),
        exprs,
    };
    if stmt.limit.is_some() || stmt.offset.is_some() {
        plan = Plan::Limit {
            src: Box::new(plan),
            n: stmt.limit.unwrap_or(u64::MAX),
            offset: stmt.offset.unwrap_or(0),
        };
    }

    let rows = crate::exec::run_plan(pager, tables, tx, snapshot, &plan)?;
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
    let schema = Schema::from_table(&meta, None);
    let mut bound_sets = Vec::with_capacity(sets.len());
    for (col, e) in &sets {
        if meta.col_index(col) == Some(pk) {
            return Err(DbError::Bind("cannot update the primary key".into()));
        }
        let idx = meta.col_index(col).ok_or_else(|| {
            DbError::Bind(format!("no such column '{}' in table '{}'", col, meta.name))
        })?;
        bound_sets.push((idx, e.bind(&schema)?));
    }

    let plan = build_scan_plan(tidx, &meta, &schema, selection.as_ref())?;
    let snapshot = inner
        .tx
        .as_ref()
        .map(|t| t.begin_ts)
        .unwrap_or(inner.cat.last_commit_ts);
    let tx_ref = inner.tx.as_ref();
    let rows = crate::exec::run_plan(&mut inner.pager, &inner.cat.tables, tx_ref, snapshot, &plan)?;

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

    let schema = Schema::from_table(&meta, None);
    let plan = build_scan_plan(tidx, &meta, &schema, selection.as_ref())?;
    let snapshot = inner
        .tx
        .as_ref()
        .map(|t| t.begin_ts)
        .unwrap_or(inner.cat.last_commit_ts);
    let tx_ref = inner.tx.as_ref();
    let rows = crate::exec::run_plan(&mut inner.pager, &inner.cat.tables, tx_ref, snapshot, &plan)?;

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
    let old = versions.first().cloned();
    mvcc::apply_version(
        &mut versions,
        Version {
            commit_ts,
            tombstone: false,
            payload: row_payload.to_vec(),
        },
        snapshot_floor,
    );
    let new_row = decode_row(row_payload)?;
    for ii in 0..cat.tables[tidx].indexes.len() {
        let (icol, iroot) = index_of(cat, tidx, ii);
        if icol >= new_row.len() {
            continue;
        }
        let old_val = old
            .as_ref()
            .filter(|v| !v.tombstone)
            .and_then(|v| decode_row(&v.payload).ok())
            .map(|r| r[icol].clone());
        index_remove(pager, iroot, old_val.as_ref(), key)?;
        index_add(pager, iroot, &new_row[icol], key)?;
    }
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
    let old = versions.first().cloned();
    mvcc::apply_version(
        &mut versions,
        Version {
            commit_ts,
            tombstone: true,
            payload: Vec::new(),
        },
        snapshot_floor,
    );
    let old_val = old
        .as_ref()
        .filter(|v| !v.tombstone)
        .and_then(|v| decode_row(&v.payload).ok());
    for ii in 0..cat.tables[tidx].indexes.len() {
        let (icol, iroot) = index_of(cat, tidx, ii);
        if let Some(r) = &old_val {
            if icol < r.len() {
                index_remove(pager, iroot, Some(&r[icol]), key)?;
            }
        }
    }
    let new_root = btree::insert(pager, root, key, &mvcc::encode_versions(&versions))?;
    cat.tables[tidx].root = new_root;
    Ok(())
}

/// (column position, index root) for the `ii`th index of table `tidx`.
fn index_of(cat: &Catalog, tidx: usize, ii: usize) -> (usize, u32) {
    let t = &cat.tables[tidx];
    let icol = t.col_index(&t.indexes[ii].column).unwrap_or(usize::MAX);
    (icol, t.indexes[ii].root)
}

/// Composite index key: delimited(indexed value) ++ canonical primary key.
fn index_key(col_val: &Value, row_key: &[u8]) -> DbResult<Vec<u8>> {
    let mut k = col_val.encode_key_delimited()?;
    k.extend_from_slice(row_key);
    Ok(k)
}

fn index_add(pager: &mut Pager, iroot: u32, col_val: &Value, row_key: &[u8]) -> DbResult<()> {
    if matches!(col_val, Value::Null) {
        return Ok(());
    }
    let k = index_key(col_val, row_key)?;
    btree::insert(pager, iroot, &k, b"")?;
    Ok(())
}

fn index_remove(
    pager: &mut Pager,
    iroot: u32,
    col_val: Option<&Value>,
    row_key: &[u8],
) -> DbResult<()> {
    let Some(col_val) = col_val else {
        return Ok(());
    };
    if matches!(col_val, Value::Null) {
        return Ok(());
    }
    let k = index_key(col_val, row_key)?;
    btree::delete(pager, iroot, &k)?;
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
                    self.wal
                        .append(tx.id, REC_DELETE, &wal::Wal::append_delete_data(*tid, key))?;
                    apply_del(&mut self.pager, &mut self.cat, *tid, key, commit_ts, floor)?;
                }
            }
        }
        let mut d = Vec::new();
        crate::bytesio::put_u64(&mut d, commit_ts);
        self.wal.append(tx.id, REC_COMMIT, &d)?;
        match self.sync {
            SyncMode::Full => self.wal.flush()?,
            _ => self.wal.flush_buf()?,
        }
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

#[cfg(test)]
mod planner_tests {
    use super::*;
    use crate::catalog::{Column, IndexMeta};
    use crate::exec::{CmpOp, Expr};

    fn table_meta() -> TableMeta {
        TableMeta {
            id: 1,
            name: "t".into(),
            root: 1,
            columns: vec![
                Column {
                    name: "id".into(),
                    ty: Type::Int,
                    primary: true,
                },
                Column {
                    name: "age".into(),
                    ty: Type::Int,
                    primary: false,
                },
                Column {
                    name: "city".into(),
                    ty: Type::Text,
                    primary: false,
                },
            ],
            indexes: vec![
                IndexMeta {
                    name: "age_idx".into(),
                    column: "age".into(),
                    root: 2,
                },
                IndexMeta {
                    name: "city_idx".into(),
                    column: "city".into(),
                    root: 3,
                },
            ],
        }
    }

    fn col(name: &str) -> ExprAst {
        ExprAst::QCol {
            table: None,
            name: name.into(),
        }
    }

    fn lit(v: Value) -> ExprAst {
        ExprAst::Lit(v)
    }

    fn cmp(op: CmpOp, l: ExprAst, r: ExprAst) -> ExprAst {
        ExprAst::Cmp {
            op,
            l: Box::new(l),
            r: Box::new(r),
        }
    }

    #[test]
    fn range_predicates_choose_index_range_plan() {
        let meta = table_meta();
        let schema = Schema::from_table(&meta, None);
        let sel = ExprAst::And(
            Box::new(cmp(CmpOp::Ge, col("age"), lit(Value::Int(30)))),
            Box::new(cmp(CmpOp::Lt, col("age"), lit(Value::Int(40)))),
        );
        let plan = build_scan_plan(0, &meta, &schema, Some(&sel)).unwrap();
        match plan {
            Plan::IndexRange { index, lo, hi, .. } => {
                assert_eq!(index, 0);
                assert_eq!(lo.map(|b| b.val), Some(Value::Int(30)));
                assert_eq!(hi.map(|b| b.val), Some(Value::Int(40)));
            }
            other => panic!("expected IndexRange, got {:?}", other),
        }
    }

    #[test]
    fn between_uses_index_range_and_keeps_other_conjuncts() {
        let meta = table_meta();
        let schema = Schema::from_table(&meta, None);
        let sel = ExprAst::And(
            Box::new(ExprAst::Between {
                e: Box::new(col("age")),
                lo: Box::new(lit(Value::Int(10))),
                hi: Box::new(lit(Value::Int(20))),
                negated: false,
            }),
            Box::new(cmp(CmpOp::Gt, col("id"), lit(Value::Int(5)))),
        );
        let plan = build_scan_plan(0, &meta, &schema, Some(&sel)).unwrap();
        match plan {
            Plan::Filter {
                src,
                expr: Expr::Cmp { op, .. },
                ..
            } => {
                assert!(matches!(op, CmpOp::Gt));
                match *src {
                    Plan::IndexRange { index, .. } => assert_eq!(index, 0),
                    other => panic!("expected IndexRange under filter, got {:?}", other),
                }
            }
            other => panic!("expected Filter over IndexRange, got {:?}", other),
        }
    }

    #[test]
    fn eq_predicates_still_prefer_point_probe() {
        let meta = table_meta();
        let schema = Schema::from_table(&meta, None);
        let sel = cmp(CmpOp::Eq, col("age"), lit(Value::Int(7)));
        let plan = build_scan_plan(0, &meta, &schema, Some(&sel)).unwrap();
        assert!(matches!(plan, Plan::IndexProbe { index: 0, .. }));
    }

    #[test]
    fn text_literal_on_int_column_does_not_use_index() {
        let meta = table_meta();
        let schema = Schema::from_table(&meta, None);
        let sel = cmp(CmpOp::Ge, col("age"), lit(Value::Text("abc".into())));
        let plan = build_scan_plan(0, &meta, &schema, Some(&sel)).unwrap();
        match plan {
            Plan::SeqScan { .. } => {}
            Plan::Filter { src, .. } => assert!(matches!(*src, Plan::SeqScan { .. })),
            other => panic!("index must not be used, got {:?}", other),
        }
    }
}
