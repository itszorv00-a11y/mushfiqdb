//! Expressions, a small planner, and the executor.
//!
//! The planner is deliberately simple: a WHERE clause of the form
//! `pk = literal` becomes an index (point) scan on the B+tree, everything
//! else becomes a full scan followed by a filter. Operators compose as a
//! materialized volcano-style tree.

use crate::catalog::TableMeta;
use crate::mvcc::{self, Tx, WriteOp};
use crate::pager::Pager;
use crate::types::{compare_values, decode_row, DbError, DbResult, Value};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone)]
pub enum ExprAst {
    Col(String),
    Lit(Value),
    Cmp {
        op: CmpOp,
        l: Box<ExprAst>,
        r: Box<ExprAst>,
    },
    Arith {
        op: ArithOp,
        l: Box<ExprAst>,
        r: Box<ExprAst>,
    },
    And(Box<ExprAst>, Box<ExprAst>),
    Or(Box<ExprAst>, Box<ExprAst>),
    Not(Box<ExprAst>),
}

#[derive(Debug, Clone)]
pub enum Expr {
    Col(usize),
    Lit(Value),
    Cmp {
        op: CmpOp,
        l: Box<Expr>,
        r: Box<Expr>,
    },
    Arith {
        op: ArithOp,
        l: Box<Expr>,
        r: Box<Expr>,
    },
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
}

impl ExprAst {
    pub fn bind(&self, table: &TableMeta) -> DbResult<Expr> {
        Ok(match self {
            ExprAst::Col(name) => Expr::Col(table.col_index(name).ok_or_else(|| {
                DbError::Bind(format!("no such column '{}' in table '{}'", name, table.name))
            })?),
            ExprAst::Lit(v) => Expr::Lit(v.clone()),
            ExprAst::Cmp { op, l, r } => Expr::Cmp {
                op: *op,
                l: Box::new(l.bind(table)?),
                r: Box::new(r.bind(table)?),
            },
            ExprAst::Arith { op, l, r } => Expr::Arith {
                op: *op,
                l: Box::new(l.bind(table)?),
                r: Box::new(r.bind(table)?),
            },
            ExprAst::And(l, r) => Expr::And(Box::new(l.bind(table)?), Box::new(r.bind(table)?)),
            ExprAst::Or(l, r) => Expr::Or(Box::new(l.bind(table)?), Box::new(r.bind(table)?)),
            ExprAst::Not(e) => Expr::Not(Box::new(e.bind(table)?)),
        })
    }

    /// Detect `pk = literal` / `literal = pk` for index scans.
    pub fn as_pk_lookup(&self, table: &TableMeta) -> Option<Value> {
        if let ExprAst::Cmp { op: CmpOp::Eq, l, r } = self {
            if let (ExprAst::Col(c), ExprAst::Lit(v)) = (l.as_ref(), r.as_ref()) {
                if table.col_index(c) == table.pk_index() {
                    return Some(v.clone());
                }
            }
            if let (ExprAst::Lit(v), ExprAst::Col(c)) = (l.as_ref(), r.as_ref()) {
                if table.col_index(c) == table.pk_index() {
                    return Some(v.clone());
                }
            }
        }
        None
    }
}

pub fn eval(expr: &Expr, row: &[Value]) -> DbResult<Value> {
    Ok(match expr {
        Expr::Col(i) => row.get(*i).cloned().unwrap_or(Value::Null),
        Expr::Lit(v) => v.clone(),
        Expr::Cmp { op, l, r } => {
            let lv = eval(l, row)?;
            let rv = eval(r, row)?;
            if matches!(lv, Value::Null) || matches!(rv, Value::Null) {
                return Ok(Value::Bool(false));
            }
            let ord = compare_values(&lv, &rv);
            let b = match op {
                CmpOp::Eq => ord == std::cmp::Ordering::Equal,
                CmpOp::Ne => ord != std::cmp::Ordering::Equal,
                CmpOp::Lt => ord == std::cmp::Ordering::Less,
                CmpOp::Le => ord != std::cmp::Ordering::Greater,
                CmpOp::Gt => ord == std::cmp::Ordering::Greater,
                CmpOp::Ge => ord != std::cmp::Ordering::Less,
            };
            Value::Bool(b)
        }
        Expr::Arith { op, l, r } => {
            let lv = eval(l, row)?;
            let rv = eval(r, row)?;
            match (&lv, &rv) {
                (Value::Null, _) | (_, Value::Null) => Value::Null,
                (Value::Text(a), Value::Text(b)) if *op == ArithOp::Add => {
                    Value::Text(format!("{}{}", a, b))
                }
                _ => {
                    let a = lv.as_f64();
                    let b = rv.as_f64();
                    let out = match op {
                        ArithOp::Add => a + b,
                        ArithOp::Sub => a - b,
                        ArithOp::Mul => a * b,
                        ArithOp::Div => {
                            if b == 0.0 {
                                return Err(DbError::Exec("division by zero".into()));
                            }
                            a / b
                        }
                    };
                    let both_int = matches!(lv, Value::Int(_)) && matches!(rv, Value::Int(_));
                    if both_int && *op != ArithOp::Div {
                        Value::Int(out as i64)
                    } else {
                        Value::Float(out)
                    }
                }
            }
        }
        Expr::And(l, r) => Value::Bool(eval(l, row)?.is_truthy()? && eval(r, row)?.is_truthy()?),
        Expr::Or(l, r) => Value::Bool(eval(l, row)?.is_truthy()? || eval(r, row)?.is_truthy()?),
        Expr::Not(e) => Value::Bool(!eval(e, row)?.is_truthy()?),
    })
}

#[derive(Debug)]
pub enum Plan {
    SeqScan {
        table: usize,
    },
    IndexScan {
        table: usize,
        key: Value,
    },
    Filter {
        src: Box<Plan>,
        expr: Expr,
    },
    Project {
        src: Box<Plan>,
        exprs: Vec<Expr>,
    },
    Sort {
        src: Box<Plan>,
        col: usize,
        desc: bool,
    },
    Limit {
        src: Box<Plan>,
        n: u64,
    },
}

/// Resolve visible row content for `key` in `table`, honoring a pending
/// transaction's own writes (read-your-own-writes).
fn resolve_row(
    _pager: &mut Pager,
    tables: &[TableMeta],
    tx: Option<&Tx>,
    snapshot: u64,
    table: usize,
    key: &[u8],
    raw: Vec<u8>,
) -> DbResult<Option<Vec<Value>>> {
    let meta = &tables[table];
    if let Some(t) = tx {
        if let Some(op) = t.read_own_write(meta.id, key) {
            return Ok(match op {
                WriteOp::Put(row) => Some(row.clone()),
                WriteOp::Del => None,
            });
        }
    }
    let versions = mvcc::decode_versions(&raw)?;
    match mvcc::visible_version(&versions, snapshot) {
        Some(v) if !v.tombstone => Ok(Some(decode_row(&v.payload)?)),
        _ => Ok(None),
    }
}

pub fn run_plan(
    pager: &mut Pager,
    tables: &[TableMeta],
    tx: Option<&Tx>,
    snapshot: u64,
    plan: &Plan,
) -> DbResult<Vec<Vec<Value>>> {
    match plan {
        Plan::SeqScan { table } => {
            let root = tables[*table].root;
            let entries = crate::btree::scan(pager, root, None)?;
            let table_id = tables[*table].id;
            let mut seen = std::collections::HashSet::new();
            let mut rows = Vec::new();
            for (k, raw) in entries {
                seen.insert(k.clone());
                if let Some(row) = resolve_row(pager, tables, tx, snapshot, *table, &k, raw)? {
                    rows.push((k, row));
                }
            }
            // Rows inserted by the open transaction are not in the tree yet;
            // surface them from the write set (read-your-own-writes).
            if let Some(t) = tx {
                if let Some(writes) = t.writes.get(&table_id) {
                    for (k, op) in writes {
                        if !seen.contains(k) {
                            if let WriteOp::Put(row) = op {
                                rows.push((k.clone(), row.clone()));
                            }
                        }
                    }
                }
            }
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            Ok(rows.into_iter().map(|(_, row)| row).collect())
        }
        Plan::IndexScan { table, key } => {
            let meta = &tables[*table];
            let pk = meta.pk_index().ok_or_else(|| DbError::Bind("table has no primary key".into()))?;
            let key_bytes = key.encode_key()?;
            match crate::btree::search(pager, meta.root, &key_bytes)? {
                Some(raw) => {
                    let mut rows = Vec::new();
                    if let Some(row) =
                        resolve_row(pager, tables, tx, snapshot, *table, &key_bytes, raw)?
                    {
                        rows.push(row);
                    }
                    Ok(rows)
                }
                None => {
                    // The key is not committed yet; check the transaction's
                    // own write set before reporting an empty result.
                    if let Some(op) = tx.and_then(|t| t.read_own_write(meta.id, &key_bytes)) {
                        return Ok(match op {
                            WriteOp::Put(row) => vec![row.clone()],
                            WriteOp::Del => Vec::new(),
                        });
                    }
                    let _ = pk;
                    Ok(Vec::new())
                }
            }
        }
        Plan::Filter { src, expr } => {
            let rows = run_plan(pager, tables, tx, snapshot, src)?;
            let mut out = Vec::new();
            for row in rows {
                if eval(expr, &row)?.is_truthy()? {
                    out.push(row);
                }
            }
            Ok(out)
        }
        Plan::Project { src, exprs } => {
            let rows = run_plan(pager, tables, tx, snapshot, src)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let mut projected = Vec::with_capacity(exprs.len());
                for e in exprs {
                    projected.push(eval(e, &row)?);
                }
                out.push(projected);
            }
            Ok(out)
        }
        Plan::Sort { src, col, desc } => {
            let mut rows = run_plan(pager, tables, tx, snapshot, src)?;
            let col = *col;
            let desc = *desc;
            rows.sort_by(|a, b| {
                let ord = compare_values(
                    a.get(col).unwrap_or(&Value::Null),
                    b.get(col).unwrap_or(&Value::Null),
                );
                if desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
            Ok(rows)
        }
        Plan::Limit { src, n } => {
            let mut rows = run_plan(pager, tables, tx, snapshot, src)?;
            rows.truncate(*n as usize);
            Ok(rows)
        }
    }
}
