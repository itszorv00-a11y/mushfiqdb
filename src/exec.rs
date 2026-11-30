//! Expressions, schemas, a small planner, and the executor.
//!
//! The planner picks an index (point) scan for `pk = literal` conjuncts,
//! a hash join when the ON clause equates two columns, and aggregates
//! with grouping; everything else composes as a materialized
//! volcano-style tree.

use crate::catalog::TableMeta;
use crate::mvcc::{self, Tx, WriteOp};
use crate::pager::Pager;
use crate::types::{compare_values, decode_row, DbError, DbResult, Value};
use std::collections::HashMap;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

impl AggFunc {
    pub fn parse(s: &str) -> Option<AggFunc> {
        match s.to_ascii_uppercase().as_str() {
            "COUNT" => Some(AggFunc::Count),
            "SUM" => Some(AggFunc::Sum),
            "AVG" => Some(AggFunc::Avg),
            "MIN" => Some(AggFunc::Min),
            "MAX" => Some(AggFunc::Max),
            _ => None,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            AggFunc::Count => "COUNT",
            AggFunc::Sum => "SUM",
            AggFunc::Avg => "AVG",
            AggFunc::Min => "MIN",
            AggFunc::Max => "MAX",
        }
    }
}

#[derive(Debug, Clone)]
pub enum ExprAst {
    QCol {
        table: Option<String>,
        name: String,
    },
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
    IsNull {
        e: Box<ExprAst>,
        negated: bool,
    },
    Like {
        e: Box<ExprAst>,
        pattern: String,
        negated: bool,
    },
    Between {
        e: Box<ExprAst>,
        lo: Box<ExprAst>,
        hi: Box<ExprAst>,
        negated: bool,
    },
    InList {
        e: Box<ExprAst>,
        vals: Vec<Value>,
        negated: bool,
    },
    /// Aggregate call; only legal in SELECT items and HAVING.
    AggCall {
        func: AggFunc,
        arg: Option<Box<ExprAst>>,
    },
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
    IsNull {
        e: Box<Expr>,
        negated: bool,
    },
    Like {
        e: Box<Expr>,
        pattern: String,
        negated: bool,
    },
    Between {
        e: Box<Expr>,
        lo: Box<Expr>,
        hi: Box<Expr>,
        negated: bool,
    },
    InList {
        e: Box<Expr>,
        vals: Vec<Value>,
        negated: bool,
    },
}

/// Resolved column namespace for expression binding: for a single table it
/// holds that table's columns (optionally renamed by an alias); for a join
/// it is the concatenation of both sides.
#[derive(Debug, Clone)]
pub struct Schema {
    pub cols: Vec<(Option<String>, String)>,
}

impl Schema {
    pub fn from_table(meta: &TableMeta, alias: Option<&str>) -> Schema {
        let t = Some(alias.unwrap_or(&meta.name).to_string());
        Schema {
            cols: meta
                .columns
                .iter()
                .map(|c| (t.clone(), c.name.clone()))
                .collect(),
        }
    }

    pub fn concat(a: &Schema, b: &Schema) -> Schema {
        let mut cols = a.cols.clone();
        cols.extend(b.cols.clone());
        Schema { cols }
    }

    pub fn len(&self) -> usize {
        self.cols.len()
    }

    pub fn is_empty(&self) -> bool {
        self.cols.is_empty()
    }

    pub fn resolve(&self, table: Option<&str>, name: &str) -> Option<usize> {
        if let Some(t) = table {
            return self.cols.iter().position(|(tt, nn)| {
                tt.as_deref()
                    .map(|x| x.eq_ignore_ascii_case(t))
                    .unwrap_or(false)
                    && nn.eq_ignore_ascii_case(name)
            });
        }
        self.cols
            .iter()
            .position(|(_, nn)| nn.eq_ignore_ascii_case(name))
            .or_else(|| {
                self.cols.iter().position(|(tt, _)| {
                    tt.as_deref()
                        .map(|x| x.eq_ignore_ascii_case(name))
                        .unwrap_or(false)
                })
            })
    }
}

fn bind_err(what: &str, table: Option<&str>, name: &str) -> DbError {
    DbError::Bind(match table {
        Some(t) => format!("no such column '{}.{}' {}", t, name, what),
        None => format!("no such column '{}' {}", name, what),
    })
}

impl ExprAst {
    pub fn bind(&self, schema: &Schema) -> DbResult<Expr> {
        Ok(match self {
            ExprAst::QCol { table, name } => {
                let idx = schema
                    .resolve(table.as_deref(), name)
                    .ok_or_else(|| bind_err("in queried tables", table.as_deref(), name))?;
                Expr::Col(idx)
            }
            ExprAst::Lit(v) => Expr::Lit(v.clone()),
            ExprAst::Cmp { op, l, r } => Expr::Cmp {
                op: *op,
                l: Box::new(l.bind(schema)?),
                r: Box::new(r.bind(schema)?),
            },
            ExprAst::Arith { op, l, r } => Expr::Arith {
                op: *op,
                l: Box::new(l.bind(schema)?),
                r: Box::new(r.bind(schema)?),
            },
            ExprAst::And(l, r) => Expr::And(Box::new(l.bind(schema)?), Box::new(r.bind(schema)?)),
            ExprAst::Or(l, r) => Expr::Or(Box::new(l.bind(schema)?), Box::new(r.bind(schema)?)),
            ExprAst::Not(e) => Expr::Not(Box::new(e.bind(schema)?)),
            ExprAst::IsNull { e, negated } => Expr::IsNull {
                e: Box::new(e.bind(schema)?),
                negated: *negated,
            },
            ExprAst::Like {
                e,
                pattern,
                negated,
            } => Expr::Like {
                e: Box::new(e.bind(schema)?),
                pattern: pattern.clone(),
                negated: *negated,
            },
            ExprAst::Between { e, lo, hi, negated } => Expr::Between {
                e: Box::new(e.bind(schema)?),
                lo: Box::new(lo.bind(schema)?),
                hi: Box::new(hi.bind(schema)?),
                negated: *negated,
            },
            ExprAst::InList { e, vals, negated } => Expr::InList {
                e: Box::new(e.bind(schema)?),
                vals: vals.clone(),
                negated: *negated,
            },
            ExprAst::AggCall { .. } => {
                return Err(DbError::Bind(
                    "aggregate functions are only allowed in SELECT items and HAVING".into(),
                ))
            }
        })
    }

    /// Split an expression into top-level AND conjuncts.
    pub fn conjuncts(e: &ExprAst) -> Vec<ExprAst> {
        match e {
            ExprAst::And(l, r) => {
                let mut v = ExprAst::conjuncts(l);
                v.extend(ExprAst::conjuncts(r));
                v
            }
            other => vec![other.clone()],
        }
    }

    pub fn and_all(mut parts: Vec<ExprAst>) -> Option<ExprAst> {
        if parts.is_empty() {
            return None;
        }
        let mut acc = parts.remove(0);
        for p in parts {
            acc = ExprAst::And(Box::new(acc), Box::new(p));
        }
        Some(acc)
    }

    /// Find `pk = literal` among top-level conjuncts for index scans;
    /// returns the conjunct position and the key value.
    pub fn find_pk_eq_pos(
        conjuncts: &[ExprAst],
        schema: &Schema,
        pk: usize,
    ) -> Option<(usize, Value)> {
        Self::find_col_eq_pos(conjuncts, schema, pk)
    }

    /// First `col = literal` conjunct position and its literal value.
    pub fn find_col_eq_pos(
        conjuncts: &[ExprAst],
        schema: &Schema,
        col: usize,
    ) -> Option<(usize, Value)> {
        for (i, c) in conjuncts.iter().enumerate() {
            if let ExprAst::Cmp {
                op: CmpOp::Eq,
                l,
                r,
            } = c
            {
                if let (ExprAst::QCol { table, name }, ExprAst::Lit(v)) = (l.as_ref(), r.as_ref()) {
                    if schema.resolve(table.as_deref(), name) == Some(col) {
                        return Some((i, v.clone()));
                    }
                }
                if let (ExprAst::Lit(v), ExprAst::QCol { table, name }) = (l.as_ref(), r.as_ref()) {
                    if schema.resolve(table.as_deref(), name) == Some(col) {
                        return Some((i, v.clone()));
                    }
                }
            }
        }
        None
    }

    /// Range bounds for `col` among top-level conjuncts: `>`, `>=`, `<`, `<=`
    /// and non-negated `BETWEEN`. Returns the consumed conjunct positions
    /// plus the merged lower/upper bounds. NULL literals are rejected (SQL
    /// comparisons with NULL are never true, so no index range applies).
    pub fn find_col_range(
        conjuncts: &[ExprAst],
        schema: &Schema,
        col: usize,
    ) -> Option<(Vec<usize>, Option<RangeBound>, Option<RangeBound>)> {
        let mut positions = Vec::new();
        let mut lo: Option<RangeBound> = None;
        let mut hi: Option<RangeBound> = None;
        for (i, c) in conjuncts.iter().enumerate() {
            let take = |l: &ExprAst, op: CmpOp| -> Option<RangeBound> {
                let v = match l {
                    ExprAst::Lit(v) => v,
                    _ => return None,
                };
                if matches!(v, Value::Null) {
                    return None;
                }
                Some(RangeBound {
                    val: v.clone(),
                    inc: matches!(op, CmpOp::Ge | CmpOp::Le),
                })
            };
            match c {
                ExprAst::Cmp { op, l, r } => {
                    let bound = |want_lower: bool| -> Option<RangeBound> {
                        if let ExprAst::QCol { table, name } = l.as_ref() {
                            if schema.resolve(table.as_deref(), name) == Some(col) {
                                let lower = matches!(*op, CmpOp::Gt | CmpOp::Ge);
                                if lower == want_lower {
                                    return take(r.as_ref(), *op);
                                }
                            }
                        }
                        if let ExprAst::QCol { table, name } = r.as_ref() {
                            if schema.resolve(table.as_deref(), name) == Some(col) {
                                let lower = matches!(*op, CmpOp::Lt | CmpOp::Le);
                                if lower == want_lower {
                                    return take(l.as_ref(), *op);
                                }
                            }
                        }
                        None
                    };
                    if let Some(b) = bound(true) {
                        lo = Some(b);
                        positions.push(i);
                    } else if let Some(b) = bound(false) {
                        hi = Some(b);
                        positions.push(i);
                    }
                }
                ExprAst::Between {
                    e,
                    lo: blo,
                    hi: bhi,
                    negated: false,
                } => {
                    if let ExprAst::QCol { table, name } = e.as_ref() {
                        if schema.resolve(table.as_deref(), name) == Some(col) {
                            if let (ExprAst::Lit(vl), ExprAst::Lit(vh)) =
                                (blo.as_ref(), bhi.as_ref())
                            {
                                if !matches!(vl, Value::Null) && !matches!(vh, Value::Null) {
                                    lo = Some(RangeBound {
                                        val: vl.clone(),
                                        inc: true,
                                    });
                                    hi = Some(RangeBound {
                                        val: vh.clone(),
                                        inc: true,
                                    });
                                    positions.push(i);
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        if positions.is_empty() {
            None
        } else {
            Some((positions, lo, hi))
        }
    }

    /// Collect aggregate calls in evaluation order (deduplicated by label).
    pub fn collect_aggs(e: &ExprAst, out: &mut Vec<ExprAst>) {
        match e {
            ExprAst::AggCall { .. } => {
                if !out
                    .iter()
                    .any(|x| crate::sql::expr_label(x) == crate::sql::expr_label(e))
                {
                    out.push(e.clone());
                }
            }
            ExprAst::Cmp { l, r, .. }
            | ExprAst::Arith { l, r, .. }
            | ExprAst::And(l, r)
            | ExprAst::Or(l, r) => {
                ExprAst::collect_aggs(l, out);
                ExprAst::collect_aggs(r, out);
            }
            ExprAst::Not(e) | ExprAst::IsNull { e, .. } | ExprAst::Like { e, .. } => {
                ExprAst::collect_aggs(e, out);
            }
            ExprAst::Between { e, lo, hi, .. } => {
                ExprAst::collect_aggs(e, out);
                ExprAst::collect_aggs(lo, out);
                ExprAst::collect_aggs(hi, out);
            }
            ExprAst::InList { e, .. } => ExprAst::collect_aggs(e, out),
            _ => {}
        }
    }
}

/// SQLite-style LIKE: `%` matches any sequence, `_` one character,
/// ASCII case-insensitive.
pub fn like_match(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().flat_map(|c| c.to_lowercase()).collect();
    let p: Vec<char> = pattern.chars().flat_map(|c| c.to_lowercase()).collect();
    fn go(t: &[char], p: &[char]) -> bool {
        if p.is_empty() {
            return t.is_empty();
        }
        match p[0] {
            '%' => {
                for skip in 0..=t.len() {
                    if go(&t[skip..], &p[1..]) {
                        return true;
                    }
                }
                false
            }
            '_' => !t.is_empty() && go(&t[1..], &p[1..]),
            c => !t.is_empty() && t[0] == c && go(&t[1..], &p[1..]),
        }
    }
    go(&t, &p)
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
        Expr::IsNull { e, negated } => {
            let is_null = matches!(eval(e, row)?, Value::Null);
            Value::Bool(if *negated { !is_null } else { is_null })
        }
        Expr::Like {
            e,
            pattern,
            negated,
        } => {
            let v = eval(e, row)?;
            let b = match &v {
                Value::Text(s) => like_match(s, pattern),
                Value::Null => false,
                other => like_match(&crate::raft::format_value(other).to_string(), pattern),
            };
            Value::Bool(if *negated { !b } else { b })
        }
        Expr::Between { e, lo, hi, negated } => {
            let v = eval(e, row)?;
            let a = eval(lo, row)?;
            let b = eval(hi, row)?;
            let in_range = !matches!(v, Value::Null)
                && compare_values(&v, &a) != std::cmp::Ordering::Less
                && compare_values(&v, &b) != std::cmp::Ordering::Greater;
            Value::Bool(if *negated { !in_range } else { in_range })
        }
        Expr::InList { e, vals, negated } => {
            let v = eval(e, row)?;
            let found = !matches!(v, Value::Null)
                && vals.iter().any(|x| {
                    !matches!(x, Value::Null) && compare_values(&v, x) == std::cmp::Ordering::Equal
                });
            Value::Bool(if *negated { !found } else { found })
        }
    })
}

/// One side of an index range scan: a value and whether it is inclusive.
#[derive(Debug)]
pub struct RangeBound {
    pub val: Value,
    pub inc: bool,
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
    /// Secondary-index probe: find pks via the index tree, then fetch rows.
    IndexProbe {
        table: usize,
        index: usize,
        key: Value,
    },
    /// Secondary-index range scan: pks whose indexed value falls in the
    /// (possibly open-ended) [lo, hi] window, then row fetch.
    IndexRange {
        table: usize,
        index: usize,
        lo: Option<RangeBound>,
        hi: Option<RangeBound>,
    },
    Join {
        left: Box<Plan>,
        right: Box<Plan>,
        left_width: usize,
        on: Expr,
    },
    Filter {
        src: Box<Plan>,
        expr: Expr,
    },
    Aggregate {
        src: Box<Plan>,
        group: Vec<usize>,
        aggs: Vec<(AggFunc, Option<Expr>)>,
    },
    Project {
        src: Box<Plan>,
        exprs: Vec<Expr>,
    },
    Sort {
        src: Box<Plan>,
        keys: Vec<(usize, bool)>,
    },
    Limit {
        src: Box<Plan>,
        n: u64,
        offset: u64,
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

fn table_scan(
    pager: &mut Pager,
    tables: &[TableMeta],
    tx: Option<&Tx>,
    snapshot: u64,
    table: usize,
) -> DbResult<Vec<Vec<Value>>> {
    let root = tables[table].root;
    let entries = crate::btree::scan(pager, root, None)?;
    let table_id = tables[table].id;
    let mut seen = std::collections::HashSet::new();
    let mut keyed: Vec<(Vec<u8>, Vec<Value>)> = Vec::new();
    for (k, raw) in entries {
        seen.insert(k.clone());
        if let Some(row) = resolve_row(pager, tables, tx, snapshot, table, &k, raw)? {
            keyed.push((k, row));
        }
    }
    if let Some(t) = tx {
        if let Some(writes) = t.writes.get(&table_id) {
            for (k, op) in writes {
                if !seen.contains(k) {
                    if let WriteOp::Put(row) = op {
                        keyed.push((k.clone(), row.clone()));
                    }
                }
            }
        }
    }
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(keyed.into_iter().map(|(_, row)| row).collect())
}

/// Canonical string used as a hash-join key; NULL never joins.
fn join_key(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::Int(i) => Some(format!("n{}", *i as f64)),
        Value::Float(f) => Some(format!("n{}", f)),
        Value::Text(s) => Some(format!("t{}", s)),
        Value::Bool(b) => Some(format!("b{}", b)),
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
        Plan::SeqScan { table } => table_scan(pager, tables, tx, snapshot, *table),
        Plan::IndexScan { table, key } => {
            let meta = &tables[*table];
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
                    if let Some(op) = tx.and_then(|t| t.read_own_write(meta.id, &key_bytes)) {
                        return Ok(match op {
                            WriteOp::Put(row) => vec![row.clone()],
                            WriteOp::Del => Vec::new(),
                        });
                    }
                    Ok(Vec::new())
                }
            }
        }
        Plan::IndexRange {
            table,
            index,
            lo,
            hi,
        } => {
            let meta = &tables[*table];
            let iroot = meta.indexes[*index].root;
            let start = match lo {
                Some(b) => {
                    let mut k = b.val.encode_key_delimited()?;
                    if !b.inc {
                        k.push(0xFF);
                    }
                    Some(k)
                }
                None => None,
            };
            let stop = match hi {
                Some(b) => {
                    let mut k = b.val.encode_key_delimited()?;
                    if b.inc {
                        k.push(0xFF);
                    }
                    Some(k)
                }
                None => None,
            };
            let entries =
                crate::btree::scan_until(pager, iroot, start.as_deref(), stop.as_deref())?;
            let mut rows = Vec::new();
            for (k, _) in entries {
                let n = crate::types::decoded_key_len(&k)?;
                let pk = &k[n..];
                if let Some(raw) = crate::btree::search(pager, meta.root, pk)? {
                    if let Some(row) = resolve_row(pager, tables, tx, snapshot, *table, pk, raw)? {
                        rows.push(row);
                    }
                }
            }
            Ok(rows)
        }
        Plan::IndexProbe { table, index, key } => {
            let meta = &tables[*table];
            let iroot = meta.indexes[*index].root;
            let prefix = key.encode_key_delimited()?;
            let entries = crate::btree::scan(pager, iroot, Some(&prefix))?;
            let mut rows = Vec::new();
            for (k, _) in entries {
                if !k.starts_with(&prefix) {
                    break;
                }
                let n = crate::types::decoded_key_len(&k)?;
                let pk = &k[n..];
                if let Some(raw) = crate::btree::search(pager, meta.root, pk)? {
                    if let Some(row) = resolve_row(pager, tables, tx, snapshot, *table, pk, raw)? {
                        rows.push(row);
                    }
                }
            }
            Ok(rows)
        }
        Plan::Join {
            left,
            right,
            left_width,
            on,
        } => {
            let lrows = run_plan(pager, tables, tx, snapshot, left)?;
            let rrows = run_plan(pager, tables, tx, snapshot, right)?;
            let lw = *left_width;
            // Hash join fast path: ON equates one column from each side.
            let hash = match on {
                Expr::Cmp {
                    op: CmpOp::Eq,
                    l,
                    r,
                } => match (l.as_ref(), r.as_ref()) {
                    (Expr::Col(a), Expr::Col(b)) if a < &lw && b >= &lw => Some((*a, *b - lw)),
                    (Expr::Col(a), Expr::Col(b)) if a >= &lw && b < &lw => Some((*b, *a - lw)),
                    _ => None,
                },
                _ => None,
            };
            let mut out = Vec::new();
            if let Some((lk, rk)) = hash {
                let mut map: HashMap<String, Vec<Vec<Value>>> = HashMap::new();
                for r in rrows {
                    if let Some(k) = join_key(&r[rk]) {
                        map.entry(k).or_default().push(r);
                    }
                }
                for l in lrows {
                    if let Some(k) = join_key(&l[lk]) {
                        if let Some(matches) = map.get(&k) {
                            for r in matches {
                                let mut row = l.clone();
                                row.extend(r.iter().cloned());
                                out.push(row);
                            }
                        }
                    }
                }
            } else {
                for l in lrows {
                    for r in &rrows {
                        let mut row = l.clone();
                        row.extend(r.iter().cloned());
                        if eval(on, &row)?.is_truthy()? {
                            out.push(row);
                        }
                    }
                }
            }
            Ok(out)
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
        Plan::Aggregate { src, group, aggs } => {
            let rows = run_plan(pager, tables, tx, snapshot, src)?;
            let mut groups: Vec<(Vec<Value>, Vec<Acc>)> = Vec::new();
            for row in rows {
                let key: Vec<Value> = group.iter().map(|&i| row[i].clone()).collect();
                let pos = groups.iter().position(|(k, _)| *k == key);
                let pos = match pos {
                    Some(p) => p,
                    None => {
                        groups.push((key, aggs.iter().map(|(f, _)| Acc::new(*f)).collect()));
                        groups.len() - 1
                    }
                };
                let accs = &mut groups[pos].1;
                for (i, (_, arg)) in aggs.iter().enumerate() {
                    let v = match arg {
                        Some(e) => eval(e, &row)?,
                        None => Value::Int(0),
                    };
                    accs[i].push(&v);
                }
            }
            if group.is_empty() && groups.is_empty() {
                groups.push((Vec::new(), aggs.iter().map(|(f, _)| Acc::new(*f)).collect()));
            }
            let mut out = Vec::with_capacity(groups.len());
            for (key, accs) in groups {
                let mut row = key;
                for acc in accs {
                    row.push(acc.finish());
                }
                out.push(row);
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
        Plan::Sort { src, keys } => {
            let mut rows = run_plan(pager, tables, tx, snapshot, src)?;
            rows.sort_by(|a, b| {
                for (i, desc) in keys {
                    let ord = compare_values(
                        a.get(*i).unwrap_or(&Value::Null),
                        b.get(*i).unwrap_or(&Value::Null),
                    );
                    let ord = if *desc { ord.reverse() } else { ord };
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            });
            Ok(rows)
        }
        Plan::Limit { src, n, offset } => {
            let mut rows = run_plan(pager, tables, tx, snapshot, src)?;
            let off = (*offset as usize).min(rows.len());
            rows.drain(..off);
            rows.truncate(*n as usize);
            Ok(rows)
        }
    }
}

/// Running accumulator for one aggregate in one group.
#[derive(Debug, Clone)]
enum Acc {
    Count(u64),
    Sum {
        int: i64,
        float: f64,
        seen_float: bool,
        seen: bool,
    },
    Avg {
        sum: f64,
        n: u64,
    },
    MinMax {
        best: Option<Value>,
        max: bool,
    },
}

impl Acc {
    fn new(func: AggFunc) -> Acc {
        match func {
            AggFunc::Count => Acc::Count(0),
            AggFunc::Sum => Acc::Sum {
                int: 0,
                float: 0.0,
                seen_float: false,
                seen: false,
            },
            AggFunc::Avg => Acc::Avg { sum: 0.0, n: 0 },
            AggFunc::Min => Acc::MinMax {
                best: None,
                max: false,
            },
            AggFunc::Max => Acc::MinMax {
                best: None,
                max: true,
            },
        }
    }

    fn push(&mut self, v: &Value) {
        match self {
            Acc::Count(n) => {
                if !matches!(v, Value::Null) {
                    *n += 1;
                }
            }
            Acc::Sum { .. } => {
                if matches!(v, Value::Null) {
                    return;
                }
                if let Acc::Sum {
                    int,
                    float,
                    seen_float,
                    seen,
                } = self
                {
                    let is_float = matches!(v, Value::Float(_));
                    if !is_float {
                        *int += v.as_f64() as i64;
                    }
                    *float += v.as_f64();
                    *seen_float |= is_float;
                    *seen = true;
                }
            }
            Acc::Avg { sum, n } => {
                if matches!(v, Value::Null) {
                    return;
                }
                *sum += v.as_f64();
                *n += 1;
            }
            Acc::MinMax { best, max } => {
                if matches!(v, Value::Null) {
                    return;
                }
                match best {
                    None => *best = Some(v.clone()),
                    Some(b) => {
                        let ord = compare_values(v, b);
                        let take = if *max {
                            ord == std::cmp::Ordering::Greater
                        } else {
                            ord == std::cmp::Ordering::Less
                        };
                        if take {
                            *best = Some(v.clone());
                        }
                    }
                }
            }
        }
    }

    fn finish(self) -> Value {
        match self {
            Acc::Count(n) => Value::Int(n as i64),
            Acc::Sum {
                int,
                float,
                seen_float,
                seen,
            } => {
                if !seen {
                    Value::Null
                } else if seen_float {
                    Value::Float(float)
                } else {
                    Value::Int(int)
                }
            }
            Acc::Avg { sum, n } => {
                if n == 0 {
                    Value::Null
                } else {
                    Value::Float(sum / n as f64)
                }
            }
            Acc::MinMax { best, .. } => best.unwrap_or(Value::Null),
        }
    }
}
