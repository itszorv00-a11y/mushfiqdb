//! Hand-written SQL front-end: lexer and recursive-descent parser for the
//! supported subset (DDL, INSERT/SELECT/UPDATE/DELETE, transactions).

use crate::exec::{ArithOp, CmpOp, ExprAst};
use crate::types::{DbError, DbResult, Type, Value};

#[derive(Debug, Clone, PartialEq)]
pub enum Tok {
    Ident(String),
    Num(f64),
    Int(i64),
    Str(String),
    Sym(String),
    Eof,
}

fn lex(sql: &str) -> DbResult<Vec<Tok>> {
    let mut toks = Vec::new();
    let b: Vec<char> = sql.chars().collect();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c == '-' && i + 1 < b.len() && b[i + 1] == '-' {
            while i < b.len() && b[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if c.is_ascii_digit() {
            let start = i;
            i += 1;
            while i < b.len() && (b[i].is_ascii_digit() || b[i] == '.') {
                i += 1;
            }
            let text: String = b[start..i].iter().collect();
            if text.contains('.') {
                toks.push(Tok::Num(text.parse().map_err(|_| {
                    DbError::Parse(format!("bad number '{}'", text))
                })?));
            } else {
                toks.push(Tok::Int(text.parse().map_err(|_| {
                    DbError::Parse(format!("bad integer '{}'", text))
                })?));
            }
            continue;
        }
        if c == '\'' {
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < b.len() {
                if b[i] == '\'' {
                    if i + 1 < b.len() && b[i + 1] == '\'' {
                        s.push('\'');
                        i += 2;
                        continue;
                    }
                    closed = true;
                    i += 1;
                    break;
                }
                s.push(b[i]);
                i += 1;
            }
            if !closed {
                return Err(DbError::Parse("unterminated string literal".into()));
            }
            toks.push(Tok::Str(s));
            continue;
        }
        if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < b.len() && (b[i].is_alphanumeric() || b[i] == '_') {
                i += 1;
            }
            toks.push(Tok::Ident(b[start..i].iter().collect()));
            continue;
        }
        let two: String = b[i..(i + 2).min(b.len())].iter().collect();
        if ["<=", ">=", "!=", "<>"].contains(&two.as_str()) {
            toks.push(Tok::Sym(two));
            i += 2;
            continue;
        }
        if "(),;=<>+-*/.".contains(c) {
            toks.push(Tok::Sym(c.to_string()));
            i += 1;
            continue;
        }
        return Err(DbError::Parse(format!("unexpected character '{}'", c)));
    }
    toks.push(Tok::Eof);
    Ok(toks)
}

#[derive(Debug, Clone)]
pub struct ColDef {
    pub name: String,
    pub ty: Type,
    pub primary: bool,
}

#[derive(Debug, Clone)]
pub enum Stmt {
    CreateTable {
        name: String,
        cols: Vec<ColDef>,
        if_not_exists: bool,
    },
    DropTable {
        name: String,
    },
    Insert {
        table: String,
        values: Vec<Vec<Value>>,
    },
    Select {
        table: String,
        columns: Vec<String>,
        star: bool,
        selection: Option<ExprAst>,
        order: Option<(String, bool)>,
        limit: Option<u64>,
    },
    Update {
        table: String,
        sets: Vec<(String, ExprAst)>,
        selection: Option<ExprAst>,
    },
    Delete {
        table: String,
        selection: Option<ExprAst>,
    },
    Begin,
    Commit,
    Rollback,
    ShowTables,
}

pub fn parse_statements(sql: &str) -> DbResult<Vec<Stmt>> {
    let mut p = Parser { toks: lex(sql)?, pos: 0 };
    let mut out = Vec::new();
    loop {
        p.skip_semis();
        if matches!(p.peek(), Tok::Eof) {
            break;
        }
        out.push(p.statement()?);
        p.skip_semis();
    }
    Ok(out)
}

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> &Tok {
        &self.toks[self.pos.min(self.toks.len() - 1)]
    }

    fn next(&mut self) -> Tok {
        let t = self.peek().clone();
        self.pos += 1;
        t
    }

    fn kw(&self, word: &str) -> bool {
        matches!(self.peek(), Tok::Ident(s) if s.eq_ignore_ascii_case(word))
    }

    fn eat_kw(&mut self, word: &str) -> bool {
        if self.kw(word) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, word: &str) -> DbResult<()> {
        if !self.eat_kw(word) {
            return Err(DbError::Parse(format!(
                "expected {} near {:?}",
                word,
                self.peek()
            )));
        }
        Ok(())
    }

    fn expect_sym(&mut self, s: &str) -> DbResult<()> {
        if matches!(self.peek(), Tok::Sym(x) if x == s) {
            self.pos += 1;
            Ok(())
        } else {
            Err(DbError::Parse(format!("expected '{}' near {:?}", s, self.peek())))
        }
    }

    fn ident(&mut self) -> DbResult<String> {
        match self.next() {
            Tok::Ident(s) => Ok(s),
            t => Err(DbError::Parse(format!("expected identifier, got {:?}", t))),
        }
    }

    fn skip_semis(&mut self) {
        while matches!(self.peek(), Tok::Sym(s) if s == ";") {
            self.pos += 1;
        }
    }

    fn statement(&mut self) -> DbResult<Stmt> {
        if self.kw("CREATE") {
            return self.create_table();
        }
        if self.kw("DROP") {
            self.next();
            self.expect_kw("TABLE")?;
            let name = self.ident()?;
            return Ok(Stmt::DropTable { name });
        }
        if self.kw("INSERT") {
            return self.insert();
        }
        if self.kw("SELECT") {
            return self.select();
        }
        if self.kw("UPDATE") {
            return self.update();
        }
        if self.kw("DELETE") {
            self.next();
            self.expect_kw("FROM")?;
            let table = self.ident()?;
            let selection = self.where_clause()?;
            return Ok(Stmt::Delete { table, selection });
        }
        if self.kw("BEGIN") || self.kw("START") {
            self.next();
            self.eat_kw("TRANSACTION");
            return Ok(Stmt::Begin);
        }
        if self.kw("COMMIT") {
            self.next();
            return Ok(Stmt::Commit);
        }
        if self.kw("ROLLBACK") {
            self.next();
            return Ok(Stmt::Rollback);
        }
        if self.kw("SHOW") {
            self.next();
            self.expect_kw("TABLES")?;
            return Ok(Stmt::ShowTables);
        }
        Err(DbError::Parse(format!(
            "unsupported statement near {:?}",
            self.peek()
        )))
    }

    fn create_table(&mut self) -> DbResult<Stmt> {
        self.next();
        self.expect_kw("TABLE")?;
        let if_not_exists = if self.kw("IF") {
            self.next();
            self.expect_kw("NOT")?;
            self.expect_kw("EXISTS")?;
            true
        } else {
            false
        };
        let name = self.ident()?;
        self.expect_sym("(")?;
        let mut cols = Vec::new();
        loop {
            let cname = self.ident()?;
            let tyname = self.ident()?;
            let ty = Type::parse(&tyname).ok_or_else(|| {
                DbError::Parse(format!("unknown type '{}'", tyname))
            })?;
            let mut primary = false;
            if self.kw("PRIMARY") {
                self.next();
                self.expect_kw("KEY")?;
                primary = true;
            }
            cols.push(ColDef { name: cname, ty, primary });
            if self.eat_sym(",") {
                continue;
            }
            break;
        }
        self.expect_sym(")")?;
        Ok(Stmt::CreateTable { name, cols, if_not_exists })
    }

    fn eat_sym(&mut self, s: &str) -> bool {
        if matches!(self.peek(), Tok::Sym(x) if x == s) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn insert(&mut self) -> DbResult<Stmt> {
        self.next();
        self.expect_kw("INTO")?;
        let table = self.ident()?;
        self.expect_kw("VALUES")?;
        let mut values = Vec::new();
        loop {
            self.expect_sym("(")?;
            let mut row = Vec::new();
            loop {
                row.push(self.literal()?);
                if self.eat_sym(",") {
                    continue;
                }
                break;
            }
            self.expect_sym(")")?;
            values.push(row);
            if self.eat_sym(",") {
                continue;
            }
            break;
        }
        Ok(Stmt::Insert { table, values })
    }

    fn literal(&mut self) -> DbResult<Value> {
        if self.eat_sym("-") {
            return match self.next() {
                Tok::Int(i) => Ok(Value::Int(-i)),
                Tok::Num(f) => Ok(Value::Float(-f)),
                t => Err(DbError::Parse(format!("expected number, got {:?}", t))),
            };
        }
        match self.next() {
            Tok::Int(i) => Ok(Value::Int(i)),
            Tok::Num(f) => Ok(Value::Float(f)),
            Tok::Str(s) => Ok(Value::Text(s)),
            Tok::Ident(s) if s.eq_ignore_ascii_case("NULL") => Ok(Value::Null),
            Tok::Ident(s) if s.eq_ignore_ascii_case("TRUE") => Ok(Value::Bool(true)),
            Tok::Ident(s) if s.eq_ignore_ascii_case("FALSE") => Ok(Value::Bool(false)),
            t => Err(DbError::Parse(format!("expected literal, got {:?}", t))),
        }
    }

    fn select(&mut self) -> DbResult<Stmt> {
        self.next();
        let mut star = false;
        let mut columns = Vec::new();
        if self.eat_sym("*") {
            star = true;
        } else {
            loop {
                columns.push(self.ident()?);
                if self.eat_sym(",") {
                    continue;
                }
                break;
            }
        }
        self.expect_kw("FROM")?;
        let table = self.ident()?;
        let selection = self.where_clause()?;
        let mut order = None;
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            let col = self.ident()?;
            let asc = if self.eat_kw("DESC") { false } else { true };
            order = Some((col, asc));
        }
        let mut limit = None;
        if self.eat_kw("LIMIT") {
            match self.next() {
                Tok::Int(n) if n >= 0 => limit = Some(n as u64),
                t => return Err(DbError::Parse(format!("bad LIMIT {:?}", t))),
            }
        }
        Ok(Stmt::Select { table, columns, star, selection, order, limit })
    }

    fn where_clause(&mut self) -> DbResult<Option<ExprAst>> {
        if self.eat_kw("WHERE") {
            Ok(Some(self.expr()?))
        } else {
            Ok(None)
        }
    }

    fn update(&mut self) -> DbResult<Stmt> {
        self.next();
        let table = self.ident()?;
        self.expect_kw("SET")?;
        let mut sets = Vec::new();
        loop {
            let col = self.ident()?;
            self.expect_sym("=")?;
            let e = self.expr()?;
            sets.push((col, e));
            if self.eat_sym(",") {
                continue;
            }
            break;
        }
        let selection = self.where_clause()?;
        Ok(Stmt::Update { table, sets, selection })
    }

    fn expr(&mut self) -> DbResult<ExprAst> {
        self.or_expr()
    }

    fn or_expr(&mut self) -> DbResult<ExprAst> {
        let mut l = self.and_expr()?;
        while self.eat_kw("OR") {
            let r = self.and_expr()?;
            l = ExprAst::Or(Box::new(l), Box::new(r));
        }
        Ok(l)
    }

    fn and_expr(&mut self) -> DbResult<ExprAst> {
        let mut l = self.not_expr()?;
        while self.eat_kw("AND") {
            let r = self.not_expr()?;
            l = ExprAst::And(Box::new(l), Box::new(r));
        }
        Ok(l)
    }

    fn not_expr(&mut self) -> DbResult<ExprAst> {
        if self.eat_kw("NOT") {
            let e = self.not_expr()?;
            return Ok(ExprAst::Not(Box::new(e)));
        }
        self.cmp_expr()
    }

    fn cmp_expr(&mut self) -> DbResult<ExprAst> {
        let l = self.add_expr()?;
        let op = match self.peek() {
            Tok::Sym(s) => match s.as_str() {
                "=" => Some(CmpOp::Eq),
                "!=" | "<>" => Some(CmpOp::Ne),
                "<" => Some(CmpOp::Lt),
                "<=" => Some(CmpOp::Le),
                ">" => Some(CmpOp::Gt),
                ">=" => Some(CmpOp::Ge),
                _ => None,
            },
            _ => None,
        };
        if let Some(op) = op {
            self.pos += 1;
            let r = self.add_expr()?;
            return Ok(ExprAst::Cmp { op, l: Box::new(l), r: Box::new(r) });
        }
        Ok(l)
    }

    fn add_expr(&mut self) -> DbResult<ExprAst> {
        let mut l = self.mul_expr()?;
        loop {
            let op = match self.peek() {
                Tok::Sym(s) if s == "+" => ArithOp::Add,
                Tok::Sym(s) if s == "-" => ArithOp::Sub,
                _ => break,
            };
            self.pos += 1;
            let r = self.mul_expr()?;
            l = ExprAst::Arith { op, l: Box::new(l), r: Box::new(r) };
        }
        Ok(l)
    }

    fn mul_expr(&mut self) -> DbResult<ExprAst> {
        let mut l = self.unary()?;
        loop {
            let op = match self.peek() {
                Tok::Sym(s) if s == "*" => ArithOp::Mul,
                Tok::Sym(s) if s == "/" => ArithOp::Div,
                _ => break,
            };
            self.pos += 1;
            let r = self.unary()?;
            l = ExprAst::Arith { op, l: Box::new(l), r: Box::new(r) };
        }
        Ok(l)
    }

    fn unary(&mut self) -> DbResult<ExprAst> {
        if self.eat_sym("-") {
            let e = self.unary()?;
            return Ok(ExprAst::Arith {
                op: ArithOp::Sub,
                l: Box::new(ExprAst::Lit(Value::Int(0))),
                r: Box::new(e),
            });
        }
        self.atom()
    }

    fn atom(&mut self) -> DbResult<ExprAst> {
        if self.eat_sym("(") {
            let e = self.expr()?;
            self.expect_sym(")")?;
            return Ok(e);
        }
        match self.next() {
            Tok::Ident(name) => {
                if name.eq_ignore_ascii_case("NULL") {
                    Ok(ExprAst::Lit(Value::Null))
                } else if name.eq_ignore_ascii_case("TRUE") {
                    Ok(ExprAst::Lit(Value::Bool(true)))
                } else if name.eq_ignore_ascii_case("FALSE") {
                    Ok(ExprAst::Lit(Value::Bool(false)))
                } else {
                    Ok(ExprAst::Col(name))
                }
            }
            Tok::Int(i) => Ok(ExprAst::Lit(Value::Int(i))),
            Tok::Num(f) => Ok(ExprAst::Lit(Value::Float(f))),
            Tok::Str(s) => Ok(ExprAst::Lit(Value::Text(s))),
            t => Err(DbError::Parse(format!("unexpected token {:?}", t))),
        }
    }
}
