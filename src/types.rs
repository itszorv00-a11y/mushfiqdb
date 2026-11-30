//! Values, column types, rows, and the database error type.

use crate::bytesio::{put_bytes, put_f64, put_i64, put_str, put_u16, put_u32, put_u8, Reader};
use std::fmt;

#[derive(Debug, Clone, PartialEq)]
pub enum DbError {
    Parse(String),
    Bind(String),
    Exec(String),
    WriteConflict,
    RowTooLarge,
    Corrupt(String),
    Io(String),
    NotLeader(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::Parse(m) => write!(f, "parse error: {}", m),
            DbError::Bind(m) => write!(f, "bind error: {}", m),
            DbError::Exec(m) => write!(f, "exec error: {}", m),
            DbError::WriteConflict => {
                write!(f, "write conflict: row modified by a newer transaction")
            }
            DbError::RowTooLarge => write!(f, "row too large for a single page"),
            DbError::Corrupt(m) => write!(f, "corruption: {}", m),
            DbError::Io(m) => write!(f, "io error: {}", m),
            DbError::NotLeader(m) => write!(f, "not leader; try {}", m),
        }
    }
}

impl std::error::Error for DbError {}

impl From<std::io::Error> for DbError {
    fn from(e: std::io::Error) -> Self {
        DbError::Io(e.to_string())
    }
}

pub type DbResult<T> = Result<T, DbError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    Int,
    Float,
    Text,
    Bool,
}

impl Type {
    pub fn name(&self) -> &'static str {
        match self {
            Type::Int => "INT",
            Type::Float => "FLOAT",
            Type::Text => "TEXT",
            Type::Bool => "BOOL",
        }
    }

    pub fn parse(s: &str) -> Option<Type> {
        match s.to_ascii_uppercase().as_str() {
            "INT" | "INTEGER" | "BIGINT" => Some(Type::Int),
            "FLOAT" | "DOUBLE" | "REAL" => Some(Type::Float),
            "TEXT" | "VARCHAR" | "STRING" => Some(Type::Text),
            "BOOL" | "BOOLEAN" => Some(Type::Bool),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
    Bool(bool),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "NULL",
            Value::Int(_) => "INT",
            Value::Float(_) => "FLOAT",
            Value::Text(_) => "TEXT",
            Value::Bool(_) => "BOOL",
        }
    }

    pub fn as_f64(&self) -> f64 {
        match self {
            Value::Int(i) => *i as f64,
            Value::Float(f) => *f,
            _ => 0.0,
        }
    }

    pub fn is_truthy(&self) -> DbResult<bool> {
        match self {
            Value::Bool(b) => Ok(*b),
            Value::Int(i) => Ok(*i != 0),
            Value::Null => Ok(false),
            v => Err(DbError::Exec(format!("{} is not a boolean", v.type_name()))),
        }
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Value::Null => put_u8(out, 0),
            Value::Int(i) => {
                put_u8(out, 1);
                put_i64(out, *i);
            }
            Value::Float(f) => {
                put_u8(out, 2);
                put_f64(out, *f);
            }
            Value::Text(s) => {
                put_u8(out, 3);
                put_str(out, s);
            }
            Value::Bool(b) => {
                put_u8(out, 4);
                put_u8(out, *b as u8);
            }
        }
    }

    pub fn decode(r: &mut Reader) -> DbResult<Value> {
        Ok(match r.u8()? {
            0 => Value::Null,
            1 => Value::Int(r.i64()?),
            2 => Value::Float(r.f64()?),
            3 => Value::Text(r.string()?),
            4 => Value::Bool(r.u8()? != 0),
            t => return Err(DbError::Corrupt(format!("unknown value tag {}", t))),
        })
    }

    /// Order-preserving encoding of a key value (primary key).
    pub fn encode_key(&self) -> DbResult<Vec<u8>> {
        let mut out = Vec::new();
        match self {
            Value::Int(i) => {
                put_u8(&mut out, 1);
                out.extend_from_slice(&(*i ^ i64::MIN).to_be_bytes());
            }
            Value::Text(s) => {
                put_u8(&mut out, 3);
                out.extend_from_slice(s.as_bytes());
            }
            v => {
                return Err(DbError::Bind(format!(
                    "{} cannot be used as a primary key",
                    v.type_name()
                )))
            }
        }
        Ok(out)
    }

    /// Length-delimited key encoding for composite index entries: the first
    /// component's extent is recoverable via [`decoded_key_len`], so a
    /// secondary column's bytes never bleed into the primary-key suffix.
    pub fn encode_key_delimited(&self) -> DbResult<Vec<u8>> {
        match self {
            Value::Int(i) => {
                let mut out = Vec::with_capacity(9);
                put_u8(&mut out, 1);
                out.extend_from_slice(&(*i ^ i64::MIN).to_be_bytes());
                Ok(out)
            }
            Value::Text(s) => {
                let mut out = Vec::with_capacity(5 + s.len());
                put_u8(&mut out, 3);
                put_u32(&mut out, s.len() as u32);
                out.extend_from_slice(s.as_bytes());
                Ok(out)
            }
            v => Err(DbError::Bind(format!(
                "{} cannot be indexed",
                v.type_name()
            ))),
        }
    }
}

/// Byte length of the first delimited component in a composite index key.
pub fn decoded_key_len(bytes: &[u8]) -> DbResult<usize> {
    match bytes.first() {
        Some(&1) if bytes.len() >= 9 => Ok(9),
        Some(&3) if bytes.len() >= 5 => {
            let n = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
            if bytes.len() >= 5 + n {
                Ok(5 + n)
            } else {
                Err(DbError::Corrupt("truncated text key".into()))
            }
        }
        _ => Err(DbError::Corrupt("bad index key".into())),
    }
}

pub fn decode_key(bytes: &[u8]) -> DbResult<Value> {
    if bytes.is_empty() {
        return Err(DbError::Corrupt("empty key".into()));
    }
    match bytes[0] {
        1 => {
            if bytes.len() != 9 {
                return Err(DbError::Corrupt("bad int key".into()));
            }
            let raw = i64::from_be_bytes(bytes[1..9].try_into().unwrap());
            Ok(Value::Int(raw ^ i64::MIN))
        }
        3 => Ok(Value::Text(
            String::from_utf8_lossy(&bytes[1..]).into_owned(),
        )),
        t => Err(DbError::Corrupt(format!("unknown key tag {}", t))),
    }
}

pub fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Int(x), Value::Float(y)) => (*x as f64).partial_cmp(y).unwrap_or(Ordering::Equal),
        (Value::Float(x), Value::Int(y)) => x.partial_cmp(&(*y as f64)).unwrap_or(Ordering::Equal),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        _ => Ordering::Equal,
    }
}

pub fn encode_row(row: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    put_u16(&mut out, row.len() as u16);
    for v in row {
        v.encode(&mut out);
    }
    out
}

pub fn decode_row(bytes: &[u8]) -> DbResult<Vec<Value>> {
    let mut r = Reader::new(bytes);
    let n = r.u16()? as usize;
    let mut row = Vec::with_capacity(n);
    for _ in 0..n {
        row.push(Value::decode(&mut r)?);
    }
    Ok(row)
}

pub fn encode_rows(rows: &[Vec<Value>]) -> Vec<u8> {
    let mut out = Vec::new();
    put_u16(&mut out, rows.len() as u16);
    for row in rows {
        put_bytes(&mut out, &encode_row(row));
    }
    out
}

pub fn decode_rows(bytes: &[u8]) -> DbResult<Vec<Vec<Value>>> {
    let mut r = Reader::new(bytes);
    let n = r.u16()? as usize;
    let mut rows = Vec::with_capacity(n);
    for _ in 0..n {
        let row_bytes = r.bytes()?;
        rows.push(decode_row(&row_bytes)?);
    }
    Ok(rows)
}

pub fn put_blob(v: &mut Vec<u8>, x: &[u8]) {
    put_bytes(v, x);
}
