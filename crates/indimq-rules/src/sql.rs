//! A small SQL dialect for message rules:
//!
//! ```sql
//! SELECT clientid, payload.temp AS t, payload.tags[0] AS first_tag
//! FROM "plant/+/chiller/+/data", "$events/client_connected"
//! WHERE payload.temp > 12 AND NOT starts_with(clientid, 'test')
//! ```
//!
//! Parsed once into an expression tree; evaluated against
//! `serde_json::Value`s.

use std::fmt;

use serde_json::{Map, Number, Value};

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Lit(Value),
    Var(String),
    Field(Box<Expr>, String),
    Index(Box<Expr>, Box<Expr>),
    Unary(UnOp, Box<Expr>),
    Binary(BinOp, Box<Expr>, Box<Expr>),
    Call(String, Vec<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum UnOp {
    Not,
    Neg,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BinOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Select {
    Star,
    Fields(Vec<(Expr, String)>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Statement {
    pub select: Select,
    pub from: Vec<String>,
    pub filter: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParseError(pub String);

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for ParseError {}

fn err<T>(m: impl Into<String>) -> Result<T, ParseError> {
    Err(ParseError(m.into()))
}

// ------------------------------------------------------------------ lexer

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Kw(&'static str),
    Num(f64),
    Str(String),
    Quoted(String),
    Sym(&'static str),
}

const KEYWORDS: &[&str] = &["SELECT", "FROM", "WHERE", "AS", "AND", "OR", "NOT", "TRUE", "FALSE", "NULL"];
const SYMBOLS: &[&str] = &["<=", ">=", "!=", "<>", "==", ",", ".", "(", ")", "[", "]", "*", "+", "-", "/", "%", "=", "<", ">"];

fn lex(src: &str) -> Result<Vec<Tok>, ParseError> {
    let b = src.as_bytes();
    let mut i = 0;
    let mut out = Vec::new();
    'outer: while i < b.len() {
        // Work on chars, not bytes: rule text may contain any UTF-8.
        let c = src[i..].chars().next().unwrap_or('\0');
        if c.is_whitespace() {
            i += c.len_utf8();
            continue;
        }
        if c == '-' && b.get(i + 1) == Some(&b'-') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if c == '\'' || c == '"' {
            let mut s = String::new();
            i += 1;
            loop {
                match src[i..].chars().next() {
                    None => return err("unterminated string"),
                    Some(ch) if ch == c => {
                        // Doubled quote = escaped quote.
                        if src[i + 1..].starts_with(c) {
                            s.push(c);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    Some(ch) => {
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
            }
            out.push(if c == '\'' { Tok::Str(s) } else { Tok::Quoted(s) });
            continue;
        }
        if c.is_ascii_digit() {
            let start = i;
            while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.' || b[i] == b'e' || b[i] == b'E') {
                i += 1;
            }
            let n: f64 = src[start..i].parse().map_err(|_| ParseError(format!("bad number '{}'", &src[start..i])))?;
            out.push(Tok::Num(n));
            continue;
        }
        if c.is_alphabetic() || c == '_' || c == '$' {
            let start = i;
            while let Some(ch) = src[i..].chars().next().filter(|ch| ch.is_alphanumeric() || *ch == '_' || *ch == '$') {
                i += ch.len_utf8();
            }
            let w = &src[start..i];
            let up = w.to_ascii_uppercase();
            match KEYWORDS.iter().find(|k| **k == up) {
                Some(k) => out.push(Tok::Kw(k)),
                None => out.push(Tok::Ident(w.to_string())),
            }
            continue;
        }
        for s in SYMBOLS {
            if src[i..].starts_with(s) {
                out.push(Tok::Sym(s));
                i += s.len();
                continue 'outer;
            }
        }
        return err(format!("unexpected character '{c}' at {i}"));
    }
    Ok(out)
}

// ----------------------------------------------------------------- parser

struct P {
    t: Vec<Tok>,
    i: usize,
}

impl P {
    fn peek(&self) -> Option<&Tok> {
        self.t.get(self.i)
    }
    fn next(&mut self) -> Option<Tok> {
        let t = self.t.get(self.i).cloned();
        self.i += 1;
        t
    }
    fn eat_kw(&mut self, k: &str) -> bool {
        if matches!(self.peek(), Some(Tok::Kw(x)) if *x == k) {
            self.i += 1;
            true
        } else {
            false
        }
    }
    fn eat_sym(&mut self, s: &str) -> bool {
        if matches!(self.peek(), Some(Tok::Sym(x)) if *x == s) {
            self.i += 1;
            true
        } else {
            false
        }
    }
    fn expect_sym(&mut self, s: &str) -> Result<(), ParseError> {
        if self.eat_sym(s) {
            Ok(())
        } else {
            err(format!("expected '{s}', found {:?}", self.peek()))
        }
    }

    fn statement(&mut self) -> Result<Statement, ParseError> {
        if !self.eat_kw("SELECT") {
            return err("expected SELECT");
        }
        let select = if self.eat_sym("*") {
            Select::Star
        } else {
            let mut fields = Vec::new();
            loop {
                let e = self.expr(0)?;
                let alias = if self.eat_kw("AS") {
                    match self.next() {
                        Some(Tok::Ident(a)) | Some(Tok::Quoted(a)) => a,
                        t => return err(format!("expected alias after AS, found {t:?}")),
                    }
                } else {
                    match &e {
                        Expr::Var(v) => v.clone(),
                        Expr::Field(_, k) => k.clone(),
                        _ => format!("expr{}", fields.len() + 1),
                    }
                };
                fields.push((e, alias));
                if !self.eat_sym(",") {
                    break;
                }
            }
            Select::Fields(fields)
        };
        if !self.eat_kw("FROM") {
            return err("expected FROM");
        }
        let mut from = Vec::new();
        loop {
            match self.next() {
                Some(Tok::Quoted(f)) | Some(Tok::Str(f)) => from.push(f),
                t => return err(format!("expected quoted topic filter after FROM, found {t:?}")),
            }
            if !self.eat_sym(",") {
                break;
            }
        }
        let filter = if self.eat_kw("WHERE") { Some(self.expr(0)?) } else { None };
        if let Some(t) = self.peek() {
            return err(format!("unexpected trailing token {t:?}"));
        }
        Ok(Statement { select, from, filter })
    }

    fn infix(&self) -> Option<(BinOp, u8)> {
        Some(match self.peek()? {
            Tok::Kw("OR") => (BinOp::Or, 1),
            Tok::Kw("AND") => (BinOp::And, 2),
            Tok::Sym("=") | Tok::Sym("==") => (BinOp::Eq, 4),
            Tok::Sym("!=") | Tok::Sym("<>") => (BinOp::Ne, 4),
            Tok::Sym("<") => (BinOp::Lt, 4),
            Tok::Sym("<=") => (BinOp::Le, 4),
            Tok::Sym(">") => (BinOp::Gt, 4),
            Tok::Sym(">=") => (BinOp::Ge, 4),
            Tok::Sym("+") => (BinOp::Add, 5),
            Tok::Sym("-") => (BinOp::Sub, 5),
            Tok::Sym("*") => (BinOp::Mul, 6),
            Tok::Sym("/") => (BinOp::Div, 6),
            Tok::Sym("%") => (BinOp::Mod, 6),
            _ => return None,
        })
    }

    fn expr(&mut self, min: u8) -> Result<Expr, ParseError> {
        let mut lhs = self.prefix()?;
        while let Some((op, prec)) = self.infix() {
            if prec <= min {
                break;
            }
            self.i += 1;
            let rhs = self.expr(prec)?;
            lhs = Expr::Binary(op, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn prefix(&mut self) -> Result<Expr, ParseError> {
        let e = match self.next() {
            Some(Tok::Kw("NOT")) => return Ok(Expr::Unary(UnOp::Not, Box::new(self.expr(3)?))),
            Some(Tok::Sym("-")) => return Ok(Expr::Unary(UnOp::Neg, Box::new(self.expr(7)?))),
            Some(Tok::Sym("(")) => {
                let e = self.expr(0)?;
                self.expect_sym(")")?;
                e
            }
            Some(Tok::Num(n)) => Expr::Lit(num(n)),
            Some(Tok::Str(s)) => Expr::Lit(Value::String(s)),
            Some(Tok::Kw("TRUE")) => Expr::Lit(Value::Bool(true)),
            Some(Tok::Kw("FALSE")) => Expr::Lit(Value::Bool(false)),
            Some(Tok::Kw("NULL")) => Expr::Lit(Value::Null),
            Some(Tok::Ident(name)) | Some(Tok::Quoted(name)) => {
                if self.eat_sym("(") {
                    let mut args = Vec::new();
                    if !self.eat_sym(")") {
                        loop {
                            args.push(self.expr(0)?);
                            if self.eat_sym(")") {
                                break;
                            }
                            self.expect_sym(",")?;
                        }
                    }
                    let lname = name.to_ascii_lowercase();
                    if !FUNCTIONS.contains(&lname.as_str()) {
                        return err(format!("unknown function '{name}'"));
                    }
                    Expr::Call(lname, args)
                } else {
                    Expr::Var(name)
                }
            }
            t => return err(format!("unexpected token {t:?}")),
        };
        self.postfix(e)
    }

    fn postfix(&mut self, mut e: Expr) -> Result<Expr, ParseError> {
        loop {
            if self.eat_sym(".") {
                match self.next() {
                    Some(Tok::Ident(k)) | Some(Tok::Quoted(k)) => e = Expr::Field(Box::new(e), k),
                    Some(Tok::Kw(k)) => e = Expr::Field(Box::new(e), k.to_ascii_lowercase()),
                    t => return err(format!("expected field name after '.', found {t:?}")),
                }
            } else if self.eat_sym("[") {
                let idx = self.expr(0)?;
                self.expect_sym("]")?;
                e = Expr::Index(Box::new(e), Box::new(idx));
            } else {
                return Ok(e);
            }
        }
    }
}

/// The parser is recursive; bound nesting so hostile rule text (e.g. from
/// an admin API in future) can't exhaust the stack.
fn check_depth(src: &str) -> Result<(), ParseError> {
    let mut depth = 0i32;
    for c in src.chars() {
        match c {
            '(' | '[' => depth += 1,
            ')' | ']' => depth -= 1,
            _ => {}
        }
        if depth > 64 {
            return err("expression nested too deeply (max 64)");
        }
    }
    Ok(())
}

pub fn parse(sql: &str) -> Result<Statement, ParseError> {
    check_depth(sql)?;
    P { t: lex(sql)?, i: 0 }.statement()
}

/// Parse a standalone expression (used for `${...}` templates).
pub fn parse_expr(src: &str) -> Result<Expr, ParseError> {
    check_depth(src)?;
    let mut p = P { t: lex(src)?, i: 0 };
    let e = p.expr(0)?;
    if let Some(t) = p.peek() {
        return err(format!("unexpected trailing token {t:?}"));
    }
    Ok(e)
}

fn num(n: f64) -> Value {
    if n.fract() == 0.0 && n.abs() < 9e15 {
        Value::from(n as i64)
    } else {
        Number::from_f64(n).map(Value::Number).unwrap_or(Value::Null)
    }
}

// --------------------------------------------------------------- evaluator

pub const FUNCTIONS: &[&str] = &[
    "lower",
    "upper",
    "concat",
    "len",
    "abs",
    "round",
    "floor",
    "ceil",
    "sqrt",
    "min",
    "max",
    "str",
    "num",
    "coalesce",
    "contains",
    "starts_with",
    "ends_with",
    "split",
    "substr",
    "json_encode",
    "json_decode",
    "now_ms",
    "is_null",
    "replace",
    "sp_metric",
];

/// Resolves variables for the evaluator.
pub trait Scope {
    fn var(&self, name: &str) -> Value;
}

pub fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64() != Some(0.0),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        Value::Bool(b) => Some(*b as u8 as f64),
        _ => None,
    }
}

fn to_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        v => v.to_string(),
    }
}

fn cmp(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        _ => as_f64(a)?.partial_cmp(&as_f64(b)?),
    }
}

fn eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(_), _) | (_, Value::Number(_)) => match (as_f64(a), as_f64(b)) {
            (Some(x), Some(y)) => x == y,
            _ => false,
        },
        _ => a == b,
    }
}

pub fn eval(e: &Expr, s: &dyn Scope) -> Value {
    match e {
        Expr::Lit(v) => v.clone(),
        Expr::Var(n) => s.var(n),
        Expr::Field(base, k) => match eval(base, s) {
            Value::Object(mut m) => m.remove(k).unwrap_or(Value::Null),
            _ => Value::Null,
        },
        Expr::Index(base, i) => {
            let b = eval(base, s);
            let i = eval(i, s);
            match (b, i) {
                (Value::Array(mut a), i) => {
                    let Some(n) = as_f64(&i) else {
                        return Value::Null;
                    };
                    let len = a.len() as i64;
                    let mut n = n as i64;
                    if n < 0 {
                        n += len;
                    }
                    if n >= 0 && n < len {
                        a.swap_remove(n as usize)
                    } else {
                        Value::Null
                    }
                }
                (Value::Object(mut m), Value::String(k)) => m.remove(&k).unwrap_or(Value::Null),
                _ => Value::Null,
            }
        }
        Expr::Unary(UnOp::Not, x) => Value::Bool(!truthy(&eval(x, s))),
        Expr::Unary(UnOp::Neg, x) => as_f64(&eval(x, s)).map(|n| num(-n)).unwrap_or(Value::Null),
        Expr::Binary(op, a, b) => {
            // Short-circuit logic first.
            match op {
                BinOp::And => return Value::Bool(truthy(&eval(a, s)) && truthy(&eval(b, s))),
                BinOp::Or => return Value::Bool(truthy(&eval(a, s)) || truthy(&eval(b, s))),
                _ => {}
            }
            let (x, y) = (eval(a, s), eval(b, s));
            use std::cmp::Ordering::*;
            match op {
                BinOp::Eq => Value::Bool(eq(&x, &y)),
                BinOp::Ne => Value::Bool(!eq(&x, &y)),
                BinOp::Lt => Value::Bool(cmp(&x, &y) == Some(Less)),
                BinOp::Le => Value::Bool(matches!(cmp(&x, &y), Some(Less | Equal))),
                BinOp::Gt => Value::Bool(cmp(&x, &y) == Some(Greater)),
                BinOp::Ge => Value::Bool(matches!(cmp(&x, &y), Some(Greater | Equal))),
                BinOp::Add => match (&x, &y) {
                    (Value::String(p), q) => Value::String(format!("{p}{}", to_text(q))),
                    (p, Value::String(q)) => Value::String(format!("{}{q}", to_text(p))),
                    _ => arith(&x, &y, |p, q| Some(p + q)),
                },
                BinOp::Sub => arith(&x, &y, |p, q| Some(p - q)),
                BinOp::Mul => arith(&x, &y, |p, q| Some(p * q)),
                BinOp::Div => arith(&x, &y, |p, q| (q != 0.0).then_some(p / q)),
                BinOp::Mod => arith(&x, &y, |p, q| (q != 0.0).then_some(p % q)),
                BinOp::And | BinOp::Or => unreachable!(),
            }
        }
        Expr::Call(f, args) => call(f, &args.iter().map(|a| eval(a, s)).collect::<Vec<_>>()),
    }
}

fn arith(x: &Value, y: &Value, f: impl Fn(f64, f64) -> Option<f64>) -> Value {
    match (as_f64(x), as_f64(y)) {
        (Some(p), Some(q)) => f(p, q).map(num).unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

fn call(f: &str, a: &[Value]) -> Value {
    let arg = |i: usize| a.get(i).cloned().unwrap_or(Value::Null);
    let text = |i: usize| to_text(&arg(i));
    let n = |i: usize| as_f64(&arg(i));
    let math = |g: fn(f64) -> f64| n(0).map(|x| num(g(x))).unwrap_or(Value::Null);
    match f {
        "lower" => Value::String(text(0).to_lowercase()),
        "upper" => Value::String(text(0).to_uppercase()),
        "concat" => Value::String(a.iter().map(to_text).collect()),
        "len" => match arg(0) {
            Value::String(s) => Value::from(s.chars().count()),
            Value::Array(v) => Value::from(v.len()),
            Value::Object(m) => Value::from(m.len()),
            _ => Value::Null,
        },
        "abs" => math(f64::abs),
        "floor" => math(f64::floor),
        "ceil" => math(f64::ceil),
        "sqrt" => math(f64::sqrt),
        "round" => {
            let digits = n(1).unwrap_or(0.0) as i32;
            let p = 10f64.powi(digits);
            n(0).map(|x| num((x * p).round() / p)).unwrap_or(Value::Null)
        }
        "min" => a.iter().filter_map(as_f64).reduce(f64::min).map(num).unwrap_or(Value::Null),
        "max" => a.iter().filter_map(as_f64).reduce(f64::max).map(num).unwrap_or(Value::Null),
        "str" => Value::String(text(0)),
        "num" => n(0).map(num).unwrap_or(Value::Null),
        "coalesce" => a.iter().find(|v| !v.is_null()).cloned().unwrap_or(Value::Null),
        "contains" => Value::Bool(match arg(0) {
            Value::Array(v) => v.iter().any(|x| eq(x, &arg(1))),
            v => to_text(&v).contains(&text(1)),
        }),
        "starts_with" => Value::Bool(text(0).starts_with(&text(1))),
        "ends_with" => Value::Bool(text(0).ends_with(&text(1))),
        "split" => Value::Array(text(0).split(&text(1)).map(|s| Value::String(s.into())).collect()),
        "replace" => Value::String(text(0).replace(&text(1), &text(2))),
        "substr" => {
            let s: Vec<char> = text(0).chars().collect();
            let start = (n(1).unwrap_or(0.0).max(0.0) as usize).min(s.len());
            let len = n(2).map(|l| l.max(0.0) as usize).unwrap_or(s.len());
            Value::String(s[start..(start + len).min(s.len())].iter().collect())
        }
        "json_encode" => Value::String(arg(0).to_string()),
        "json_decode" => serde_json::from_str(&text(0)).unwrap_or(Value::Null),
        "now_ms" => Value::from(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)),
        "is_null" => Value::Bool(arg(0).is_null()),
        // sp_metric(payload, 'Temperature') -> value of that Sparkplug metric
        "sp_metric" => {
            let name = text(1);
            arg(0)
                .get("metrics")
                .and_then(|m| m.as_array())
                .and_then(|ms| ms.iter().find(|m| m.get("name").and_then(|n| n.as_str()) == Some(&name)))
                .and_then(|m| m.get("value").cloned())
                .unwrap_or(Value::Null)
        }
        _ => Value::Null,
    }
}

/// Evaluate the SELECT list into an object.
pub fn project(fields: &[(Expr, String)], s: &dyn Scope) -> Map<String, Value> {
    fields.iter().map(|(e, alias)| (alias.clone(), eval(e, s))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct S(Value);
    impl Scope for S {
        fn var(&self, n: &str) -> Value {
            self.0.get(n).cloned().unwrap_or(Value::Null)
        }
    }

    fn ev(src: &str, ctx: Value) -> Value {
        eval(&parse_expr(src).unwrap(), &S(ctx))
    }

    #[test]
    fn parses_statement() {
        let st = parse(r#"SELECT clientid, payload.temp AS t FROM "a/+/b", '$events/client_connected' WHERE payload.temp > 12 -- comment"#).unwrap();
        assert_eq!(st.from, vec!["a/+/b", "$events/client_connected"]);
        let Select::Fields(f) = &st.select else { panic!() };
        assert_eq!(f[0].1, "clientid");
        assert_eq!(f[1].1, "t");
        assert!(st.filter.is_some());
        assert_eq!(parse(r#"select * from "x/#""#).unwrap().select, Select::Star);
    }

    #[test]
    fn precedence_and_logic() {
        let c = json!({"payload": {"a": 3, "b": 4, "tags": ["x", "y"], "s": "Hello"}, "clientid": "dev-7"});
        assert_eq!(ev("1 + 2 * 3", c.clone()), json!(7));
        assert_eq!(ev("(1 + 2) * 3", c.clone()), json!(9));
        assert_eq!(ev("payload.a > 2 AND payload.b < 5", c.clone()), json!(true));
        assert_eq!(ev("payload.a > 5 OR NOT payload.b = 4", c.clone()), json!(false));
        assert_eq!(ev("payload.tags[1]", c.clone()), json!("y"));
        assert_eq!(ev("payload.tags[-1]", c.clone()), json!("y"));
        assert_eq!(ev("payload.missing.deep", c.clone()), Value::Null);
        assert_eq!(ev("lower(payload.s) + '!'", c.clone()), json!("hello!"));
        assert_eq!(ev("split(clientid, '-')[1]", c.clone()), json!("7"));
        assert_eq!(ev("round(10 / 3, 2)", c.clone()), json!(3.33));
        assert_eq!(ev("payload.a = '3'", c.clone()), json!(true));
        assert_eq!(ev("-payload.a", c), json!(-3));
    }

    #[test]
    fn errors() {
        assert!(parse("SELECT FROM x").is_err());
        assert!(parse(r#"SELECT nope(1) FROM "x""#).is_err());
        assert!(parse(r#"SELECT a FROM "x" WHERE"#).is_err());
        assert!(parse(r#"SELECT a FROM x"#).is_err());
    }
}
