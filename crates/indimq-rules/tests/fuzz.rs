//! The SQL parser/evaluator never panics on arbitrary rule text.

use indimq_rules::sql::{eval, parse, parse_expr, Scope};
use serde_json::{json, Value};

struct S;
impl Scope for S {
    fn var(&self, _: &str) -> Value {
        json!({"a": [1, 2, {"b": "x"}], "n": -3.5, "s": "str"})
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

#[test]
fn parser_never_panics() {
    let toks = [
        "SELECT",
        "FROM",
        "WHERE",
        "AS",
        "AND",
        "OR",
        "NOT",
        "*",
        ",",
        ".",
        "(",
        ")",
        "[",
        "]",
        "+",
        "-",
        "/",
        "%",
        "=",
        "<",
        ">=",
        "!=",
        "'s'",
        "\"t/#\"",
        "1",
        "2.5",
        "1e999",
        "payload",
        "a",
        "x",
        "lower",
        "split",
        "substr",
        "round",
        "sp_metric",
        "json_decode",
        "TRUE",
        "NULL",
        "--c\n",
        "'",
        "\"",
        "é",
    ];
    let mut r = Rng(99);
    for _ in 0..50_000 {
        let n = 1 + (r.next() % 14) as usize;
        let src: Vec<&str> = (0..n).map(|_| toks[(r.next() as usize) % toks.len()]).collect();
        let src = src.join(" ");
        if let Ok(st) = parse(&src) {
            if let Some(w) = &st.filter {
                let _ = eval(w, &S);
            }
        }
        if let Ok(e) = parse_expr(&src) {
            let _ = eval(&e, &S);
        }
    }
    // Deep nesting is rejected, not a stack overflow.
    let deep = format!("{}1{}", "(".repeat(100_000), ")".repeat(100_000));
    assert!(parse_expr(&deep).is_err());
    assert!(parse_expr("((((1))))").is_ok());
}
