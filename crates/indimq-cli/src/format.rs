//! How received messages are printed (`-v`, `-F`, `--json`).

use std::{
    io::Write,
    time::{SystemTime, UNIX_EPOCH},
};

use indimq_client::Message;

use crate::{Fail, Output, Res};

pub enum Printer {
    /// `-F` pieces.
    Format(Vec<Piece>, bool),
    Json(bool),
}

pub enum Piece {
    Text(String),
    Topic,
    Payload,
    Hex,
    Len,
    Qos,
    Retain,
    Iso,
    Unix,
    ContentType,
    ResponseTopic,
    UserProps,
}

impl Printer {
    pub fn new(o: &Output) -> Res<Printer> {
        if o.json {
            return Ok(Printer::Json(!o.no_eol));
        }
        let f = match (&o.format, o.verbose) {
            (Some(f), _) => f.clone(),
            (None, true) => "%t %p".into(),
            (None, false) => "%p".into(),
        };
        Ok(Printer::Format(parse(&f)?, !o.no_eol))
    }

    pub fn print(&self, w: &mut impl Write, m: &Message) -> std::io::Result<()> {
        match self {
            Printer::Json(eol) => {
                let mut v = serde_json::json!({
                    "tst": iso(now_ms()),
                    "topic": m.topic(),
                    "qos": m.qos() as u8,
                    "retain": m.retain(),
                    "payloadlen": m.payload().len(),
                });
                match m.payload_str() {
                    // JSON payloads are embedded as JSON, other text as a string.
                    Some(s) => v["payload"] = serde_json::from_str(s).unwrap_or_else(|_| s.into()),
                    None => v["payload_hex"] = hex(m.payload()).into(),
                }
                if let Some(ct) = m.content_type() {
                    v["content_type"] = ct.into();
                }
                if let Some(p) = m.properties().filter(|p| !p.user_properties.is_empty()) {
                    v["user_properties"] = p.user_properties.iter().map(|(k, v)| serde_json::json!([k.as_ref() as &str, v.as_ref() as &str])).collect();
                }
                write!(w, "{v}")?;
                if *eol {
                    writeln!(w)?;
                }
            }
            Printer::Format(pieces, eol) => {
                for p in pieces {
                    match p {
                        Piece::Text(t) => w.write_all(t.as_bytes())?,
                        Piece::Topic => w.write_all(m.topic().as_bytes())?,
                        Piece::Payload => w.write_all(m.payload())?,
                        Piece::Hex => w.write_all(hex(m.payload()).as_bytes())?,
                        Piece::Len => write!(w, "{}", m.payload().len())?,
                        Piece::Qos => write!(w, "{}", m.qos() as u8)?,
                        Piece::Retain => write!(w, "{}", u8::from(m.retain()))?,
                        Piece::Iso => w.write_all(iso(now_ms()).as_bytes())?,
                        Piece::Unix => write!(w, "{}", now_ms())?,
                        Piece::ContentType => w.write_all(m.content_type().unwrap_or("").as_bytes())?,
                        Piece::ResponseTopic => w.write_all(m.response_topic().unwrap_or("").as_bytes())?,
                        Piece::UserProps => {
                            let props = m.properties().map(|p| p.user_properties.as_slice()).unwrap_or(&[]);
                            let s: Vec<String> = props.iter().map(|(k, v)| format!("{}={}", k.as_ref() as &str, v.as_ref() as &str)).collect();
                            w.write_all(s.join(",").as_bytes())?;
                        }
                    }
                }
                if *eol {
                    writeln!(w)?;
                }
            }
        }
        Ok(())
    }
}

fn parse(f: &str) -> Res<Vec<Piece>> {
    let mut out = Vec::new();
    let mut text = String::new();
    let mut it = f.chars();
    while let Some(c) = it.next() {
        match c {
            '%' => {
                let p = match it.next() {
                    Some('t') => Piece::Topic,
                    Some('p') => Piece::Payload,
                    Some('x') => Piece::Hex,
                    Some('l') => Piece::Len,
                    Some('q') => Piece::Qos,
                    Some('r') => Piece::Retain,
                    Some('I') => Piece::Iso,
                    Some('U') => Piece::Unix,
                    Some('C') => Piece::ContentType,
                    Some('R') => Piece::ResponseTopic,
                    Some('P') => Piece::UserProps,
                    Some('%') => {
                        text.push('%');
                        continue;
                    }
                    other => return Err(Fail(1, format!("-F: unknown %{}", other.map(String::from).unwrap_or_default()))),
                };
                if !text.is_empty() {
                    out.push(Piece::Text(std::mem::take(&mut text)));
                }
                out.push(p);
            }
            '\\' => match it.next() {
                Some('n') => text.push('\n'),
                Some('t') => text.push('\t'),
                Some('\\') => text.push('\\'),
                Some(o) => {
                    text.push('\\');
                    text.push(o);
                }
                None => text.push('\\'),
            },
            c => text.push(c),
        }
    }
    if !text.is_empty() {
        out.push(Piece::Text(text));
    }
    Ok(out)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn now_ms() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis()
}

/// UTC, e.g. 2026-12-11T03:52:01.123Z.
pub fn iso(ms: u128) -> String {
    let secs = (ms / 1000) as i64;
    let (days, sod) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Howard Hinnant's civil-from-days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z", sod / 3600, sod % 3600 / 60, sod % 60, ms % 1000)
}

/// MQTT topic filter match (`+`, `#`), for `-T`.
pub fn matches(filter: &str, topic: &str) -> bool {
    if topic.starts_with('$') && (filter.starts_with('+') || filter.starts_with('#')) {
        return false;
    }
    let mut f = filter.split('/');
    let mut t = topic.split('/');
    loop {
        match (f.next(), t.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters() {
        assert!(matches("a/#", "a"));
        assert!(matches("a/#", "a/b/c"));
        assert!(matches("a/+/c", "a/b/c"));
        assert!(matches("a/+", "a/"));
        assert!(!matches("a/+", "a/b/c"));
        assert!(!matches("#", "$SYS/x"));
        assert!(matches("$SYS/#", "$SYS/x"));
        assert!(!matches("a/b", "a/b/c"));
    }

    #[test]
    fn iso_time() {
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso(1_796_936_812_123), "2026-12-10T21:06:52.123Z");
        assert_eq!(iso(951_782_400_000), "2000-02-29T00:00:00.000Z");
    }

    #[test]
    fn formats() {
        assert!(parse("%z").is_err());
        assert_eq!(parse("%t\\t%p %%").ok().unwrap().len(), 4);
    }
}
