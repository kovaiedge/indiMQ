use alloc::string::String;
use bytes::Bytes;
use core::{fmt, ops::Deref};

use crate::Error;

/// Cheaply clonable, UTF-8 validated string backed by [`Bytes`].
///
/// Decoded topics share the receive buffer's allocation, so cloning a topic
/// for many subscribers is a reference-count bump.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct Str(Bytes);

// Must hash exactly like `str` so `HashMap<Str, _>::get(&str)` works
// (the `Borrow<str>` contract).
impl core::hash::Hash for Str {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.as_str().hash(state)
    }
}

impl Str {
    pub fn try_from_bytes(b: Bytes) -> Result<Str, Error> {
        let s = core::str::from_utf8(&b).map_err(|_| Error::InvalidUtf8)?;
        // MQTT forbids U+0000 in strings.
        if s.as_bytes().contains(&0) {
            return Err(Error::InvalidUtf8);
        }
        Ok(Str(b))
    }
    pub const fn from_static(s: &'static str) -> Str {
        Str(Bytes::from_static(s.as_bytes()))
    }
    pub fn as_str(&self) -> &str {
        // SAFETY: every constructor validates UTF-8.
        unsafe { core::str::from_utf8_unchecked(&self.0) }
    }
    pub fn into_bytes(self) -> Bytes {
        self.0
    }
}

impl Deref for Str {
    type Target = str;
    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for Str {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl core::borrow::Borrow<str> for Str {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl From<String> for Str {
    fn from(s: String) -> Str {
        Str(Bytes::from(s.into_bytes()))
    }
}

impl From<&str> for Str {
    fn from(s: &str) -> Str {
        Str(Bytes::copy_from_slice(s.as_bytes()))
    }
}

impl fmt::Debug for Str {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl fmt::Display for Str {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Control characters (U+0001..U+001F, U+007F..U+009F) that the spec says
/// topics SHOULD NOT contain; rejecting them keeps them out of logs and
/// HTTP headers.
#[inline]
pub fn has_control_chars(s: &str) -> bool {
    s.chars().any(|c| matches!(c as u32, 0x01..=0x1F | 0x7F..=0x9F))
}

/// A topic name a client may publish to: non-empty, no wildcards.
pub fn valid_topic(t: &str) -> bool {
    !t.is_empty() && t.len() <= 65_535 && !t.contains(['+', '#']) && !has_control_chars(t)
}

/// A topic filter: `+` must fill a whole level, `#` must be the last level.
pub fn valid_filter(f: &str) -> bool {
    if f.is_empty() || has_control_chars(f) {
        return false;
    }
    let mut levels = f.split('/').peekable();
    while let Some(l) = levels.next() {
        if l.contains('#') && (l != "#" || levels.peek().is_some()) {
            return false;
        }
        if l.contains('+') && l != "+" {
            return false;
        }
    }
    true
}

/// Does `topic` match `filter`? Follows the spec rule that wildcards at the
/// first level never match topics starting with `$`.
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
    fn filter_validation() {
        assert!(valid_filter("a/+/c"));
        assert!(valid_filter("#"));
        assert!(valid_filter("a/#"));
        assert!(!valid_filter("a/#/c"));
        assert!(!valid_filter("a/b#"));
        assert!(!valid_filter("a+/b"));
    }

    #[test]
    fn hash_matches_str() {
        let mut m = std::collections::HashMap::new();
        m.insert(Str::from("a/b"), 1);
        assert_eq!(m.get("a/b"), Some(&1));
    }

    #[test]
    fn matching() {
        assert!(matches("a/+/c", "a/b/c"));
        assert!(matches("a/#", "a"));
        assert!(matches("a/#", "a/b/c"));
        assert!(!matches("a/+", "a/b/c"));
        assert!(!matches("#", "$SYS/x"));
        assert!(matches("$SYS/#", "$SYS/x"));
        assert!(matches("+/+", "/a"));
    }
}
