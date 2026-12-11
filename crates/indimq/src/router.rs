//! Subscription trie with `+`, `#` and `$share/<group>/` support.
//!
//! Sessions are stored directly in the trie, so routing a publish is one
//! read-locked walk with no extra map lookups.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use indimq_codec::QoS;

use crate::session::Session;

/// Per-subscription delivery options kept in the trie.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SubEntry {
    pub qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub sub_id: Option<u32>,
}

impl SubEntry {
    #[cfg(test)]
    pub(crate) fn qos(qos: QoS) -> SubEntry {
        SubEntry { qos, no_local: false, retain_as_published: false, sub_id: None }
    }
}

type Entry = (Arc<Session>, SubEntry);

#[derive(Default)]
struct SubList {
    direct: Vec<Entry>,
    shared: HashMap<Box<str>, Group>,
}

#[derive(Default)]
struct Group {
    members: Vec<Entry>,
    next: AtomicUsize,
}

impl SubList {
    fn is_empty(&self) -> bool {
        self.direct.is_empty() && self.shared.is_empty()
    }

    fn insert(&mut self, s: &Arc<Session>, qos: SubEntry, group: Option<&str>) -> bool {
        let list = match group {
            None => &mut self.direct,
            Some(g) => &mut self.shared.entry(g.into()).or_default().members,
        };
        match list.iter_mut().find(|(x, _)| Arc::ptr_eq(x, s)) {
            Some(e) => {
                e.1 = qos;
                false
            }
            None => {
                list.push((s.clone(), qos));
                true
            }
        }
    }

    fn remove(&mut self, s: &Arc<Session>, group: Option<&str>) {
        match group {
            None => self.direct.retain(|(x, _)| !Arc::ptr_eq(x, s)),
            Some(g) => {
                if let Some(gr) = self.shared.get_mut(g) {
                    gr.members.retain(|(x, _)| !Arc::ptr_eq(x, s));
                    if gr.members.is_empty() {
                        self.shared.remove(g);
                    }
                }
            }
        }
    }

    #[inline]
    fn collect(&self, out: &mut Vec<Entry>) {
        out.extend(self.direct.iter().cloned());
        for g in self.shared.values() {
            // Round-robin, preferring connected members.
            let n = g.members.len();
            let start = g.next.fetch_add(1, Ordering::Relaxed);
            let pick = (0..n).map(|i| &g.members[(start + i) % n]).find(|(s, _)| s.connected.load(Ordering::Relaxed)).unwrap_or(&g.members[start % n]);
            out.push(pick.clone());
        }
    }
}

#[derive(Default)]
struct Node {
    children: HashMap<Box<str>, Node>,
    plus: Option<Box<Node>>,
    /// Subscriptions ending in `#` at this level.
    hash: SubList,
    /// Subscriptions ending exactly at this level.
    here: SubList,
}

impl Node {
    fn is_empty(&self) -> bool {
        self.children.is_empty() && self.plus.is_none() && self.hash.is_empty() && self.here.is_empty()
    }
}

#[derive(Default)]
pub(crate) struct Router {
    root: Node,
    count: usize,
}

/// Split `$share/group/filter` into (group, filter).
pub(crate) fn parse_shared(filter: &str) -> Option<(&str, &str)> {
    let rest = filter.strip_prefix("$share/")?;
    let (g, f) = rest.split_once('/')?;
    if g.is_empty() || f.is_empty() || g.contains(['+', '#']) {
        return None;
    }
    Some((g, f))
}

impl Router {
    pub(crate) fn len(&self) -> usize {
        self.count
    }

    pub(crate) fn subscribe(&mut self, filter: &str, s: &Arc<Session>, qos: SubEntry) {
        let (group, f) = match parse_shared(filter) {
            Some((g, f)) => (Some(g), f),
            None => (None, filter),
        };
        let mut node = &mut self.root;
        for level in f.split('/') {
            match level {
                "#" => {
                    if node.hash.insert(s, qos, group) {
                        self.count += 1;
                    }
                    return;
                }
                "+" => node = node.plus.get_or_insert_with(Default::default),
                l => node = node.children.entry(l.into()).or_default(),
            }
        }
        if node.here.insert(s, qos, group) {
            self.count += 1;
        }
    }

    pub(crate) fn unsubscribe(&mut self, filter: &str, s: &Arc<Session>) {
        let (group, f) = match parse_shared(filter) {
            Some((g, f)) => (Some(g), f),
            None => (None, filter),
        };
        let levels: Vec<&str> = f.split('/').collect();
        fn walk(node: &mut Node, levels: &[&str], s: &Arc<Session>, group: Option<&str>) {
            match levels.split_first() {
                None => node.here.remove(s, group),
                Some((&"#", _)) => node.hash.remove(s, group),
                Some((&"+", rest)) => {
                    if let Some(p) = node.plus.as_mut() {
                        walk(p, rest, s, group);
                        if p.is_empty() {
                            node.plus = None;
                        }
                    }
                }
                Some((l, rest)) => {
                    if let Some(c) = node.children.get_mut(*l) {
                        walk(c, rest, s, group);
                        if c.is_empty() {
                            node.children.remove(*l);
                        }
                    }
                }
            }
        }
        walk(&mut self.root, &levels, s, group);
        self.count = self.count.saturating_sub(1);
    }

    /// Collect every subscription matching `topic`. The result may hold
    /// several entries for one session (overlapping filters); they are
    /// sorted so that entries for one session are adjacent.
    pub(crate) fn matches(&self, topic: &str, out: &mut Vec<Entry>) {
        let sys = topic.starts_with('$');
        let mut levels = topic.split('/');
        let first = levels.next().unwrap_or("");
        let mut stack: Vec<&Node> = Vec::with_capacity(4);
        let mut next: Vec<&Node> = Vec::with_capacity(4);
        let mut sources = 0usize;

        // Level 0 handled separately for the `$` rule.
        let root = &self.root;
        if !sys {
            if !root.hash.is_empty() {
                root.hash.collect(out);
                sources += 1;
            }
            if let Some(p) = &root.plus {
                stack.push(p);
            }
        }
        if let Some(c) = root.children.get(first) {
            stack.push(c);
        }

        for level in levels {
            if stack.is_empty() {
                break;
            }
            for n in stack.drain(..) {
                if !n.hash.is_empty() {
                    n.hash.collect(out);
                    sources += 1;
                }
                if let Some(p) = &n.plus {
                    next.push(p);
                }
                if let Some(c) = n.children.get(level) {
                    next.push(c);
                }
            }
            std::mem::swap(&mut stack, &mut next);
        }
        for n in stack {
            // "a/#" also matches "a".
            for l in [&n.here, &n.hash] {
                if !l.is_empty() {
                    l.collect(out);
                    sources += 1;
                }
            }
        }
        if sources > 1 && out.len() > 1 {
            out.sort_unstable_by_key(|(s, _)| Arc::as_ptr(s) as usize);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(r: &Router, t: &str) -> Vec<String> {
        let mut v = Vec::new();
        r.matches(t, &mut v);
        // Merge overlapping entries at max QoS, like the broker does.
        let mut m: std::collections::BTreeMap<String, u8> = Default::default();
        for (s, e) in v {
            let q = m.entry(s.client_id.to_string()).or_insert(0);
            *q = (*q).max(e.qos as u8);
        }
        m.into_iter().map(|(k, q)| format!("{k}:{q}")).collect()
    }

    #[test]
    fn routing() {
        let a = Session::new("a".into(), 0, 10, None);
        let b = Session::new("b".into(), 0, 10, None);
        let mut r = Router::default();
        r.subscribe("x/+/z", &a, SubEntry::qos(QoS::AtMostOnce));
        r.subscribe("x/#", &a, SubEntry::qos(QoS::AtLeastOnce));
        r.subscribe("#", &b, SubEntry::qos(QoS::AtMostOnce));
        r.subscribe("$SYS/#", &b, SubEntry::qos(QoS::ExactlyOnce));
        assert_eq!(ids(&r, "x/y/z"), ["a:1", "b:0"]);
        assert_eq!(ids(&r, "x"), ["a:1", "b:0"]);
        assert_eq!(ids(&r, "$SYS/up"), ["b:2"]);
        r.unsubscribe("x/#", &a);
        assert_eq!(ids(&r, "x/y/z"), ["a:0", "b:0"]);
        r.unsubscribe("x/+/z", &a);
        assert_eq!(ids(&r, "x/y/z"), ["b:0"]);
        r.unsubscribe("#", &b);
        r.unsubscribe("$SYS/#", &b);
        assert!(r.root.is_empty());
    }

    #[test]
    fn shared_round_robin() {
        let a = Session::new("a".into(), 0, 10, None);
        let b = Session::new("b".into(), 0, 10, None);
        let mut r = Router::default();
        r.subscribe("$share/g/jobs/+", &a, SubEntry::qos(QoS::AtMostOnce));
        r.subscribe("$share/g/jobs/+", &b, SubEntry::qos(QoS::AtMostOnce));
        let got: Vec<String> = (0..4).flat_map(|_| ids(&r, "jobs/1")).collect();
        assert_eq!(got.iter().filter(|x| x.starts_with('a')).count(), 2);
        assert_eq!(got.iter().filter(|x| x.starts_with('b')).count(), 2);
    }
}
