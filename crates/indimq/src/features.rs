//! Protocol features: topic rewrite, auto-subscribe, delayed publish,
//! server redirection and response information.

use std::{
    cmp::Ordering as CmpOrdering,
    collections::BinaryHeap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Weak,
    },
    time::{Duration, Instant, SystemTime},
};

use indimq_codec::{QoS, SubOptions};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tracing::debug;

use crate::{ClientInfo, Flow, Message, Shared};

// ------------------------------------------------------------ templates

/// Expand `{client_id}` and `{username}`. `None` if the template needs a
/// username the client does not have.
pub(crate) fn expand(template: &str, client: &ClientInfo) -> Option<String> {
    let mut s = template.replace("{client_id}", &client.client_id);
    if s.contains("{username}") {
        s = s.replace("{username}", client.username.as_deref()?);
    }
    Some(s)
}

// -------------------------------------------------------------- rewrite

/// Which packets a rewrite rule applies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RewriteAction {
    Publish,
    Subscribe,
    All,
}

/// Rewrite topics matching `source` (an MQTT filter) to `dest`.
///
/// In `dest`, `{1}`, `{2}`, ... are the levels matched by the wildcards of
/// `source`, in order (`#` matches the rest of the topic), and
/// `{client_id}` / `{username}` are the client's. Example:
/// `source = "sensors/+/raw/#"`, `dest = "data/{1}/{2}"` rewrites
/// `sensors/7/raw/temp/c` to `data/7/temp/c`.
///
/// For subscriptions the client's filter is matched level by level, so
/// `sensors/+/raw/#` itself becomes `data/+/#`.
#[derive(Clone, Debug)]
pub struct RewriteRule {
    pub action: RewriteAction,
    pub source: String,
    pub dest: String,
}

impl RewriteRule {
    pub fn new(action: RewriteAction, source: &str, dest: &str) -> RewriteRule {
        RewriteRule { action, source: source.into(), dest: dest.into() }
    }

    /// Captured wildcard levels if `topic` matches `source`.
    fn captures<'a>(&self, topic: &'a str) -> Option<Vec<&'a str>> {
        let mut caps = Vec::new();
        let mut t = topic.split('/');
        let mut rest = topic;
        for lvl in self.source.split('/') {
            if lvl == "#" {
                caps.push(rest);
                return Some(caps);
            }
            let tl = t.next()?;
            rest = rest.get(tl.len() + 1..).unwrap_or("");
            if lvl == "+" {
                caps.push(tl);
            } else if lvl != tl {
                return None;
            }
        }
        t.next().is_none().then_some(caps)
    }

    fn apply(&self, topic: &str, client: &ClientInfo) -> Option<String> {
        let caps = self.captures(topic)?;
        let mut out = self.dest.clone();
        for (i, c) in caps.iter().enumerate().rev() {
            out = out.replace(&format!("{{{}}}", i + 1), c);
        }
        let out = expand(&out, client)?;
        // `#` matching nothing can leave a trailing slash.
        Some(out.strip_suffix('/').map(str::to_owned).unwrap_or(out))
    }
}

/// Rewrite a PUBLISH topic (first matching rule wins).
pub(crate) fn rewrite_topic(rules: &[RewriteRule], topic: &str, client: &ClientInfo) -> Option<String> {
    for r in rules.iter().filter(|r| r.action != RewriteAction::Subscribe) {
        if let Some(t) = r.apply(topic, client) {
            if indimq_codec::valid_topic(&t) {
                debug!(client = %client.client_id, from = topic, to = %t, "publish topic rewritten");
                return Some(t);
            }
        }
    }
    None
}

/// Rewrite a SUBSCRIBE/UNSUBSCRIBE filter (the part after `$share/<g>/`).
pub(crate) fn rewrite_filter(rules: &[RewriteRule], filter: &str, client: &ClientInfo) -> Option<String> {
    let (prefix, inner) = match crate::router::parse_shared(filter) {
        Some((_, inner)) => (&filter[..filter.len() - inner.len()], inner),
        None => ("", filter),
    };
    for r in rules.iter().filter(|r| r.action != RewriteAction::Publish) {
        if let Some(f) = r.apply(inner, client) {
            if indimq_codec::valid_filter(&f) {
                debug!(client = %client.client_id, from = filter, to = %f, "subscription rewritten");
                return Some(format!("{prefix}{f}"));
            }
        }
    }
    None
}

// -------------------------------------------------------- auto-subscribe

/// A subscription made for every client when it connects. `topic` may use
/// `{client_id}` and `{username}`; clients without a username skip rules
/// that need one.
#[derive(Clone, Debug)]
pub struct AutoSubscribe {
    pub topic: String,
    pub opts: SubOptions,
}

impl AutoSubscribe {
    pub fn new(topic: &str, qos: QoS) -> AutoSubscribe {
        AutoSubscribe { topic: topic.into(), opts: SubOptions::qos(qos) }
    }
}

// ------------------------------------------------------------- redirect

/// MQTT 5 server redirection.
#[derive(Clone, Debug)]
pub struct Redirect {
    /// Sent as the Server Reference property, e.g. `mqtt2.example.com:1883`.
    pub server_reference: String,
    /// `true` = Server moved (0x9D), `false` = Use another server (0x9C).
    pub permanent: bool,
}

impl Redirect {
    pub(crate) fn code(&self) -> u8 {
        if self.permanent {
            indimq_codec::reason::SERVER_MOVED
        } else {
            indimq_codec::reason::USE_ANOTHER_SERVER
        }
    }
}

// ------------------------------------------------------- delayed publish

/// `$delayed/<seconds>/<topic>` publishing.
#[derive(Clone, Debug)]
pub struct DelayedConfig {
    pub max_delay: Duration,
    /// Messages waiting at once; further delayed publishes are refused.
    pub max_messages: usize,
}

impl Default for DelayedConfig {
    fn default() -> Self {
        DelayedConfig { max_delay: Duration::from_secs(7 * 24 * 3600), max_messages: 100_000 }
    }
}

/// Split `$delayed/<secs>/<topic>`. `Some(None)` = malformed.
pub(crate) fn parse_delayed(topic: &str) -> Option<Option<(u64, &str)>> {
    let rest = topic.strip_prefix("$delayed/")?;
    let Some((secs, t)) = rest.split_once('/') else { return Some(None) };
    match secs.parse::<u64>() {
        Ok(s) if !t.is_empty() && indimq_codec::valid_topic(t) => Some(Some((s, t))),
        _ => Some(None),
    }
}

struct Entry {
    due: Instant,
    seq: u64,
    from: ClientInfo,
    msg: Message,
}

impl PartialEq for Entry {
    fn eq(&self, o: &Self) -> bool {
        self.due == o.due && self.seq == o.seq
    }
}
impl Eq for Entry {}
impl PartialOrd for Entry {
    fn partial_cmp(&self, o: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(o))
    }
}
impl Ord for Entry {
    // Reversed: BinaryHeap is a max-heap, we want the earliest first.
    fn cmp(&self, o: &Self) -> CmpOrdering {
        o.due.cmp(&self.due).then(o.seq.cmp(&self.seq))
    }
}

#[derive(Default)]
pub(crate) struct Delayed {
    heap: Mutex<BinaryHeap<Entry>>,
    notify: Arc<Notify>,
    seq: AtomicU64,
}

impl Delayed {
    pub(crate) fn len(&self) -> usize {
        self.heap.lock().len()
    }

    /// Schedule a message. With a store, it survives restarts.
    pub(crate) fn schedule(&self, shared: &Shared, delay: Duration, from: ClientInfo, msg: Message) {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        if let Some(st) = shared.store.get() {
            st.delayed(seq, Some(crate::store::encode_delayed(SystemTime::now() + delay, &from, &msg)));
        }
        self.push(Instant::now() + delay, seq, from, msg);
    }

    /// Re-schedule a message loaded from the store.
    pub(crate) fn restore(&self, seq: u64, due: SystemTime, from: ClientInfo, msg: Message) {
        self.seq.fetch_max(seq + 1, Ordering::Relaxed);
        let left = due.duration_since(SystemTime::now()).unwrap_or_default();
        self.push(Instant::now() + left, seq, from, msg);
    }

    fn push(&self, due: Instant, seq: u64, from: ClientInfo, msg: Message) {
        let mut h = self.heap.lock();
        let earliest = h.peek().is_none_or(|e| due < e.due);
        h.push(Entry { due, seq, from, msg });
        drop(h);
        if earliest {
            self.notify.notify_one();
        }
    }
}

/// Publishes delayed messages when they fall due.
pub(crate) async fn run_delayed(weak: Weak<Shared>) {
    loop {
        let (next, notify) = {
            let Some(s) = weak.upgrade() else { return };
            let now = Instant::now();
            let mut due = Vec::new();
            {
                let mut h = s.delayed.heap.lock();
                while h.peek().is_some_and(|e| e.due <= now) {
                    due.push(h.pop().unwrap());
                }
            }
            for e in due {
                if let Some(st) = s.store.get() {
                    st.delayed(e.seq, None);
                }
                let mut m = e.msg;
                m.received = Instant::now();
                m.timestamp = SystemTime::now();
                // Plugins (rules, connectors) see it when it is published.
                if s.hooks.on_publish(&e.from, &mut m) == Flow::Continue {
                    s.dispatch(Arc::new(m));
                }
            }
            let next = s.delayed.heap.lock().peek().map(|e| e.due);
            // Only a weak reference to the broker is kept while sleeping.
            (next, s.delayed.notify.clone())
        };
        let sleep = async {
            match next {
                Some(d) => tokio::time::sleep_until(tokio::time::Instant::from_std(d)).await,
                None => tokio::time::sleep(Duration::from_secs(3600)).await,
            }
        };
        let notified = notify.notified();
        tokio::select! {
            _ = sleep => {}
            _ = notified => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(user: Option<&str>) -> ClientInfo {
        ClientInfo { client_id: "dev1".into(), username: user.map(Arc::from), peer: None, protocol: 5, listener: "t".into() }
    }

    #[test]
    fn rewrite_captures_wildcards() {
        let rules = vec![RewriteRule::new(RewriteAction::All, "sensors/+/raw/#", "data/{1}/{2}")];
        let c = client(None);
        assert_eq!(rewrite_topic(&rules, "sensors/7/raw/temp/c", &c).as_deref(), Some("data/7/temp/c"));
        assert_eq!(rewrite_topic(&rules, "sensors/7/raw", &c).as_deref(), Some("data/7"));
        assert_eq!(rewrite_topic(&rules, "sensors/7/cooked/x", &c), None);
        assert_eq!(rewrite_filter(&rules, "sensors/+/raw/#", &c).as_deref(), Some("data/+/#"));
        assert_eq!(rewrite_filter(&rules, "$share/g/sensors/1/raw/a", &c).as_deref(), Some("$share/g/data/1/a"));
    }

    #[test]
    fn rewrite_respects_action_and_placeholders() {
        let rules = vec![
            RewriteRule::new(RewriteAction::Subscribe, "cmd", "devices/{client_id}/cmd"),
            RewriteRule::new(RewriteAction::Publish, "up/+", "users/{username}/{1}"),
        ];
        assert_eq!(rewrite_filter(&rules, "cmd", &client(None)).as_deref(), Some("devices/dev1/cmd"));
        assert_eq!(rewrite_topic(&rules, "cmd", &client(None)), None);
        assert_eq!(rewrite_topic(&rules, "up/x", &client(Some("ann"))).as_deref(), Some("users/ann/x"));
        assert_eq!(rewrite_topic(&rules, "up/x", &client(None)), None, "needs a username");
    }

    #[test]
    fn delayed_topic_parsing() {
        assert_eq!(parse_delayed("a/b"), None);
        assert_eq!(parse_delayed("$delayed/10/a/b"), Some(Some((10, "a/b"))));
        assert_eq!(parse_delayed("$delayed/x/a"), Some(None));
        assert_eq!(parse_delayed("$delayed/5"), Some(None));
        assert_eq!(parse_delayed("$delayed/5/a/+"), Some(None));
    }
}
