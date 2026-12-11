//! Per-subscription message queues with an optional size limit.

use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use tokio::sync::Notify;

/// What a full subscription queue does with the next message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overflow {
    /// Discard the oldest queued message to make room. For telemetry where
    /// only recent values matter.
    DropOldest,
    /// Discard the new message and keep what is queued.
    DropNewest,
    /// Stop reading from the network until the reader catches up (backpressure).
    /// Nothing is lost; keep-alive pings and outgoing messages continue, but
    /// every subscription of the client waits, and the broker buffers or drops
    /// according to its own limits. The queue can go over its capacity by the
    /// messages of one network read.
    Block,
}

/// How many messages a subscription may hold before [`Overflow`] applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limit {
    /// `None`: no limit.
    pub capacity: Option<usize>,
    pub overflow: Overflow,
}

impl Default for Limit {
    /// No limit (the queue grows while nobody reads it).
    fn default() -> Self {
        Limit::unbounded()
    }
}

impl Limit {
    pub fn unbounded() -> Limit {
        Limit { capacity: None, overflow: Overflow::DropOldest }
    }
    pub fn drop_oldest(capacity: usize) -> Limit {
        Limit { capacity: Some(capacity.max(1)), overflow: Overflow::DropOldest }
    }
    pub fn drop_newest(capacity: usize) -> Limit {
        Limit { capacity: Some(capacity.max(1)), overflow: Overflow::DropNewest }
    }
    pub fn block(capacity: usize) -> Limit {
        Limit { capacity: Some(capacity.max(1)), overflow: Overflow::Block }
    }
}

/// A single-reader queue shared by the event loop (writer) and a subscription (reader).
#[derive(Debug)]
pub(crate) struct Queue<T> {
    buf: Mutex<VecDeque<T>>,
    limit: Limit,
    dropped: AtomicU64,
    closed: AtomicBool,
    ready: Notify,
    /// Woken when a `Block` queue gets room again.
    space: Option<Arc<Notify>>,
}

impl<T> Queue<T> {
    pub(crate) fn new(limit: Limit, space: Option<Arc<Notify>>) -> Arc<Queue<T>> {
        Arc::new(Queue { buf: Mutex::new(VecDeque::new()), limit, dropped: AtomicU64::new(0), closed: AtomicBool::new(false), ready: Notify::new(), space })
    }

    /// Add a message, applying the limit.
    pub(crate) fn push(&self, item: T) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut b = self.buf.lock().unwrap();
        if let Some(cap) = self.limit.capacity {
            if b.len() >= cap {
                match self.limit.overflow {
                    Overflow::DropOldest => {
                        b.pop_front();
                        self.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                    Overflow::DropNewest => {
                        self.dropped.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                    Overflow::Block => {}
                }
            }
        }
        b.push_back(item);
        drop(b);
        self.ready.notify_one();
    }

    /// A `Block` queue at or over its capacity: the writer must pause.
    pub(crate) fn is_full_blocking(&self) -> bool {
        match (self.limit.overflow, self.limit.capacity) {
            (Overflow::Block, Some(cap)) => !self.closed.load(Ordering::Acquire) && self.buf.lock().unwrap().len() >= cap,
            _ => false,
        }
    }

    pub(crate) fn try_pop(&self) -> Option<T> {
        let mut b = self.buf.lock().unwrap();
        let item = b.pop_front();
        if item.is_some() && self.limit.overflow == Overflow::Block {
            if let (Some(cap), Some(space)) = (self.limit.capacity, &self.space) {
                if b.len() < cap {
                    space.notify_one();
                }
            }
        }
        item
    }

    pub(crate) async fn pop(&self) -> Option<T> {
        loop {
            if let Some(m) = self.try_pop() {
                return Some(m);
            }
            if self.closed.load(Ordering::Acquire) {
                return None;
            }
            self.ready.notified().await;
        }
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.ready.notify_one();
        if let Some(s) = &self.space {
            s.notify_one();
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.buf.lock().unwrap().len()
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits() {
        let q = Queue::new(Limit::drop_oldest(2), None);
        (1..=4).for_each(|i| q.push(i));
        assert_eq!((q.try_pop(), q.try_pop(), q.try_pop(), q.dropped()), (Some(3), Some(4), None, 2));
        let q = Queue::new(Limit::drop_newest(2), None);
        (1..=4).for_each(|i| q.push(i));
        assert_eq!((q.try_pop(), q.try_pop(), q.dropped()), (Some(1), Some(2), 2));
        let q = Queue::new(Limit::block(2), Some(Arc::new(Notify::new())));
        (1..=3).for_each(|i| q.push(i));
        assert!(q.is_full_blocking());
        assert_eq!((q.len(), q.dropped()), (3, 0));
        q.try_pop();
        q.try_pop();
        assert!(!q.is_full_blocking());
        let q = Queue::new(Limit::unbounded(), None);
        (0..10_000).for_each(|i| q.push(i));
        assert_eq!(q.len(), 10_000);
    }

    #[tokio::test]
    async fn close_wakes_reader() {
        let q: Arc<Queue<u8>> = Queue::new(Limit::unbounded(), None);
        let q2 = q.clone();
        let t = tokio::spawn(async move { q2.pop().await });
        tokio::task::yield_now().await;
        q.close();
        assert_eq!(t.await.unwrap(), None);
    }
}
