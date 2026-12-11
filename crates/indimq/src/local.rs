//! In-process client: publishes and receives through the router directly,
//! with no socket, codec or packet ids.

use std::{
    collections::VecDeque,
    sync::{atomic::Ordering, Arc},
};

use bytes::Bytes;
use indimq_codec::{QoS, SubOptions};

use crate::{
    session::{Delivery, Session, SubRecord},
    Action, BrokerHandle, ClientInfo, Flow, Message,
};

/// Wakes when messages are queued for a [`LocalClient`], without borrowing
/// it (for event loops that also need the client elsewhere).
#[derive(Clone)]
pub struct LocalWaiter(Arc<Session>);

impl LocalWaiter {
    /// Resolves when new messages may be available: then drain with
    /// [`LocalClient::try_recv_delivery`].
    pub async fn wait(&self) {
        self.0.notify.notified().await
    }
}

pub struct LocalClient {
    broker: BrokerHandle,
    session: Arc<Session>,
    info: ClientInfo,
    buf: VecDeque<Delivery>,
}

impl LocalClient {
    pub(crate) fn new(broker: BrokerHandle, info: ClientInfo) -> LocalClient {
        let shared = &broker.0;
        let id: Arc<str> = info.client_id.clone();
        if let Some((_, old)) = shared.sessions.remove(&id) {
            old.kick();
            shared.drop_session(&old);
        }
        let session = Session::with_cfg(id.clone(), 0, &shared.cfg.load(), None);
        session.connected.store(true, Ordering::Release);
        shared.sessions.insert(id, session.clone());
        *session.info.lock() = Some(info.clone());
        for h in shared.hooks.iter() {
            h.on_connected(&info);
        }
        LocalClient { broker, session, info, buf: VecDeque::new() }
    }

    pub fn client_id(&self) -> &str {
        &self.info.client_id
    }

    pub fn info(&self) -> &ClientInfo {
        &self.info
    }

    pub fn waiter(&self) -> LocalWaiter {
        LocalWaiter(self.session.clone())
    }

    /// The broker is stopping or another client took over this client id.
    pub fn is_closed(&self, since_generation: u64) -> bool {
        self.broker.0.stopping.load(Ordering::Acquire) || self.session.generation.load(Ordering::Acquire) != since_generation
    }

    /// Current takeover generation (pass to [`is_closed`](Self::is_closed)).
    pub fn generation(&self) -> u64 {
        self.session.generation.load(Ordering::Acquire)
    }

    /// Messages waiting to be received.
    pub fn pending(&self) -> usize {
        self.buf.len() + self.session.inner.lock().queue.len()
    }

    /// Subscribe; retained messages are delivered on the next `recv`.
    pub fn subscribe(&mut self, filter: &str, qos: QoS) -> bool {
        self.subscribe_with(filter, SubOptions::qos(qos))
    }

    /// Subscribe with MQTT 5 options (no-local, retain handling, ...).
    pub fn subscribe_with(&mut self, filter: &str, opts: SubOptions) -> bool {
        let s = &self.broker.0;
        let ok = s.levels_ok(filter)
            && indimq_codec::valid_filter(crate::router::parse_shared(filter).map(|x| x.1).unwrap_or(filter))
            && s.hooks.authorize(&self.info, Action::Subscribe, filter)
            && s.hooks.on_subscribe(&self.info, filter, opts.qos);
        if ok {
            let existed = s.subscribe(&self.session, filter, SubRecord { opts, sub_id: None });
            if opts.retain_handling == 0 || (opts.retain_handling == 1 && !existed) {
                for m in s.retained_for(filter) {
                    let q = m.qos.min(opts.qos);
                    self.buf.push_back(Delivery { msg: m, qos: q, retain: true, sub_ids: Vec::new() });
                }
            }
        }
        ok
    }

    pub fn unsubscribe(&mut self, filter: &str) -> bool {
        self.broker.0.unsubscribe(&self.session, filter)
    }

    /// Publish through ACL and plugin hooks, like a network client.
    pub fn publish(&self, topic: &str, payload: impl Into<Bytes>, qos: QoS, retain: bool) -> bool {
        self.publish_message(Message::new(topic, payload, qos, retain, self.info.client_id.clone()))
    }

    /// Publish a full message (e.g. with MQTT 5 properties).
    pub fn publish_message(&self, mut msg: Message) -> bool {
        let s = &self.broker.0;
        msg.from = self.info.client_id.clone();
        if !indimq_codec::valid_topic(&msg.topic) || !s.levels_ok(&msg.topic) || !s.hooks.authorize(&self.info, Action::Publish, &msg.topic) {
            return false;
        }
        if s.hooks.on_publish(&self.info, &mut msg) == Flow::Drop {
            return false;
        }
        s.dispatch(Arc::new(msg));
        true
    }

    /// Next message, or `None` if the broker shut down or the client id
    /// was taken over.
    pub async fn recv(&mut self) -> Option<Arc<Message>> {
        self.recv_delivery().await.map(|(m, _, _)| m)
    }

    /// Next message with its delivery QoS (publish QoS capped by the
    /// subscription) and whether it is a retained message sent because of a
    /// new subscription.
    pub async fn recv_delivery(&mut self) -> Option<(Arc<Message>, QoS, bool)> {
        let my_gen = self.session.generation.load(Ordering::Acquire);
        loop {
            if let Some(d) = self.buf.pop_front() {
                return Some((d.msg, d.qos, d.retain));
            }
            self.session.take_queue(&mut self.buf);
            if !self.buf.is_empty() {
                continue;
            }
            if self.broker.0.stopping.load(Ordering::Acquire) || self.session.generation.load(Ordering::Acquire) != my_gen {
                return None;
            }
            self.session.notify.notified().await;
        }
    }

    /// Non-blocking [`recv_delivery`](Self::recv_delivery).
    pub fn try_recv_delivery(&mut self) -> Option<(Arc<Message>, QoS, bool)> {
        if self.buf.is_empty() {
            self.session.take_queue(&mut self.buf);
        }
        self.buf.pop_front().map(|d| (d.msg, d.qos, d.retain))
    }

    /// Non-blocking receive.
    pub fn try_recv(&mut self) -> Option<Arc<Message>> {
        if self.buf.is_empty() {
            self.session.take_queue(&mut self.buf);
        }
        self.buf.pop_front().map(|d| d.msg)
    }
}

impl Drop for LocalClient {
    fn drop(&mut self) {
        let s = &self.broker.0;
        self.session.connected.store(false, Ordering::Release);
        s.drop_session(&self.session);
        for h in s.hooks.iter() {
            h.on_disconnected(&self.info, crate::DisconnectReason::Normal);
        }
    }
}
