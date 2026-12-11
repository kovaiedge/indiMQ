//! One task per client connection: reads, writes and keep-alive in a single
//! `select!` loop, with batched writes. Generic over the transport (TCP,
//! TLS, WebSocket) and protocol version (3.1, 3.1.1, 5).

use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::SocketAddr,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};

use bytes::{BufMut, BytesMut};
use indimq_codec::{self as codec, reason, Ack, ConnAck, Disconnect, Packet, Properties, PublishOverrides, QoS, Str, SubAck, UnsubAck, V5};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::{sleep_until, Instant as TInstant},
};
use tracing::{debug, trace};

use crate::{
    features,
    protect::BanTarget,
    session::{kick, Delivery, Inflight, Parked, Session, SubRecord},
    store, Action, ClientInfo, ConnectInfo, DisconnectReason, Flow, Message, Shared,
};

/// Read buffers start small (idle IoT clients are the common case) and
/// grow to `READ_BUF_MAX` chunks under load.
const READ_BUF_MIN: usize = 1024;
const READ_BUF_MAX: usize = 16 * 1024;
/// Flush the write buffer once it grows past this, even mid-batch.
const WRITE_HIGH_WATER: usize = 64 * 1024;

pub(crate) trait Io: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Io for T {}

pub(crate) async fn run<S: Io>(shared: Arc<Shared>, mut sock: S, peer: SocketAddr, listener: Arc<str>) {
    if shared.protect.ip_banned(peer.ip()) {
        shared.stats.refused_banned.fetch_add(1, Ordering::Relaxed);
        debug!(%peer, "refused: IP banned");
        return;
    }
    let mut rbuf = BytesMut::with_capacity(READ_BUF_MIN);
    // ---- CONNECT
    let connect = match tokio::time::timeout(shared.cfg.load().connect_timeout, read_first(&mut sock, &mut rbuf, shared.cfg.load().max_packet_size)).await {
        Ok(Ok(Some(Packet::Connect(c)))) => c,
        Ok(Ok(Some(p))) => {
            debug!(%peer, "first packet was not CONNECT: {p:?}");
            return;
        }
        Ok(Err(e)) => {
            debug!(%peer, "bad CONNECT: {e}");
            return;
        }
        _ => return,
    };
    let version = connect.protocol_level;
    let v5 = version == V5;
    let cp = &connect.props;

    // Redirection (MQTT 5 Server Reference) happens before any other work.
    let redirect = shared.redirect.read().clone();
    if let Some(r) = redirect {
        if v5 {
            let props = Properties { server_reference: Some(Str::from(r.server_reference.as_str())), ..Default::default() };
            return refuse_with(&mut sock, version, r.code(), props).await;
        }
        return refuse(&mut sock, version, reason::SERVER_UNAVAILABLE).await;
    }

    let mut assigned = None;
    let client_id: Arc<str> = if connect.client_id.is_empty() {
        if !connect.clean_session && !v5 {
            return refuse(&mut sock, version, reason::CLIENT_ID_NOT_VALID).await;
        }
        let id = shared.auto_client_id();
        assigned = Some(id.clone());
        id
    } else {
        if codec::has_control_chars(&connect.client_id) || connect.client_id.len() > shared.cfg.load().max_client_id_len.max(23) {
            return refuse(&mut sock, version, reason::CLIENT_ID_NOT_VALID).await;
        }
        Arc::from(&*connect.client_id)
    };
    let banned = shared.protect.is_banned(&BanTarget::ClientId(client_id.to_string()))
        || connect.username.as_deref().is_some_and(|u| shared.protect.is_banned(&BanTarget::Username(u.to_string())));
    if banned {
        shared.stats.refused_banned.fetch_add(1, Ordering::Relaxed);
        debug!(client = %client_id, %peer, "refused: banned");
        return refuse(&mut sock, version, reason::BANNED).await;
    }
    if connect.will.as_ref().is_some_and(|w| !shared.levels_ok(&w.topic) || (!shared.cfg.load().allow_dollar_publish && w.topic.starts_with('$'))) {
        return refuse(&mut sock, version, reason::TOPIC_NAME_INVALID).await;
    }
    if let Some(w) = &connect.will {
        let c = shared.cfg.load();
        if w.qos > c.max_qos {
            return refuse(&mut sock, version, reason::QOS_NOT_SUPPORTED).await;
        }
        if w.retain && !c.retain_available {
            return refuse(&mut sock, version, reason::RETAIN_NOT_SUPPORTED).await;
        }
    }
    let ci = ConnectInfo {
        client_id: &client_id,
        username: connect.username.as_deref(),
        password: connect.password.as_deref(),
        peer: Some(peer),
        clean_session: connect.clean_session,
        protocol: version,
        listener: &listener,
    };
    let mut username: Option<Arc<str>> = connect.username.as_deref().map(Arc::from);
    // MQTT 5 enhanced authentication (AUTH packet exchange).
    let mut auth_method: Option<(Arc<dyn crate::Hook>, Str)> = None;
    let mut auth_final_data = None;
    if let Some(method) = cp.authentication_method.clone() {
        let Some(hook) = shared.hooks.auth_provider(&method) else {
            return refuse(&mut sock, version, reason::BAD_AUTHENTICATION_METHOD).await;
        };
        let deadline = TInstant::now() + shared.cfg.load().connect_timeout;
        match tokio::time::timeout_at(deadline, auth_exchange(&mut sock, &mut rbuf, &shared, &hook, &ci, &method, cp.authentication_data.clone())).await {
            Ok(Ok(Some((data, user)))) => {
                if let Some(u) = user {
                    username = Some(u.into());
                }
                auth_final_data = data;
                auth_method = Some((hook, method));
            }
            Ok(Ok(None)) | Err(_) => return,
            Ok(Err(code)) => {
                auth_failed(&shared, peer);
                return refuse(&mut sock, version, code).await;
            }
        }
    } else if !shared.hooks.authenticate(&ci, shared.cfg.load().allow_anonymous) {
        auth_failed(&shared, peer);
        let code = if connect.username.is_some() { reason::BAD_USERNAME_OR_PASSWORD } else { reason::NOT_AUTHORIZED };
        return refuse(&mut sock, version, code).await;
    }
    if let Some(f) = &shared.cfg.load().protection.flapping {
        if shared.protect.connected(f, &client_id) {
            shared.stats.refused_banned.fetch_add(1, Ordering::Relaxed);
            return refuse(&mut sock, version, reason::BANNED).await;
        }
    }
    let info = ClientInfo { client_id: client_id.clone(), username, peer: Some(peer), protocol: version, listener };

    // ---- session: create, resume or take over
    let requested_expiry = cp.session_expiry_interval;
    let expiry = shared.session_expiry_for(version, connect.clean_session, requested_expiry);
    let Some((session, session_present)) = attach_session(&shared, &client_id, connect.clean_session, expiry, info.username.as_deref()) else {
        return refuse(&mut sock, version, reason::QUOTA_EXCEEDED).await;
    };
    session.kick(); // wake a previous owner so it sees the new generation
    let owner = match tokio::time::timeout(Duration::from_secs(5), session.owner.clone().lock_owned()).await {
        Ok(g) => g,
        Err(_) => return refuse(&mut sock, version, reason::SERVER_UNAVAILABLE).await,
    };
    let my_gen = session.generation.load(Ordering::Acquire);
    session.expiry.store(expiry, Ordering::Relaxed);
    *session.info.lock() = Some(info.clone());
    let parked = {
        let mut inner = session.inner.lock();
        inner.disconnected_at = None;
        let parked = std::mem::take(&mut inner.parked);
        // A persistent session is (re)written as connected; what was queued
        // or parked now belongs to this connection.
        if expiry > 0 {
            if let Some(st) = shared.store.get() {
                session.stored.store(true, Ordering::Release);
                st.session(&client_id, store::encode_session(expiry, None, Some(&info), &Parked::default()));
                st.queue_clear(&client_id);
            }
        }
        parked
    };
    session.connected.store(true, Ordering::Release);
    shared.stats.connections.fetch_add(1, Ordering::Relaxed);
    shared.stats.connections_total.fetch_add(1, Ordering::Relaxed);

    // Keep-alive, possibly capped by the server (MQTT 5 tells the client).
    let mut ka = connect.keep_alive;
    let mut server_ka = None;
    let max_ka = shared.cfg.load().max_keep_alive;
    if max_ka > 0 && (ka == 0 || ka > max_ka) {
        ka = max_ka;
        server_ka = Some(max_ka);
    }
    let mult = f64::from(shared.cfg.load().keep_alive_multiplier).clamp(1.0, 10.0);
    let keep_alive = (ka > 0).then(|| Duration::from_millis((ka as f64 * 1000.0 * mult) as u64));

    let window = (shared.cfg.load().max_inflight.max(1)).min(cp.receive_maximum.unwrap_or(u16::MAX).max(1));
    {
        let m = &session.metrics;
        m.connected_at.store(crate::session::unix_ms(), Ordering::Relaxed);
        m.keep_alive.store(ka as u32, Ordering::Relaxed);
        m.receive_maximum.store(cp.receive_maximum.unwrap_or(u16::MAX) as u32, Ordering::Relaxed);
        m.inflight_max.store(window as u32, Ordering::Relaxed);
        m.clean_start.store(connect.clean_session, Ordering::Relaxed);
    }
    let mut c = Conn {
        cfg: shared.cfg.load_full(),
        shared: shared.clone(),
        session: session.clone(),
        info,
        version,
        out: BytesMut::new(),
        inflight: HashMap::new(),
        incoming_qos2: parked.incoming_qos2,
        pending: VecDeque::new(),
        scratch: VecDeque::new(),
        next_pkid: 1,
        will: connect.will.clone(),
        window,
        client_max_packet: cp.maximum_packet_size.map(|v| v as usize),
        out_alias_max: if v5 { cp.topic_alias_maximum.unwrap_or(0) } else { 0 },
        out_aliases: HashMap::new(),
        in_aliases: HashMap::new(),
        sent: 0,
        bytes_out: 0,
        disconnect_reason: None,
        auth_method: auth_method.as_ref().map(|(h, m)| (h.clone(), m.clone())),
        reauth: None,
        // Always tracked, so slow-subscriber protection can be switched on at runtime.
        track_slow: true,
        write_timeout: shared.cfg.load().protection.write_timeout,
        write_timed_out: false,
    };
    let mut props = Properties::default();
    if v5 {
        props.assigned_client_identifier = assigned.map(|a| Str::from(&*a));
        props.receive_maximum = Some(shared.cfg.load().receive_maximum.max(1));
        props.topic_alias_maximum = Some(shared.cfg.load().topic_alias_maximum).filter(|v| *v > 0);
        props.maximum_packet_size = Some(shared.cfg.load().max_packet_size.min(u32::MAX as usize) as u32);
        props.server_keep_alive = server_ka;
        let sc = shared.cfg.load();
        props.maximum_qos = (sc.max_qos != QoS::ExactlyOnce).then_some(sc.max_qos as u8);
        props.retain_available = (!sc.retain_available).then_some(0);
        props.wildcard_subscription_available = (!sc.wildcard_subscription).then_some(0);
        props.shared_subscription_available = (!sc.shared_subscription).then_some(0);
        drop(sc);
        if let Some((_, m)) = &auth_method {
            props.authentication_method = Some(m.clone());
            props.authentication_data = auth_final_data;
        }
        if requested_expiry.is_some_and(|r| r != expiry && !(r == u32::MAX && expiry == u32::MAX)) {
            props.session_expiry_interval = Some(expiry);
        }
        if cp.request_response_information == Some(1) {
            if let Some(t) = &shared.cfg.load().response_information {
                props.response_information = features::expand(t, &c.info).map(Str::from);
            }
        }
    }
    codec::encode(&Packet::ConnAck(Box::new(ConnAck { session_present, code: reason::SUCCESS, props })), &mut c.out, version);
    // Re-send unacknowledged messages from the previous connection.
    for (id, f) in parked.inflight {
        match &f {
            Inflight::Publish(d) => {
                if !c.write_publish(d, id, true) {
                    continue;
                }
            }
            Inflight::Released => codec::encode(&Packet::PubRel(Ack::new(id)), &mut c.out, version),
        }
        c.inflight.insert(id, f);
    }
    for a in &shared.cfg.load().auto_subscribe {
        c.auto_subscribe(a);
    }
    for h in shared.hooks.iter() {
        h.on_connected(&c.info);
    }
    debug!(client = %client_id, %peer, v = version, expiry, "connected");

    let reason = c.event_loop(&mut sock, &mut rbuf, keep_alive, my_gen).await;
    if v5 {
        let mut props = None;
        let code = c.disconnect_reason.or(match reason {
            DisconnectReason::TakenOver => Some(reason::SESSION_TAKEN_OVER),
            DisconnectReason::KeepAliveTimeout => Some(reason::KEEP_ALIVE_TIMEOUT),
            DisconnectReason::Shutdown => Some(reason::SERVER_SHUTTING_DOWN),
            DisconnectReason::Kicked | DisconnectReason::Banned => Some(reason::ADMINISTRATIVE_ACTION),
            DisconnectReason::SlowConsumer => Some(reason::QUOTA_EXCEEDED),
            DisconnectReason::Redirected => Some(match shared.redirect.read().as_ref() {
                Some(r) => {
                    props = Some(Box::new(Properties { server_reference: Some(Str::from(r.server_reference.as_str())), ..Default::default() }));
                    r.code()
                }
                None => reason::USE_ANOTHER_SERVER,
            }),
            _ => None,
        });
        if let Some(code) = code {
            let mut out = BytesMut::new();
            codec::encode(&Packet::Disconnect(Disconnect { reason: code, props }), &mut out, V5);
            let _ = tokio::time::timeout(Duration::from_secs(1), async {
                let _ = sock.write_all(&out).await;
                let _ = sock.flush().await;
            })
            .await;
        }
    }
    let _ = tokio::time::timeout(Duration::from_secs(1), sock.shutdown()).await;
    c.close(reason);
    drop(owner);
}

fn auth_failed(shared: &Shared, peer: SocketAddr) {
    if let Some(cfg) = &shared.cfg.load().protection.auth_failures {
        shared.protect.auth_failed(cfg, peer.ip());
    }
}

async fn refuse<S: Io>(sock: &mut S, version: u8, code: u8) {
    refuse_with(sock, version, code, Properties::default()).await
}

async fn refuse_with<S: Io>(sock: &mut S, version: u8, code: u8, props: Properties) {
    let mut out = BytesMut::new();
    let v = if version == V5 { V5 } else { codec::V311 };
    codec::encode(&Packet::ConnAck(Box::new(ConnAck { session_present: false, code, props })), &mut out, v);
    let _ = sock.write_all(&out).await;
    let _ = sock.flush().await;
}

/// Find or create the session. `None` = session limit reached.
fn attach_session(shared: &Shared, id: &Arc<str>, clean_start: bool, expiry: u32, username: Option<&str>) -> Option<(Arc<Session>, bool)> {
    // A persistent session belongs to the user that created it: another
    // user reusing the client id must not inherit its subscriptions or
    // queued messages, so it gets a fresh session instead.
    let other_owner = shared.sessions.get(id).is_some_and(|s| s.info.lock().as_ref().is_some_and(|i| i.username.as_deref() != username));
    let exists = shared.sessions.contains_key(id);
    if !exists && shared.sessions.len() >= shared.cfg.load().max_sessions {
        return None;
    }
    if clean_start || other_owner {
        if let Some((_, old)) = shared.sessions.remove(id) {
            old.kick();
            shared.drop_session(&old);
        }
        let s = Session::with_cfg(id.clone(), expiry, &shared.cfg.load(), shared.store.get().cloned());
        shared.sessions.insert(id.clone(), s.clone());
        return Some((s, false));
    }
    let mut present = true;
    let s = shared
        .sessions
        .entry(id.clone())
        .or_insert_with(|| {
            present = false;
            Session::with_cfg(id.clone(), expiry, &shared.cfg.load(), shared.store.get().cloned())
        })
        .clone();
    Some((s, present))
}

/// Run an enhanced authentication exchange during CONNECT.
/// `Ok(Some((final data, username)))` on success, `Ok(None)` if the
/// connection dropped, `Err(reason)` to refuse.
async fn auth_exchange<S: Io>(
    sock: &mut S,
    rbuf: &mut BytesMut,
    shared: &Shared,
    hook: &Arc<dyn crate::Hook>,
    ci: &ConnectInfo<'_>,
    method: &Str,
    first: Option<bytes::Bytes>,
) -> Result<Option<(Option<bytes::Bytes>, Option<String>)>, u8> {
    let mut state: crate::AuthState = None;
    let mut data = first;
    loop {
        match hook.auth_exchange(ci, method, data.as_deref(), &mut state) {
            crate::AuthStep::Success { data, username } => return Ok(Some((data, username))),
            crate::AuthStep::Fail(code) => return Err(code),
            crate::AuthStep::Continue(d) => {
                let mut out = BytesMut::new();
                let props = Properties { authentication_method: Some(method.clone()), authentication_data: d, ..Default::default() };
                codec::encode(&Packet::Auth(codec::Auth { reason: reason::CONTINUE_AUTHENTICATION, props: Some(Box::new(props)) }), &mut out, V5);
                if sock.write_all(&out).await.is_err() || sock.flush().await.is_err() {
                    return Ok(None);
                }
                let p = loop {
                    match codec::decode(rbuf, shared.cfg.load().max_packet_size, V5) {
                        Ok(Some(p)) => break p,
                        Ok(None) => match sock.read_buf(rbuf).await {
                            Ok(0) | Err(_) => return Ok(None),
                            Ok(_) => {}
                        },
                        Err(_) => return Err(reason::MALFORMED_PACKET),
                    }
                };
                match p {
                    Packet::Auth(a) if a.reason == reason::CONTINUE_AUTHENTICATION => {
                        let props = a.props.unwrap_or_default();
                        if props.authentication_method.as_ref() != Some(method) {
                            return Err(reason::PROTOCOL_ERROR);
                        }
                        data = props.authentication_data;
                    }
                    _ => return Err(reason::PROTOCOL_ERROR),
                }
            }
        }
    }
}

async fn read_first<S: Io>(sock: &mut S, buf: &mut BytesMut, max: usize) -> Result<Option<Packet>, codec::Error> {
    loop {
        if let Some(p) = codec::decode(buf, max, codec::V311)? {
            return Ok(Some(p));
        }
        match sock.read_buf(buf).await {
            Ok(0) | Err(_) => return Ok(None),
            Ok(_) => {}
        }
    }
}

struct Conn {
    shared: Arc<Shared>,
    /// Settings as they were when the client connected.
    cfg: Arc<crate::Config>,
    session: Arc<Session>,
    info: ClientInfo,
    version: u8,
    out: BytesMut,
    inflight: HashMap<u16, Inflight>,
    incoming_qos2: HashSet<u16>,
    /// QoS 1/2 messages waiting for an inflight slot.
    pending: VecDeque<Delivery>,
    scratch: VecDeque<Delivery>,
    next_pkid: u16,
    will: Option<codec::LastWill>,
    /// Outbound in-flight window.
    window: u16,
    /// MQTT 5: the client's Maximum Packet Size.
    client_max_packet: Option<usize>,
    /// MQTT 5: aliases we may assign towards the client.
    out_alias_max: u16,
    out_aliases: HashMap<Str, u16>,
    /// MQTT 5: aliases the client assigned towards us.
    in_aliases: HashMap<u16, Str>,
    sent: u64,
    bytes_out: u64,
    /// MQTT 5 reason to send in the server's DISCONNECT.
    disconnect_reason: Option<u8>,
    /// Enhanced auth provider and method used at CONNECT (for re-auth).
    auth_method: Option<(Arc<dyn crate::Hook>, Str)>,
    /// In-progress re-authentication state.
    reauth: Option<crate::AuthState>,
    /// Publish backlog / ack timing to the session for slow-subscriber checks.
    track_slow: bool,
    write_timeout: Option<Duration>,
    /// The last flush failed because the socket stopped accepting data.
    write_timed_out: bool,
}

enum Step {
    Continue,
    Close(DisconnectReason),
}

impl Conn {
    #[inline]
    fn v5(&self) -> bool {
        self.version == V5
    }

    fn enc(&mut self, p: &Packet) {
        codec::encode(p, &mut self.out, self.version);
    }

    async fn flush<S: Io>(&mut self, sock: &mut S) -> bool {
        if self.out.is_empty() {
            return true;
        }
        let write = async { sock.write_all(&self.out).await.is_ok() && sock.flush().await.is_ok() };
        let ok = match self.write_timeout {
            Some(t) => match tokio::time::timeout(t, write).await {
                Ok(ok) => ok,
                Err(_) => {
                    debug!(client = %self.info.client_id, "write timed out: client is not reading");
                    self.write_timed_out = true;
                    false
                }
            },
            None => write.await,
        };
        if !ok {
            return false;
        }
        self.bytes_out += self.out.len() as u64;
        if self.out.capacity() > 256 * 1024 {
            self.out = BytesMut::new();
        } else {
            self.out.clear();
        }
        true
    }

    async fn event_loop<S: Io>(&mut self, sock: &mut S, rbuf: &mut BytesMut, keep_alive: Option<Duration>, my_gen: u64) -> DisconnectReason {
        let mut shutdown = self.shared.shutdown.subscribe();
        let max = self.cfg.max_packet_size;
        let mut deadline = keep_alive.map(|k| Instant::now() + k);
        self.drain_queue();
        loop {
            // Cheap stores read by admin tooling and slow-subscriber checks.
            self.session.backlog.store(self.pending.len() as u32, Ordering::Relaxed);
            self.session.inflight_n.store(self.inflight.len() as u32, Ordering::Relaxed);
            self.session.metrics.awaiting_rel.store(self.incoming_qos2.len() as u32, Ordering::Relaxed);
            if !self.flush(sock).await {
                return self.lost();
            }
            self.flush_stats();
            let ka_sleep = async {
                match deadline {
                    Some(d) => sleep_until(TInstant::from_std(d)).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = shutdown.changed() => return DisconnectReason::Shutdown,
                r = sock.read_buf(rbuf) => {
                    match r {
                        Ok(0) | Err(_) => return DisconnectReason::ConnectionLost,
                        Ok(n) => {
                            self.shared.stats.bytes_in.fetch_add(n as u64, Ordering::Relaxed);
                            self.session.metrics.bytes_in.fetch_add(n as u64, Ordering::Relaxed);
                            if let Some(k) = keep_alive {
                                deadline = Some(Instant::now() + k);
                            }
                        }
                    }
                    loop {
                        match codec::decode(rbuf, max, self.version) {
                            Ok(Some(p)) => {
                                if let Step::Close(r) = self.handle(p) {
                                    let _ = self.flush(sock).await;
                                    return r;
                                }
                                if self.out.len() > WRITE_HIGH_WATER && !self.flush(sock).await {
                                    return self.lost();
                                }
                            }
                            Ok(None) => break,
                            Err(e) => {
                                debug!(client = %self.info.client_id, "protocol error: {e}");
                                self.disconnect_reason = Some(e.reason());
                                return DisconnectReason::ProtocolError;
                            }
                        }
                    }
                    if rbuf.is_empty() && rbuf.capacity() > READ_BUF_MAX {
                        *rbuf = BytesMut::with_capacity(READ_BUF_MIN);
                    } else if rbuf.capacity() - rbuf.len() < 512 {
                        let grow = if rbuf.capacity() >= READ_BUF_MIN * 2 { READ_BUF_MAX } else { READ_BUF_MIN * 2 };
                        rbuf.reserve(grow);
                    }
                }
                _ = self.session.notify.notified() => {
                    if self.session.generation.load(Ordering::Acquire) != my_gen {
                        if self.shared.stopping.load(Ordering::Acquire) {
                            return DisconnectReason::Shutdown;
                        }
                        return match self.session.kick_reason.swap(kick::NONE, Ordering::AcqRel) {
                            kick::ADMIN => DisconnectReason::Kicked,
                            kick::SLOW => DisconnectReason::SlowConsumer,
                            kick::BANNED => DisconnectReason::Banned,
                            kick::REDIRECT => DisconnectReason::Redirected,
                            _ => DisconnectReason::TakenOver,
                        };
                    }
                    self.drain_queue();
                }
                _ = ka_sleep => return DisconnectReason::KeepAliveTimeout,
            }
        }
    }

    fn lost(&self) -> DisconnectReason {
        if self.write_timed_out {
            DisconnectReason::SlowConsumer
        } else {
            DisconnectReason::ConnectionLost
        }
    }

    #[inline]
    fn now_ms(&self) -> u64 {
        self.shared.started.elapsed().as_millis() as u64
    }

    #[inline]
    fn acked(&mut self) {
        if self.track_slow {
            self.session.last_ack_ms.store(self.now_ms(), Ordering::Relaxed);
        }
    }

    /// Subscription added for every client at connect (`Config::auto_subscribe`).
    fn auto_subscribe(&mut self, a: &features::AutoSubscribe) {
        let Some(filter) = features::expand(&a.topic, &self.info) else { return };
        let ok = valid_sub_filter(&filter)
            && self.shared.levels_ok(&filter)
            && self.shared.hooks.authorize(&self.info, Action::Subscribe, &filter)
            && self.shared.hooks.on_subscribe(&self.info, &filter, a.opts.qos);
        if !ok {
            debug!(client = %self.info.client_id, %filter, "auto-subscribe skipped (invalid or not authorized)");
            return;
        }
        let existed = self.shared.subscribe(&self.session, &filter, SubRecord { opts: a.opts, sub_id: None });
        let o = a.opts;
        if !filter.starts_with("$share/") && (o.retain_handling == 0 || (o.retain_handling == 1 && !existed)) {
            for m in self.shared.retained_for(&filter) {
                let qos = m.qos.min(o.qos);
                self.deliver(Delivery { msg: m, qos, retain: true, sub_ids: Vec::new() });
            }
        }
    }

    fn flush_stats(&mut self) {
        let st = &self.shared.stats;
        let m = &self.session.metrics;
        if self.sent > 0 {
            st.msgs_out.fetch_add(self.sent, Ordering::Relaxed);
            m.msgs_out.fetch_add(self.sent, Ordering::Relaxed);
            self.sent = 0;
        }
        if self.bytes_out > 0 {
            st.bytes_out.fetch_add(self.bytes_out, Ordering::Relaxed);
            m.bytes_out.fetch_add(self.bytes_out, Ordering::Relaxed);
            self.bytes_out = 0;
        }
    }

    fn drain_queue(&mut self) {
        let mut batch = std::mem::take(&mut self.scratch);
        self.session.take_queue(&mut batch);
        for d in batch.drain(..) {
            self.deliver(d);
        }
        self.scratch = batch;
    }

    #[inline]
    fn deliver(&mut self, d: Delivery) {
        if d.qos == QoS::AtMostOnce {
            self.write_publish(&d, 0, false);
            return;
        }
        if self.inflight.len() >= self.window as usize {
            self.pending.push_back(d);
            return;
        }
        let id = self.alloc_pkid();
        if self.write_publish(&d, id, false) {
            if self.inflight.is_empty() {
                // The ack clock starts with the first message in flight.
                self.acked();
            }
            self.inflight.insert(id, Inflight::Publish(d));
        }
    }

    fn fill_window(&mut self) {
        while self.inflight.len() < self.window as usize {
            match self.pending.pop_front() {
                Some(d) => self.deliver(d),
                None => break,
            }
        }
    }

    fn alloc_pkid(&mut self) -> u16 {
        loop {
            let id = self.next_pkid;
            self.next_pkid = self.next_pkid.wrapping_add(1).max(1);
            if !self.inflight.contains_key(&id) {
                return id;
            }
        }
    }

    /// Encode a PUBLISH. Returns false if it was not sent (expired, or too
    /// large for the client).
    #[inline]
    fn write_publish(&mut self, d: &Delivery, pkid: u16, dup: bool) -> bool {
        let m = &d.msg;
        let expiry = m.remaining_expiry();
        if expiry == Some(0) {
            self.shared.stats.drop(crate::stats::DropReason::Expired);
            return false;
        }
        let start = self.out.len();
        if self.v5() {
            let mut ov = PublishOverrides { subscription_ids: &d.sub_ids, message_expiry: expiry, ..Default::default() };
            if self.out_alias_max > 0 {
                match self.out_aliases.get(&m.topic) {
                    Some(a) => {
                        ov.topic_alias = Some(*a);
                        ov.omit_topic = !dup;
                    }
                    None if (self.out_aliases.len() as u16) < self.out_alias_max => {
                        let a = self.out_aliases.len() as u16 + 1;
                        self.out_aliases.insert(m.topic.clone(), a);
                        ov.topic_alias = Some(a);
                    }
                    None => {}
                }
            }
            codec::encode_publish_header(&mut self.out, V5, dup, d.qos, d.retain, &m.topic, pkid, m.props.as_deref(), &ov, m.payload.len());
        } else {
            codec::encode_publish_header(
                &mut self.out,
                self.version,
                dup,
                d.qos,
                d.retain,
                &m.topic,
                pkid,
                None,
                &PublishOverrides::default(),
                m.payload.len(),
            );
        }
        self.out.put_slice(&m.payload);
        if self.client_max_packet.is_some_and(|max| self.out.len() - start > max) {
            self.out.truncate(start);
            self.shared.stats.drop(crate::stats::DropReason::TooLarge);
            return false;
        }
        self.sent += 1;
        true
    }

    fn handle(&mut self, p: Packet) -> Step {
        trace!(client = %self.info.client_id, "<- {p:?}");
        let v5 = self.v5();
        match p {
            Packet::Publish(p) => {
                self.session.metrics.msgs_in.fetch_add(1, Ordering::Relaxed);
                let (qos, pkid) = (p.qos, p.pkid);
                // Resolve MQTT 5 topic aliases.
                let mut props = p.props;
                let mut topic = p.topic;
                if let Some(alias) = props.as_ref().and_then(|pr| pr.topic_alias) {
                    if alias == 0 || alias > self.cfg.topic_alias_maximum {
                        self.disconnect_reason = Some(reason::TOPIC_ALIAS_INVALID);
                        return Step::Close(DisconnectReason::ProtocolError);
                    }
                    if topic.is_empty() {
                        match self.in_aliases.get(&alias) {
                            Some(t) => topic = t.clone(),
                            None => {
                                self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
                                return Step::Close(DisconnectReason::ProtocolError);
                            }
                        }
                    } else {
                        // Copy: `topic` slices the whole packet buffer, which
                        // an alias would otherwise keep alive indefinitely.
                        self.in_aliases.insert(alias, Str::from(&*topic));
                    }
                    // Aliases are per-connection: strip before forwarding.
                    let mut pr = (**props.as_ref().unwrap()).clone();
                    pr.topic_alias = None;
                    props = if pr.is_empty() { None } else { Some(Arc::new(pr)) };
                } else if topic.is_empty() {
                    self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
                    return Step::Close(DisconnectReason::ProtocolError);
                }
                if props.as_ref().is_some_and(|pr| !pr.subscription_identifiers.is_empty()) {
                    self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
                    return Step::Close(DisconnectReason::ProtocolError);
                }
                // [MQTT-3.3.2-14] Response Topic must be a valid topic name.
                if props.as_ref().and_then(|pr| pr.response_topic.as_ref()).is_some_and(|t| !codec::valid_topic(t)) {
                    self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
                    return Step::Close(DisconnectReason::ProtocolError);
                }
                // Payload Format Indicator 1 = UTF-8: validate (spec: MAY;
                // reject with 0x99 rather than forward bad text).
                if props.as_ref().is_some_and(|pr| pr.payload_format_indicator == Some(1)) && std::str::from_utf8(&p.payload).is_err() {
                    let ack = Ack::with_reason(pkid, reason::PAYLOAD_FORMAT_INVALID);
                    match qos {
                        QoS::AtMostOnce => {}
                        QoS::AtLeastOnce => self.enc(&Packet::PubAck(ack)),
                        QoS::ExactlyOnce => self.enc(&Packet::PubRec(ack)),
                    }
                    return Step::Continue;
                }
                if qos > self.cfg.max_qos {
                    self.disconnect_reason = Some(reason::QOS_NOT_SUPPORTED);
                    return Step::Close(DisconnectReason::ProtocolError);
                }
                let mut retain = p.retain;
                if retain && !self.cfg.retain_available {
                    if v5 {
                        self.disconnect_reason = Some(reason::RETAIN_NOT_SUPPORTED);
                        return Step::Close(DisconnectReason::ProtocolError);
                    }
                    // MQTT 3.1.1 has no way to say so: deliver, do not retain.
                    retain = false;
                }
                if qos == QoS::ExactlyOnce {
                    if !self.incoming_qos2.insert(pkid) {
                        // Duplicate of a QoS 2 message we already routed.
                        self.enc(&Packet::PubRec(Ack::new(pkid)));
                        return Step::Continue;
                    }
                    if self.incoming_qos2.len() > self.cfg.receive_maximum as usize && v5 {
                        self.disconnect_reason = Some(reason::RECEIVE_MAXIMUM_EXCEEDED);
                        return Step::Close(DisconnectReason::ProtocolError);
                    }
                }
                let msg = Message {
                    topic,
                    payload: p.payload,
                    qos,
                    retain,
                    from: self.info.client_id.clone(),
                    timestamp: std::time::SystemTime::now(),
                    received: Instant::now(),
                    props,
                    origin_node: None,
                };
                let code = self.publish(msg);
                let ack = Ack::with_reason(pkid, if v5 { code } else { 0 });
                match qos {
                    QoS::AtMostOnce => {}
                    QoS::AtLeastOnce => self.enc(&Packet::PubAck(ack)),
                    QoS::ExactlyOnce => {
                        if code >= 0x80 {
                            // Failed QoS 2 ends the exchange here.
                            self.incoming_qos2.remove(&pkid);
                        }
                        self.enc(&Packet::PubRec(ack))
                    }
                }
            }
            Packet::PubRel(a) => {
                let code = if self.incoming_qos2.remove(&a.pkid) { 0 } else { reason::PACKET_ID_NOT_FOUND };
                self.enc(&Packet::PubComp(Ack::with_reason(a.pkid, if v5 { code } else { 0 })));
            }
            Packet::PubAck(a) | Packet::PubComp(a) => {
                self.inflight.remove(&a.pkid);
                self.acked();
                self.fill_window();
            }
            Packet::PubRec(a) => {
                self.acked();
                if a.reason >= 0x80 {
                    // Receiver refused it: the exchange is over.
                    self.inflight.remove(&a.pkid);
                    self.fill_window();
                } else {
                    if let Some(f) = self.inflight.get_mut(&a.pkid) {
                        *f = Inflight::Released;
                    }
                    self.enc(&Packet::PubRel(Ack::new(a.pkid)));
                }
            }
            Packet::Subscribe(s) => {
                let sub_id = s.props.as_ref().and_then(|p| p.subscription_identifiers.first().copied());
                let mut codes = Vec::with_capacity(s.filters.len());
                let mut retained = Vec::new();
                for f in &s.filters {
                    let rewritten = if self.cfg.rewrite.is_empty() { None } else { features::rewrite_filter(&self.cfg.rewrite, &f.filter, &self.info) };
                    let filter = rewritten.as_deref().unwrap_or(&f.filter);
                    let mut o = f.opts;
                    o.qos = o.qos.min(self.cfg.max_qos);
                    let shared_sub = filter.starts_with("$share/");
                    let wildcard = crate::router::parse_shared(filter).map(|(_, f)| f).unwrap_or(filter).contains(['+', '#']);
                    let full =
                        !self.session.inner.lock().subs.contains_key(filter) && self.session.inner.lock().subs.len() >= self.cfg.max_subscriptions_per_client;
                    // [MQTT-3.8.3-4] No Local on a shared subscription is a protocol error.
                    if o.no_local && filter.starts_with("$share/") {
                        self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
                        return Step::Close(DisconnectReason::ProtocolError);
                    }
                    let code = if !valid_sub_filter(filter) || !self.shared.levels_ok(filter) {
                        reason::TOPIC_FILTER_INVALID
                    } else if shared_sub && !self.cfg.shared_subscription {
                        reason::SHARED_SUBSCRIPTIONS_NOT_SUPPORTED
                    } else if wildcard && !self.cfg.wildcard_subscription {
                        reason::WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED
                    } else if full {
                        reason::QUOTA_EXCEEDED
                    } else if !self.shared.hooks.authorize(&self.info, Action::Subscribe, filter) || !self.shared.hooks.on_subscribe(&self.info, filter, o.qos)
                    {
                        reason::NOT_AUTHORIZED
                    } else {
                        let existed = self.shared.subscribe(&self.session, filter, SubRecord { opts: o, sub_id });
                        let send_retained = !filter.starts_with("$share/") && (o.retain_handling == 0 || (o.retain_handling == 1 && !existed));
                        if send_retained {
                            for m in self.shared.retained_for(filter) {
                                retained.push((m, o.qos, sub_id));
                            }
                        }
                        o.qos as u8
                    };
                    codes.push(code);
                }
                self.enc(&Packet::SubAck(SubAck { pkid: s.pkid, codes, props: None }));
                for (m, granted, sid) in retained {
                    let qos = m.qos.min(granted);
                    self.deliver(Delivery { msg: m, qos, retain: true, sub_ids: sid.into_iter().collect() });
                }
            }
            Packet::Unsubscribe(u) => {
                let mut codes = Vec::with_capacity(u.filters.len());
                for f in &u.filters {
                    let rewritten = if self.cfg.rewrite.is_empty() { None } else { features::rewrite_filter(&self.cfg.rewrite, f, &self.info) };
                    let f: &str = rewritten.as_deref().unwrap_or(f);
                    if self.shared.unsubscribe(&self.session, f) {
                        for h in self.shared.hooks.iter() {
                            h.on_unsubscribe(&self.info, f);
                        }
                        codes.push(reason::SUCCESS);
                    } else {
                        codes.push(reason::NO_SUBSCRIPTION_EXISTED);
                    }
                }
                self.enc(&Packet::UnsubAck(UnsubAck { pkid: u.pkid, codes: if v5 { codes } else { Vec::new() }, props: None }));
            }
            Packet::PingReq => self.enc(&Packet::PingResp),
            Packet::Disconnect(d) => {
                if let Some(e) = d.props.as_ref().and_then(|p| p.session_expiry_interval) {
                    if !self.session.persistent() && e > 0 {
                        // Can't turn a non-persistent session persistent here.
                        self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
                        return Step::Close(DisconnectReason::ProtocolError);
                    }
                    let max = self.shared.session_expiry_for(V5, false, Some(e));
                    self.session.expiry.store(max, Ordering::Relaxed);
                }
                if d.reason != reason::DISCONNECT_WITH_WILL {
                    self.will = None;
                }
                return Step::Close(DisconnectReason::Normal);
            }
            Packet::Auth(a) => return self.reauthenticate(a),
            Packet::Connect(_) | Packet::ConnAck(_) | Packet::SubAck(_) | Packet::UnsubAck(_) | Packet::PingResp => {
                self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
                return Step::Close(DisconnectReason::ProtocolError);
            }
        }
        Step::Continue
    }

    /// MQTT 5 re-authentication (AUTH 0x19, then 0x18 continuations).
    fn reauthenticate(&mut self, a: codec::Auth) -> Step {
        let Some((hook, method)) = self.auth_method.clone() else {
            // Re-auth is only allowed if the connection used enhanced auth.
            self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
            return Step::Close(DisconnectReason::ProtocolError);
        };
        let props = a.props.unwrap_or_default();
        if props.authentication_method.as_ref() != Some(&method) {
            self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
            return Step::Close(DisconnectReason::ProtocolError);
        }
        let mut state = match (a.reason, self.reauth.take()) {
            (reason::RE_AUTHENTICATE, None) => None,
            (reason::CONTINUE_AUTHENTICATION, Some(st)) => st,
            _ => {
                self.disconnect_reason = Some(reason::PROTOCOL_ERROR);
                return Step::Close(DisconnectReason::ProtocolError);
            }
        };
        let ci = ConnectInfo {
            client_id: &self.info.client_id,
            username: self.info.username.as_deref(),
            password: None,
            peer: self.info.peer,
            clean_session: false,
            protocol: self.version,
            listener: &self.info.listener,
        };
        let step = hook.auth_exchange(&ci, &method, props.authentication_data.as_deref(), &mut state);
        let auth = |reason: u8, data| {
            Packet::Auth(codec::Auth {
                reason,
                props: Some(Box::new(Properties { authentication_method: Some(method.clone()), authentication_data: data, ..Default::default() })),
            })
        };
        match step {
            crate::AuthStep::Continue(d) => {
                self.reauth = Some(state);
                self.enc(&auth(reason::CONTINUE_AUTHENTICATION, d));
            }
            crate::AuthStep::Success { data, username } => {
                if let Some(u) = username {
                    if self.info.username.as_deref() != Some(u.as_str()) {
                        // Identity may not change on re-authentication.
                        self.disconnect_reason = Some(reason::NOT_AUTHORIZED);
                        return Step::Close(DisconnectReason::ProtocolError);
                    }
                }
                self.enc(&auth(reason::SUCCESS, data));
            }
            crate::AuthStep::Fail(code) => {
                self.disconnect_reason = Some(code);
                return Step::Close(DisconnectReason::ProtocolError);
            }
        }
        Step::Continue
    }

    /// Authorize, run hooks, dispatch. Returns an MQTT 5 PUBACK reason.
    #[inline]
    fn publish(&mut self, mut msg: Message) -> u8 {
        if !self.cfg.rewrite.is_empty() {
            if let Some(t) = features::rewrite_topic(&self.cfg.rewrite, &msg.topic, &self.info) {
                msg.topic = Str::from(t);
            }
        }
        if !self.shared.levels_ok(&msg.topic) {
            return reason::TOPIC_NAME_INVALID;
        }
        if let Some(parsed) = features::parse_delayed(&msg.topic) {
            return self.publish_delayed(msg.clone(), parsed);
        }
        // Reserved `$` namespaces ($SYS, $sparkplug, $events...) belong to
        // the broker; `$admin/` is passed to plugins, which gate it.
        if msg.topic.starts_with('$') && !self.cfg.allow_dollar_publish && !msg.topic.starts_with("$admin/") {
            self.shared.stats.drop(crate::stats::DropReason::NotAuthorized);
            return reason::NOT_AUTHORIZED;
        }
        let hooks = &self.shared.hooks;
        if !hooks.authorize(&self.info, Action::Publish, &msg.topic) {
            debug!(client = %self.info.client_id, topic = %msg.topic, "publish denied");
            self.shared.stats.drop(crate::stats::DropReason::NotAuthorized);
            return reason::NOT_AUTHORIZED;
        }
        if hooks.on_publish(&self.info, &mut msg) == Flow::Drop {
            // `$admin/` requests are answered by plugins, not dropped.
            if !msg.topic.starts_with("$admin/") {
                self.shared.stats.drop(crate::stats::DropReason::Plugin);
            }
            return reason::SUCCESS;
        }
        if self.shared.dispatch(Arc::new(msg)) == 0 {
            reason::NO_MATCHING_SUBSCRIBERS
        } else {
            reason::SUCCESS
        }
    }

    /// `$delayed/<secs>/<topic>`: authorize now, publish later.
    fn publish_delayed(&mut self, mut msg: Message, parsed: Option<(u64, &str)>) -> u8 {
        let s = self.shared.clone();
        let Some(dc) = &s.cfg.load().delayed else { return reason::NOT_AUTHORIZED };
        let Some((secs, topic)) = parsed else { return reason::TOPIC_NAME_INVALID };
        if secs > dc.max_delay.as_secs() {
            return reason::IMPLEMENTATION_SPECIFIC;
        }
        if s.delayed.len() >= dc.max_messages {
            return reason::QUOTA_EXCEEDED;
        }
        if topic.starts_with('$') && !s.cfg.load().allow_dollar_publish {
            return reason::NOT_AUTHORIZED;
        }
        if !s.hooks.authorize(&self.info, Action::Publish, topic) {
            return reason::NOT_AUTHORIZED;
        }
        msg.topic = Str::from(topic);
        if secs == 0 {
            return self.publish(msg);
        }
        s.delayed.schedule(&s, Duration::from_secs(secs), self.info.clone(), msg);
        reason::SUCCESS
    }

    fn close(mut self, reason: DisconnectReason) {
        self.flush_stats();
        let shared = self.shared.clone();
        shared.stats.connections.fetch_sub(1, Ordering::Relaxed);
        let s = self.session.clone();
        s.connected.store(false, Ordering::Release);
        s.metrics.disconnected_at.store(crate::session::unix_ms(), Ordering::Relaxed);
        s.inflight_n.store(0, Ordering::Relaxed);
        s.backlog.store(0, Ordering::Relaxed);
        // Last will, possibly delayed (MQTT 5 Will Delay Interval).
        if let Some(w) = self.will.take() {
            if reason != DisconnectReason::Shutdown {
                let delay = w.props.will_delay_interval.unwrap_or(0).min(s.expiry.load(Ordering::Relaxed));
                let mut wprops = w.props.clone();
                wprops.will_delay_interval = None;
                let msg = Message::new(w.topic, w.payload, w.qos, w.retain, self.info.client_id.clone()).with_props(wprops);
                if delay == 0 {
                    self.publish(msg);
                } else {
                    let weak = Arc::downgrade(&shared);
                    let sess = s.clone();
                    let info = self.info.clone();
                    // The session's generation moves on if the client reconnects.
                    let gen = s.generation.load(Ordering::Acquire);
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(delay as u64)).await;
                        let Some(shared) = weak.upgrade() else { return };
                        if sess.generation.load(Ordering::Acquire) == gen && !sess.connected.load(Ordering::Acquire) {
                            let mut m = msg;
                            if shared.hooks.authorize(&info, Action::Publish, &m.topic) && shared.hooks.on_publish(&info, &mut m) == Flow::Continue {
                                shared.dispatch(Arc::new(m));
                            }
                        }
                    });
                }
            }
        }
        if !s.persistent() {
            shared.drop_session(&s);
        } else {
            let mut inner = s.inner.lock();
            let mut inflight: Vec<(u16, Inflight)> = self.inflight.drain().collect();
            inflight.sort_by_key(|(id, _)| *id);
            inner.parked = Parked { inflight, incoming_qos2: std::mem::take(&mut self.incoming_qos2) };
            for d in self.pending.drain(..).rev() {
                inner.queue.push_front(d);
            }
            if !s.queue_qos0 {
                inner.queue.retain(|d| d.qos != QoS::AtMostOnce);
            }
            if s.max_queued_bytes > 0 {
                inner.queued_bytes = inner.queue.iter().map(|d| d.msg.payload.len()).sum();
            }
            let now = Instant::now();
            inner.disconnected_at = Some(now);
            // Under the session lock, so offline messages queued from now on
            // are appended after this snapshot (same order as in memory).
            if s.stored.load(Ordering::Acquire) {
                if let Some(st) = shared.store.get() {
                    st.queue_replace(&s.client_id, inner.queue.iter());
                    s.queue_seq.store(inner.queue.len() as u64, Ordering::Relaxed);
                    st.session(&s.client_id, store::encode_session(s.expiry.load(Ordering::Relaxed), Some(now), Some(&self.info), &inner.parked));
                }
            }
        }
        for h in shared.hooks.iter() {
            h.on_disconnected(&self.info, reason);
        }
        debug!(client = %self.info.client_id, ?reason, "disconnected");
    }
}

fn valid_sub_filter(f: &str) -> bool {
    match crate::router::parse_shared(f) {
        Some((_, inner)) => codec::valid_filter(inner),
        None => !f.starts_with("$share/") && codec::valid_filter(f),
    }
}

#[cfg(test)]
mod size_probe {
    /// Per-connection task size is per-connection memory: keep it small.
    #[tokio::test]
    async fn connection_task_stays_small() {
        let b = crate::Broker::builder().build();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s = tokio::net::TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
        let f = super::run(b.shared.clone(), s, "127.0.0.1:1".parse().unwrap(), "x".into());
        assert!(std::mem::size_of_val(&f) < 4096, "conn future is {} bytes", std::mem::size_of_val(&f));
        let s2 = tokio::net::TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
        let g = crate::listener::serve(b.shared.clone(), crate::ListenerKind::Tcp, s2, "127.0.0.1:1".parse().unwrap(), "x".into());
        assert!(std::mem::size_of_val(&g) < 4096, "serve future is {} bytes", std::mem::size_of_val(&g));
    }
}
