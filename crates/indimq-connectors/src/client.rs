//! Minimal async MQTT 3.1.1 / 5 client on top of `indimq-codec`. Used by the
//! bridge connector and the test suite; not a general-purpose client.

use std::{io, sync::Arc, time::Duration};

use bytes::{Bytes, BytesMut};
use indimq_codec::{
    self as codec, reason, Ack, ConnAck, Connect, LastWill, Packet, Properties, Publish, QoS, Str, SubAck, SubOptions, Subscribe, SubscribeFilter, Unsubscribe,
    V311,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
};

/// Answers a server AUTH challenge with the next client data.
pub type AuthHandler<'a> = Box<dyn FnMut(Option<&[u8]>) -> Option<Vec<u8>> + Send + 'a>;

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

#[derive(Debug, Clone)]
pub struct ConnectOptions {
    pub client_id: String,
    /// 4 = MQTT 3.1.1 (default), 5 = MQTT 5.
    pub protocol: u8,
    pub clean_session: bool,
    pub keep_alive: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub will: Option<LastWill>,
    /// MQTT 5 CONNECT properties.
    pub props: Properties,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        ConnectOptions {
            client_id: String::new(),
            protocol: V311,
            clean_session: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            props: Properties::default(),
        }
    }
}

pub struct Client {
    sock: Box<dyn Stream>,
    /// Packets read while waiting for a specific ack, returned by `recv` later.
    stash: std::collections::VecDeque<Packet>,
    rbuf: BytesMut,
    wbuf: BytesMut,
    next_id: u16,
    pub version: u8,
    pub connack: ConnAck,
    pub session_present: bool,
}

fn proto(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

impl Client {
    pub async fn connect(addr: &str, o: ConnectOptions) -> io::Result<Client> {
        let sock = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(addr))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timeout"))??;
        sock.set_nodelay(true)?;
        Client::connect_stream(Box::new(sock), o).await
    }

    /// Connect over an already established transport (TLS, WebSocket...).
    pub async fn connect_stream(sock: Box<dyn Stream>, o: ConnectOptions) -> io::Result<Client> {
        Client::connect_auth(sock, o, None).await
    }

    /// Connect with MQTT 5 enhanced authentication: put the method and the
    /// first data in `o.props`; `on_auth` answers each server challenge
    /// (return `None` to give up).
    pub async fn connect_auth(sock: Box<dyn Stream>, o: ConnectOptions, mut on_auth: Option<AuthHandler<'_>>) -> io::Result<Client> {
        let version = o.protocol;
        let mut c = Client {
            sock,
            stash: Default::default(),
            rbuf: BytesMut::with_capacity(16 * 1024),
            wbuf: BytesMut::new(),
            next_id: 1,
            version,
            connack: ConnAck { session_present: false, code: 0, props: Properties::default() },
            session_present: false,
        };
        c.send(&Packet::Connect(Box::new(Connect {
            protocol_level: version,
            clean_session: o.clean_session,
            keep_alive: o.keep_alive,
            client_id: Str::from(o.client_id),
            will: o.will,
            username: o.username.map(Str::from),
            password: o.password.map(|p| Bytes::from(p.into_bytes())),
            props: o.props,
        })))
        .await?;
        loop {
            match c.recv().await? {
                // MQTT 5 enhanced authentication: answer each AUTH challenge.
                Packet::Auth(a) if a.reason == reason::CONTINUE_AUTHENTICATION => {
                    let props = a.props.unwrap_or_default();
                    let reply = match on_auth.as_mut() {
                        Some(f) => f(props.authentication_data.as_deref()),
                        None => None,
                    };
                    let Some(reply) = reply else { return Err(proto("server sent AUTH but no handler / handler gave up")) };
                    let p =
                        Properties { authentication_method: props.authentication_method, authentication_data: Some(Bytes::from(reply)), ..Default::default() };
                    c.send(&Packet::Auth(codec::Auth { reason: reason::CONTINUE_AUTHENTICATION, props: Some(Box::new(p)) })).await?;
                }
                other => break c.finish_connect(other),
            }
        }
    }

    fn finish_connect(mut self, p: Packet) -> io::Result<Client> {
        let c = &mut self;
        match p {
            Packet::ConnAck(a) if a.code == reason::SUCCESS => {
                c.session_present = a.session_present;
                c.connack = *a;
                Ok(self)
            }
            Packet::ConnAck(a) => Err(io::Error::new(io::ErrorKind::PermissionDenied, format!("connect refused: 0x{:02x}", a.code))),
            p => Err(proto(format!("expected CONNACK, got {p:?}"))),
        }
    }

    pub fn next_pkid(&mut self) -> u16 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        id
    }

    /// Queue a packet without flushing.
    pub fn queue(&mut self, p: &Packet) {
        codec::encode(p, &mut self.wbuf, self.version);
    }

    pub async fn flush(&mut self) -> io::Result<()> {
        if !self.wbuf.is_empty() {
            self.sock.write_all(&self.wbuf).await?;
            self.sock.flush().await?;
            self.wbuf.clear();
        }
        Ok(())
    }

    pub async fn send(&mut self, p: &Packet) -> io::Result<()> {
        self.queue(p);
        self.flush().await
    }

    pub async fn recv(&mut self) -> io::Result<Packet> {
        if let Some(p) = self.stash.pop_front() {
            return Ok(p);
        }
        self.recv_wire().await
    }

    /// Wait for a packet matching `f`, keeping everything else for `recv`.
    async fn wait_for<T>(&mut self, mut f: impl FnMut(&Packet) -> Option<T>) -> io::Result<T> {
        loop {
            let p = self.recv_wire().await?;
            match f(&p) {
                Some(v) => return Ok(v),
                None => self.stash.push_back(p),
            }
        }
    }

    async fn recv_wire(&mut self) -> io::Result<Packet> {
        loop {
            if let Some(p) = codec::decode(&mut self.rbuf, 256 << 20, self.version).map_err(proto)? {
                return Ok(p);
            }
            if self.sock.read_buf(&mut self.rbuf).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
    }

    pub async fn recv_timeout(&mut self, d: Duration) -> io::Result<Option<Packet>> {
        match tokio::time::timeout(d, self.recv()).await {
            Ok(r) => r.map(Some),
            Err(_) => Ok(None),
        }
    }

    pub fn publish_packet(&mut self, topic: &str, payload: impl Into<Bytes>, qos: QoS, retain: bool) -> Packet {
        let pkid = if qos == QoS::AtMostOnce { 0 } else { self.next_pkid() };
        Packet::Publish(Publish { dup: false, qos, retain, topic: topic.into(), pkid, payload: payload.into(), props: None })
    }

    /// Publish and, for QoS 1/2, complete the handshake. Returns the
    /// MQTT 5 reason code from PUBACK/PUBREC (0 for QoS 0 and 3.x).
    pub async fn publish(&mut self, topic: &str, payload: impl Into<Bytes>, qos: QoS, retain: bool) -> io::Result<u8> {
        let p = self.publish_packet(topic, payload, qos, retain);
        self.publish_raw(p).await
    }

    pub async fn publish_with(&mut self, topic: &str, payload: impl Into<Bytes>, qos: QoS, retain: bool, props: Properties) -> io::Result<u8> {
        let mut p = self.publish_packet(topic, payload, qos, retain);
        if let Packet::Publish(pp) = &mut p {
            pp.props = (!props.is_empty()).then(|| Arc::new(props));
        }
        self.publish_raw(p).await
    }

    pub async fn publish_raw(&mut self, p: Packet) -> io::Result<u8> {
        self.send(&p).await?;
        let Packet::Publish(p) = p else { return Err(proto("not a publish")) };
        match p.qos {
            QoS::AtMostOnce => Ok(0),
            QoS::AtLeastOnce => {
                self.wait_for(|x| matches!(x, Packet::PubAck(a) if a.pkid == p.pkid).then(|| if let Packet::PubAck(a) = x { a.reason } else { 0 })).await
            }
            QoS::ExactlyOnce => {
                let code = self
                    .wait_for(|x| match x {
                        Packet::PubRec(a) if a.pkid == p.pkid => Some(a.reason),
                        _ => None,
                    })
                    .await?;
                if code >= 0x80 {
                    return Ok(code);
                }
                self.send(&Packet::PubRel(Ack::new(p.pkid))).await?;
                self.wait_for(|x| matches!(x, Packet::PubComp(a) if a.pkid == p.pkid).then_some(())).await?;
                Ok(code)
            }
        }
    }

    /// Subscribe; returns SUBACK codes (granted QoS or failure >= 0x80).
    pub async fn subscribe(&mut self, filters: &[(&str, QoS)]) -> io::Result<Vec<u8>> {
        let f = filters.iter().map(|(f, q)| SubscribeFilter { filter: Str::from(*f), opts: SubOptions::qos(*q) }).collect();
        Ok(self.subscribe_with(f, None).await?.codes)
    }

    pub async fn subscribe_with(&mut self, filters: Vec<SubscribeFilter>, sub_id: Option<u32>) -> io::Result<SubAck> {
        let pkid = self.next_pkid();
        let props = sub_id.map(|id| Box::new(Properties { subscription_identifiers: vec![id], ..Default::default() }));
        self.send(&Packet::Subscribe(Subscribe { pkid, filters, props })).await?;
        self.wait_for(|x| match x {
            Packet::SubAck(a) if a.pkid == pkid => Some(a.clone()),
            _ => None,
        })
        .await
    }

    /// Unsubscribe; returns UNSUBACK reason codes (MQTT 5) or an empty vec.
    pub async fn unsubscribe(&mut self, filters: &[&str]) -> io::Result<Vec<u8>> {
        let pkid = self.next_pkid();
        self.send(&Packet::Unsubscribe(Unsubscribe { pkid, filters: filters.iter().map(|f| Str::from(*f)).collect(), props: None })).await?;
        self.wait_for(|x| match x {
            Packet::UnsubAck(a) if a.pkid == pkid => Some(a.codes.clone()),
            _ => None,
        })
        .await
    }

    /// Receive the next PUBLISH, acknowledging it as the protocol requires.
    pub async fn next_publish(&mut self) -> io::Result<Publish> {
        loop {
            match self.recv().await? {
                Packet::Publish(p) => {
                    match p.qos {
                        QoS::AtMostOnce => {}
                        QoS::AtLeastOnce => self.send(&Packet::PubAck(Ack::new(p.pkid))).await?,
                        QoS::ExactlyOnce => self.send(&Packet::PubRec(Ack::new(p.pkid))).await?,
                    }
                    return Ok(p);
                }
                Packet::PubRel(a) => self.send(&Packet::PubComp(Ack::new(a.pkid))).await?,
                _ => {}
            }
        }
    }

    pub async fn disconnect(mut self) -> io::Result<()> {
        self.send(&Packet::Disconnect(Default::default())).await?;
        self.sock.shutdown().await
    }

    /// MQTT 5 DISCONNECT with a reason / properties.
    pub async fn disconnect_with(mut self, d: codec::Disconnect) -> io::Result<()> {
        self.send(&Packet::Disconnect(d)).await?;
        self.sock.shutdown().await
    }

    /// Drop the socket without DISCONNECT (triggers the will).
    pub fn abort(self) {}
}
