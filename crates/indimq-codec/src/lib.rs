//! Zero-copy MQTT 3.1, 3.1.1 and 5.0 packet codec.
//!
//! * `no_std` + `alloc` (disable the default `std` feature).
//! * Decoding slices topics and payloads out of the receive buffer as
//!   [`Bytes`], so fan-out to many subscribers never copies a payload.
//! * No async runtime dependency: usable by brokers, clients and tools.
//!
//! Every packet type is shared between versions; MQTT 5-only fields
//! (properties, reason codes, subscription options) are simply ignored when
//! encoding for 3.x.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use core::fmt;

#[cfg(feature = "mqttsn")]
pub mod mqttsn;
mod props;
#[cfg(feature = "sparkplug")]
pub mod sparkplug;
mod topic;
pub use props::{decode_properties, encode_properties, properties_len, Properties, Skip};
pub use topic::{has_control_chars, matches, valid_filter, valid_topic, Str};

pub const V31: u8 = 3;
pub const V311: u8 = 4;
pub const V5: u8 = 5;

/// MQTT 5 reason codes (also used for 3.x CONNACK return codes 0..=5).
pub mod reason {
    pub const SUCCESS: u8 = 0x00;
    pub const GRANTED_QOS1: u8 = 0x01;
    pub const GRANTED_QOS2: u8 = 0x02;
    pub const DISCONNECT_WITH_WILL: u8 = 0x04;
    pub const NO_MATCHING_SUBSCRIBERS: u8 = 0x10;
    pub const NO_SUBSCRIPTION_EXISTED: u8 = 0x11;
    pub const CONTINUE_AUTHENTICATION: u8 = 0x18;
    pub const RE_AUTHENTICATE: u8 = 0x19;
    pub const UNSPECIFIED_ERROR: u8 = 0x80;
    pub const MALFORMED_PACKET: u8 = 0x81;
    pub const PROTOCOL_ERROR: u8 = 0x82;
    pub const IMPLEMENTATION_SPECIFIC: u8 = 0x83;
    pub const UNSUPPORTED_PROTOCOL_VERSION: u8 = 0x84;
    pub const CLIENT_ID_NOT_VALID: u8 = 0x85;
    pub const BAD_USERNAME_OR_PASSWORD: u8 = 0x86;
    pub const NOT_AUTHORIZED: u8 = 0x87;
    pub const SERVER_UNAVAILABLE: u8 = 0x88;
    pub const SERVER_BUSY: u8 = 0x89;
    pub const BANNED: u8 = 0x8A;
    pub const SERVER_SHUTTING_DOWN: u8 = 0x8B;
    pub const BAD_AUTHENTICATION_METHOD: u8 = 0x8C;
    pub const KEEP_ALIVE_TIMEOUT: u8 = 0x8D;
    pub const SESSION_TAKEN_OVER: u8 = 0x8E;
    pub const TOPIC_FILTER_INVALID: u8 = 0x8F;
    pub const TOPIC_NAME_INVALID: u8 = 0x90;
    pub const PACKET_ID_NOT_FOUND: u8 = 0x92;
    pub const RECEIVE_MAXIMUM_EXCEEDED: u8 = 0x93;
    pub const TOPIC_ALIAS_INVALID: u8 = 0x94;
    pub const PACKET_TOO_LARGE: u8 = 0x95;
    pub const MESSAGE_RATE_TOO_HIGH: u8 = 0x96;
    pub const QUOTA_EXCEEDED: u8 = 0x97;
    pub const ADMINISTRATIVE_ACTION: u8 = 0x98;
    pub const PAYLOAD_FORMAT_INVALID: u8 = 0x99;
    pub const RETAIN_NOT_SUPPORTED: u8 = 0x9A;
    pub const QOS_NOT_SUPPORTED: u8 = 0x9B;
    pub const USE_ANOTHER_SERVER: u8 = 0x9C;
    pub const SERVER_MOVED: u8 = 0x9D;
    pub const SHARED_SUBSCRIPTIONS_NOT_SUPPORTED: u8 = 0x9E;
    pub const CONNECTION_RATE_EXCEEDED: u8 = 0x9F;
    pub const SUBSCRIPTION_IDS_NOT_SUPPORTED: u8 = 0xA1;
    pub const WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED: u8 = 0xA2;

    /// Map an MQTT 5 CONNACK reason to the closest 3.x return code.
    pub fn connack_v3(code: u8) -> u8 {
        match code {
            0 => 0,
            UNSUPPORTED_PROTOCOL_VERSION => 1,
            CLIENT_ID_NOT_VALID => 2,
            SERVER_UNAVAILABLE | SERVER_BUSY | SERVER_SHUTTING_DOWN | USE_ANOTHER_SERVER | SERVER_MOVED => 3,
            BAD_USERNAME_OR_PASSWORD => 4,
            _ => 5,
        }
    }
}

/// Quality of service level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(u8)]
pub enum QoS {
    #[default]
    AtMostOnce = 0,
    AtLeastOnce = 1,
    ExactlyOnce = 2,
}

impl QoS {
    pub fn from_u8(v: u8) -> Result<QoS, Error> {
        match v {
            0 => Ok(QoS::AtMostOnce),
            1 => Ok(QoS::AtLeastOnce),
            2 => Ok(QoS::ExactlyOnce),
            _ => Err(Error::InvalidQoS(v)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    InvalidPacketType(u8),
    InvalidQoS(u8),
    InvalidFlags(u8),
    MalformedLength,
    PacketTooLarge(usize),
    UnexpectedEof,
    InvalidUtf8,
    InvalidProtocol,
    InvalidTopic,
    ZeroPacketId,
    EmptySubscription,
    UnknownProperty(u8),
    DuplicateProperty,
    ProtocolViolation,
}

impl Error {
    /// MQTT 5 DISCONNECT reason for this error.
    pub fn reason(&self) -> u8 {
        match self {
            Error::PacketTooLarge(_) => reason::PACKET_TOO_LARGE,
            Error::InvalidTopic => reason::TOPIC_NAME_INVALID,
            Error::ProtocolViolation | Error::InvalidProtocol => reason::PROTOCOL_ERROR,
            _ => reason::MALFORMED_PACKET,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[cfg(feature = "std")]
impl std::error::Error for Error {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastWill {
    pub topic: Str,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    pub props: Properties,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connect {
    /// 3 = MQTT 3.1, 4 = MQTT 3.1.1, 5 = MQTT 5.
    pub protocol_level: u8,
    /// "Clean session" (3.x) / "clean start" (5).
    pub clean_session: bool,
    pub keep_alive: u16,
    pub client_id: Str,
    pub will: Option<LastWill>,
    pub username: Option<Str>,
    pub password: Option<Bytes>,
    pub props: Properties,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnAck {
    pub session_present: bool,
    /// MQTT 5 reason code; mapped to a 3.x return code when encoding 3.x.
    pub code: u8,
    pub props: Properties,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    pub dup: bool,
    pub qos: QoS,
    pub retain: bool,
    /// May be empty in MQTT 5 when a topic alias is used.
    pub topic: Str,
    /// 0 for QoS 0.
    pub pkid: u16,
    pub payload: Bytes,
    /// MQTT 5 properties, shared so fan-out is a refcount bump.
    pub props: Option<Arc<Properties>>,
}

/// PUBACK, PUBREC, PUBREL, PUBCOMP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ack {
    pub pkid: u16,
    pub reason: u8,
    pub props: Option<Box<Properties>>,
}

impl Ack {
    pub fn new(pkid: u16) -> Ack {
        Ack { pkid, reason: 0, props: None }
    }
    pub fn with_reason(pkid: u16, reason: u8) -> Ack {
        Ack { pkid, reason, props: None }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SubOptions {
    pub qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    /// 0 = send retained, 1 = only for new subscriptions, 2 = never.
    pub retain_handling: u8,
}

impl SubOptions {
    pub fn qos(qos: QoS) -> SubOptions {
        SubOptions { qos, ..Default::default() }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeFilter {
    pub filter: Str,
    pub opts: SubOptions,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscribe {
    pub pkid: u16,
    pub filters: Vec<SubscribeFilter>,
    pub props: Option<Box<Properties>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubAck {
    pub pkid: u16,
    /// Granted QoS (0..=2) or a failure reason (>= 0x80).
    pub codes: Vec<u8>,
    pub props: Option<Box<Properties>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsubscribe {
    pub pkid: u16,
    pub filters: Vec<Str>,
    pub props: Option<Box<Properties>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsubAck {
    pub pkid: u16,
    /// MQTT 5 only; empty for 3.x.
    pub codes: Vec<u8>,
    pub props: Option<Box<Properties>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Disconnect {
    pub reason: u8,
    pub props: Option<Box<Properties>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Auth {
    pub reason: u8,
    pub props: Option<Box<Properties>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Packet {
    Connect(Box<Connect>),
    ConnAck(Box<ConnAck>),
    Publish(Publish),
    PubAck(Ack),
    PubRec(Ack),
    PubRel(Ack),
    PubComp(Ack),
    Subscribe(Subscribe),
    SubAck(SubAck),
    Unsubscribe(Unsubscribe),
    UnsubAck(UnsubAck),
    PingReq,
    PingResp,
    Disconnect(Disconnect),
    Auth(Auth),
}

// ---------------------------------------------------------------- helpers

#[inline]
pub(crate) fn varint_len(len: usize) -> usize {
    match len {
        0..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        _ => 4,
    }
}

#[inline]
pub(crate) fn put_varint(out: &mut BytesMut, mut len: usize) {
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.put_u8(byte);
        if len == 0 {
            break;
        }
    }
}

pub(crate) fn read_varint(b: &mut Bytes) -> Result<usize, Error> {
    let mut v = 0usize;
    for i in 0..4 {
        need(b, 1)?;
        let byte = b.get_u8();
        v |= ((byte & 0x7F) as usize) << (7 * i);
        if byte & 0x80 == 0 {
            return Ok(v);
        }
    }
    Err(Error::MalformedLength)
}

#[inline]
fn need(b: &Bytes, n: usize) -> Result<(), Error> {
    if b.remaining() < n {
        Err(Error::UnexpectedEof)
    } else {
        Ok(())
    }
}

#[inline]
fn nonzero_id(b: &mut Bytes) -> Result<u16, Error> {
    need(b, 2)?;
    match b.get_u16() {
        0 => Err(Error::ZeroPacketId),
        id => Ok(id),
    }
}

#[inline]
pub(crate) fn read_bin(b: &mut Bytes) -> Result<Bytes, Error> {
    need(b, 2)?;
    let len = b.get_u16() as usize;
    need(b, len)?;
    Ok(b.split_to(len))
}

#[inline]
pub(crate) fn read_str(b: &mut Bytes) -> Result<Str, Error> {
    Str::try_from_bytes(read_bin(b)?)
}

#[inline]
fn put_bin(out: &mut BytesMut, s: &[u8]) {
    out.put_u16(s.len() as u16);
    out.put_slice(s);
}

fn opt_props(b: &mut Bytes, v5: bool) -> Result<Option<Box<Properties>>, Error> {
    if !v5 || !b.has_remaining() {
        return Ok(None);
    }
    let p = decode_properties(b)?;
    Ok(if p.is_empty() { None } else { Some(Box::new(p)) })
}

// ---------------------------------------------------------------- decoding

/// Try to decode one packet from the front of `buf`.
///
/// `version` is the protocol level negotiated in CONNECT (use [`V311`]
/// before CONNECT; CONNECT itself carries its version). Returns `Ok(None)`
/// when more bytes are needed.
pub fn decode(buf: &mut BytesMut, max_packet_size: usize, version: u8) -> Result<Option<Packet>, Error> {
    if buf.len() < 2 {
        return Ok(None);
    }
    let header = buf[0];
    let mut remaining: usize = 0;
    let mut shift = 0;
    let mut i = 1;
    loop {
        if i >= buf.len() {
            return Ok(None);
        }
        let b = buf[i];
        remaining |= ((b & 0x7F) as usize) << shift;
        i += 1;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 21 {
            return Err(Error::MalformedLength);
        }
    }
    let total = i + remaining;
    if total > max_packet_size {
        return Err(Error::PacketTooLarge(total));
    }
    if buf.len() < total {
        buf.reserve(total - buf.len());
        return Ok(None);
    }
    let mut frame = buf.split_to(total).freeze();
    frame.advance(i);
    decode_body(header, frame, version == V5).map(Some)
}

fn decode_ack(b: &mut Bytes, v5: bool) -> Result<Ack, Error> {
    let pkid = nonzero_id(b)?;
    let reason = if v5 && b.has_remaining() { b.get_u8() } else { 0 };
    let props = opt_props(b, v5)?;
    Ok(Ack { pkid, reason, props })
}

fn decode_body(header: u8, mut b: Bytes, v5: bool) -> Result<Packet, Error> {
    let ptype = header >> 4;
    let flags = header & 0x0F;
    let expect_flags = |want: u8| if flags == want { Ok(()) } else { Err(Error::InvalidFlags(flags)) };
    Ok(match ptype {
        1 => {
            expect_flags(0)?;
            Packet::Connect(Box::new(decode_connect(&mut b)?))
        }
        2 => {
            expect_flags(0)?;
            need(&b, 2)?;
            let sp = b.get_u8() & 1 == 1;
            let code = b.get_u8();
            let props = if v5 && b.has_remaining() { decode_properties(&mut b)? } else { Properties::default() };
            Packet::ConnAck(Box::new(ConnAck { session_present: sp, code, props }))
        }
        3 => {
            let qos = QoS::from_u8((flags >> 1) & 0b11)?;
            let topic = read_str(&mut b)?;
            if topic.contains(['+', '#']) || (!v5 && topic.is_empty()) || has_control_chars(&topic) {
                return Err(Error::InvalidTopic);
            }
            let pkid = if qos != QoS::AtMostOnce { nonzero_id(&mut b)? } else { 0 };
            let props = if v5 {
                let p = decode_properties(&mut b)?;
                if p.is_empty() {
                    None
                } else {
                    Some(Arc::new(p))
                }
            } else {
                None
            };
            Packet::Publish(Publish { dup: flags & 0b1000 != 0, qos, retain: flags & 1 != 0, topic, pkid, payload: b, props })
        }
        4 => {
            expect_flags(0)?;
            Packet::PubAck(decode_ack(&mut b, v5)?)
        }
        5 => {
            expect_flags(0)?;
            Packet::PubRec(decode_ack(&mut b, v5)?)
        }
        6 => {
            expect_flags(0b0010)?;
            Packet::PubRel(decode_ack(&mut b, v5)?)
        }
        7 => {
            expect_flags(0)?;
            Packet::PubComp(decode_ack(&mut b, v5)?)
        }
        8 => {
            expect_flags(0b0010)?;
            let pkid = nonzero_id(&mut b)?;
            let props = if v5 { Some(decode_properties(&mut b)?).filter(|p| !p.is_empty()).map(Box::new) } else { None };
            let mut filters = Vec::new();
            while b.has_remaining() {
                let filter = read_str(&mut b)?;
                need(&b, 1)?;
                let o = b.get_u8();
                let reserved = if v5 { 0xC0 } else { 0xFC };
                if o & reserved != 0 || (o >> 4) & 0b11 == 3 {
                    return Err(Error::InvalidFlags(o));
                }
                let opts = SubOptions {
                    qos: QoS::from_u8(o & 0b11)?,
                    no_local: v5 && o & 0b100 != 0,
                    retain_as_published: v5 && o & 0b1000 != 0,
                    retain_handling: if v5 { (o >> 4) & 0b11 } else { 0 },
                };
                filters.push(SubscribeFilter { filter, opts });
            }
            if filters.is_empty() {
                return Err(Error::EmptySubscription);
            }
            Packet::Subscribe(Subscribe { pkid, filters, props })
        }
        9 => {
            expect_flags(0)?;
            let pkid = nonzero_id(&mut b)?;
            let props = opt_props_prefix(&mut b, v5)?;
            Packet::SubAck(SubAck { pkid, codes: b.to_vec(), props })
        }
        10 => {
            expect_flags(0b0010)?;
            let pkid = nonzero_id(&mut b)?;
            let props = opt_props_prefix(&mut b, v5)?;
            let mut filters = Vec::new();
            while b.has_remaining() {
                filters.push(read_str(&mut b)?);
            }
            if filters.is_empty() {
                return Err(Error::EmptySubscription);
            }
            Packet::Unsubscribe(Unsubscribe { pkid, filters, props })
        }
        11 => {
            expect_flags(0)?;
            let pkid = nonzero_id(&mut b)?;
            let props = opt_props_prefix(&mut b, v5)?;
            Packet::UnsubAck(UnsubAck { pkid, codes: if v5 { b.to_vec() } else { Vec::new() }, props })
        }
        12 => {
            expect_flags(0)?;
            Packet::PingReq
        }
        13 => {
            expect_flags(0)?;
            Packet::PingResp
        }
        14 => {
            expect_flags(0)?;
            let reason = if v5 && b.has_remaining() { b.get_u8() } else { 0 };
            Packet::Disconnect(Disconnect { reason, props: opt_props(&mut b, v5)? })
        }
        15 if v5 => {
            expect_flags(0)?;
            let reason = if b.has_remaining() { b.get_u8() } else { 0 };
            Packet::Auth(Auth { reason, props: opt_props(&mut b, true)? })
        }
        t => return Err(Error::InvalidPacketType(t)),
    })
}

/// Properties that are always present (length may be 0) in v5.
fn opt_props_prefix(b: &mut Bytes, v5: bool) -> Result<Option<Box<Properties>>, Error> {
    if !v5 {
        return Ok(None);
    }
    let p = decode_properties(b)?;
    Ok(if p.is_empty() { None } else { Some(Box::new(p)) })
}

fn decode_connect(b: &mut Bytes) -> Result<Connect, Error> {
    let proto = read_str(b)?;
    need(b, 4)?;
    let level = b.get_u8();
    match (&*proto, level) {
        ("MQTT", 4) | ("MQTT", 5) | ("MQIsdp", 3) => {}
        _ => return Err(Error::InvalidProtocol),
    }
    let v5 = level == V5;
    let flags = b.get_u8();
    if flags & 1 != 0 {
        return Err(Error::InvalidFlags(flags));
    }
    let keep_alive = b.get_u16();
    let props = if v5 { decode_properties(b)? } else { Properties::default() };
    let client_id = read_str(b)?;
    let will = if flags & 0b100 != 0 {
        let wprops = if v5 { decode_properties(b)? } else { Properties::default() };
        let topic = read_str(b)?;
        if !valid_topic(&topic) {
            return Err(Error::InvalidTopic);
        }
        let payload = read_bin(b)?;
        Some(LastWill { topic, payload, qos: QoS::from_u8((flags >> 3) & 0b11)?, retain: flags & 0b10_0000 != 0, props: wprops })
    } else {
        if flags & 0b11_1000 != 0 {
            return Err(Error::InvalidFlags(flags));
        }
        None
    };
    let username = if flags & 0x80 != 0 { Some(read_str(b)?) } else { None };
    let password = if flags & 0x40 != 0 { Some(read_bin(b)?) } else { None };
    Ok(Connect { protocol_level: level, clean_session: flags & 0b10 != 0, keep_alive, client_id, will, username, password, props })
}

// ---------------------------------------------------------------- encoding

/// Per-delivery PUBLISH fields that differ between subscribers.
#[derive(Debug, Clone, Copy, Default)]
pub struct PublishOverrides<'a> {
    pub topic_alias: Option<u16>,
    /// Send an empty topic (alias already known by the receiver).
    pub omit_topic: bool,
    pub subscription_ids: &'a [u32],
    /// Remaining message expiry, replacing the original value.
    pub message_expiry: Option<u32>,
}

/// Encode a PUBLISH header (fixed header, topic, packet id, properties) into
/// `out`; the caller writes the payload afterwards. This lets a broker share
/// one payload `Bytes` across every subscriber.
#[allow(clippy::too_many_arguments)]
#[inline]
pub fn encode_publish_header(
    out: &mut BytesMut,
    version: u8,
    dup: bool,
    qos: QoS,
    retain: bool,
    topic: &str,
    pkid: u16,
    props: Option<&Properties>,
    ov: &PublishOverrides<'_>,
    payload_len: usize,
) {
    let topic = if ov.omit_topic { "" } else { topic };
    let id_len = if qos == QoS::AtMostOnce { 0 } else { 2 };
    let mut props_len = 0;
    let skip = Skip { topic_alias: true, subscription_identifiers: true, message_expiry_interval: ov.message_expiry.is_some() };
    if version == V5 {
        let mut l = props::Len(0);
        if let Some(p) = props {
            props::walk(p, skip, &mut l);
        }
        if ov.topic_alias.is_some() {
            l.0 += 3;
        }
        if ov.message_expiry.is_some() {
            l.0 += 5;
        }
        for id in ov.subscription_ids {
            l.0 += 1 + varint_len(*id as usize);
        }
        props_len = l.0;
    }
    let props_block = if version == V5 { varint_len(props_len) + props_len } else { 0 };
    let remaining = 2 + topic.len() + id_len + props_block + payload_len;
    out.reserve(1 + varint_len(remaining) + remaining - payload_len);
    out.put_u8(0x30 | (dup as u8) << 3 | (qos as u8) << 1 | retain as u8);
    put_varint(out, remaining);
    put_bin(out, topic.as_bytes());
    if id_len > 0 {
        out.put_u16(pkid);
    }
    if version == V5 {
        put_varint(out, props_len);
        if let Some(p) = props {
            props::walk(p, skip, &mut props::Put(out));
        }
        if let Some(e) = ov.message_expiry {
            out.put_u8(0x02);
            out.put_u32(e);
        }
        if let Some(a) = ov.topic_alias {
            out.put_u8(0x23);
            out.put_u16(a);
        }
        for id in ov.subscription_ids {
            out.put_u8(0x0B);
            put_varint(out, *id as usize);
        }
    }
}

fn boxed_len(p: &Option<Box<Properties>>) -> usize {
    p.as_deref().map(properties_len).unwrap_or(0)
}

fn put_boxed(out: &mut BytesMut, p: &Option<Box<Properties>>) {
    match p {
        Some(p) => encode_properties(p, out),
        None => out.put_u8(0),
    }
}

fn block(len: usize) -> usize {
    varint_len(len) + len
}

fn encode_ack(out: &mut BytesMut, header: u8, a: &Ack, v5: bool) {
    out.put_u8(header);
    if !v5 || (a.reason == 0 && a.props.is_none()) {
        out.put_u8(2);
        out.put_u16(a.pkid);
    } else if a.props.is_none() {
        out.put_u8(3);
        out.put_u16(a.pkid);
        out.put_u8(a.reason);
    } else {
        let pl = boxed_len(&a.props);
        put_varint(out, 3 + block(pl));
        out.put_u16(a.pkid);
        out.put_u8(a.reason);
        put_boxed(out, &a.props);
    }
}

/// Append the wire encoding of `p` for protocol `version` to `out`.
pub fn encode(p: &Packet, out: &mut BytesMut, version: u8) {
    let v5 = version == V5;
    match p {
        Packet::Connect(c) => {
            let v5 = c.protocol_level == V5;
            let mut n = 2 + if c.protocol_level == V31 { 6 } else { 4 } + 4 + 2 + c.client_id.len();
            if v5 {
                n += block(properties_len(&c.props));
            }
            if let Some(w) = &c.will {
                n += 4 + w.topic.len() + w.payload.len();
                if v5 {
                    n += block(properties_len(&w.props));
                }
            }
            if let Some(u) = &c.username {
                n += 2 + u.len();
            }
            if let Some(pw) = &c.password {
                n += 2 + pw.len();
            }
            out.reserve(5 + n);
            out.put_u8(0x10);
            put_varint(out, n);
            if c.protocol_level == V31 {
                put_bin(out, b"MQIsdp");
            } else {
                put_bin(out, b"MQTT");
            }
            out.put_u8(c.protocol_level);
            let mut flags = 0u8;
            if c.clean_session {
                flags |= 0b10;
            }
            if let Some(w) = &c.will {
                flags |= 0b100 | (w.qos as u8) << 3 | (w.retain as u8) << 5;
            }
            if c.password.is_some() {
                flags |= 0x40;
            }
            if c.username.is_some() {
                flags |= 0x80;
            }
            out.put_u8(flags);
            out.put_u16(c.keep_alive);
            if v5 {
                encode_properties(&c.props, out);
            }
            put_bin(out, c.client_id.as_bytes());
            if let Some(w) = &c.will {
                if v5 {
                    encode_properties(&w.props, out);
                }
                put_bin(out, w.topic.as_bytes());
                put_bin(out, &w.payload);
            }
            if let Some(u) = &c.username {
                put_bin(out, u.as_bytes());
            }
            if let Some(pw) = &c.password {
                put_bin(out, pw);
            }
        }
        Packet::ConnAck(a) => {
            if v5 {
                let pl = properties_len(&a.props);
                out.put_u8(0x20);
                put_varint(out, 2 + block(pl));
                out.put_u8(a.session_present as u8);
                out.put_u8(a.code);
                encode_properties(&a.props, out);
            } else {
                out.put_slice(&[0x20, 2, a.session_present as u8, reason::connack_v3(a.code)]);
            }
        }
        Packet::Publish(p) => {
            encode_publish_header(out, version, p.dup, p.qos, p.retain, &p.topic, p.pkid, p.props.as_deref(), &with_alias(p), p.payload.len());
            out.put_slice(&p.payload);
        }
        Packet::PubAck(a) => encode_ack(out, 0x40, a, v5),
        Packet::PubRec(a) => encode_ack(out, 0x50, a, v5),
        Packet::PubRel(a) => encode_ack(out, 0x62, a, v5),
        Packet::PubComp(a) => encode_ack(out, 0x70, a, v5),
        Packet::Subscribe(s) => {
            let mut n = 2 + s.filters.iter().map(|f| 3 + f.filter.len()).sum::<usize>();
            if v5 {
                n += block(boxed_len(&s.props));
            }
            out.put_u8(0x82);
            put_varint(out, n);
            out.put_u16(s.pkid);
            if v5 {
                put_boxed(out, &s.props);
            }
            for f in &s.filters {
                put_bin(out, f.filter.as_bytes());
                let o = &f.opts;
                let mut b = o.qos as u8;
                if v5 {
                    b |= (o.no_local as u8) << 2 | (o.retain_as_published as u8) << 3 | (o.retain_handling & 3) << 4;
                }
                out.put_u8(b);
            }
        }
        Packet::SubAck(s) => {
            let mut n = 2 + s.codes.len();
            if v5 {
                n += block(boxed_len(&s.props));
            }
            out.put_u8(0x90);
            put_varint(out, n);
            out.put_u16(s.pkid);
            if v5 {
                put_boxed(out, &s.props);
            }
            for c in &s.codes {
                // 3.x only knows 0x80 as failure.
                out.put_u8(if !v5 && *c >= 0x80 { 0x80 } else { *c });
            }
        }
        Packet::Unsubscribe(u) => {
            let mut n = 2 + u.filters.iter().map(|f| 2 + f.len()).sum::<usize>();
            if v5 {
                n += block(boxed_len(&u.props));
            }
            out.put_u8(0xA2);
            put_varint(out, n);
            out.put_u16(u.pkid);
            if v5 {
                put_boxed(out, &u.props);
            }
            for f in &u.filters {
                put_bin(out, f.as_bytes());
            }
        }
        Packet::UnsubAck(u) => {
            if v5 {
                let n = 2 + block(boxed_len(&u.props)) + u.codes.len();
                out.put_u8(0xB0);
                put_varint(out, n);
                out.put_u16(u.pkid);
                put_boxed(out, &u.props);
                out.put_slice(&u.codes);
            } else {
                out.put_slice(&[0xB0, 2]);
                out.put_u16(u.pkid);
            }
        }
        Packet::PingReq => out.put_slice(&[0xC0, 0]),
        Packet::PingResp => out.put_slice(&[0xD0, 0]),
        Packet::Disconnect(d) => {
            if !v5 || (d.reason == 0 && d.props.is_none()) {
                out.put_slice(&[0xE0, 0]);
            } else {
                let pl = boxed_len(&d.props);
                out.put_u8(0xE0);
                put_varint(out, 1 + block(pl));
                out.put_u8(d.reason);
                put_boxed(out, &d.props);
            }
        }
        Packet::Auth(a) => {
            let pl = boxed_len(&a.props);
            out.put_u8(0xF0);
            put_varint(out, 1 + block(pl));
            out.put_u8(a.reason);
            put_boxed(out, &a.props);
        }
    }
}

/// When re-encoding a decoded PUBLISH verbatim, keep its own alias and
/// subscription ids.
fn with_alias(p: &Publish) -> PublishOverrides<'_> {
    match &p.props {
        Some(pr) => PublishOverrides { topic_alias: pr.topic_alias, omit_topic: false, subscription_ids: &pr.subscription_identifiers, message_expiry: None },
        None => PublishOverrides::default(),
    }
}

/// Size of an encoded packet (convenience for tests and tools).
pub fn encoded_len(p: &Packet, version: u8) -> usize {
    let mut b = BytesMut::new();
    encode(p, &mut b, version);
    b.len()
}

#[cfg(test)]
mod tests;
