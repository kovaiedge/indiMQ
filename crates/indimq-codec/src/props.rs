//! MQTT 5 properties.

use alloc::vec::Vec;
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::{put_varint, read_bin, read_str, read_varint, varint_len, Error, Str};

/// All MQTT 5 properties. Unused fields cost nothing on the wire.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Properties {
    pub payload_format_indicator: Option<u8>,
    pub message_expiry_interval: Option<u32>,
    pub content_type: Option<Str>,
    pub response_topic: Option<Str>,
    pub correlation_data: Option<Bytes>,
    pub subscription_identifiers: Vec<u32>,
    pub session_expiry_interval: Option<u32>,
    pub assigned_client_identifier: Option<Str>,
    pub server_keep_alive: Option<u16>,
    pub authentication_method: Option<Str>,
    pub authentication_data: Option<Bytes>,
    pub request_problem_information: Option<u8>,
    pub will_delay_interval: Option<u32>,
    pub request_response_information: Option<u8>,
    pub response_information: Option<Str>,
    pub server_reference: Option<Str>,
    pub reason_string: Option<Str>,
    pub receive_maximum: Option<u16>,
    pub topic_alias_maximum: Option<u16>,
    pub topic_alias: Option<u16>,
    pub maximum_qos: Option<u8>,
    pub retain_available: Option<u8>,
    pub user_properties: Vec<(Str, Str)>,
    pub maximum_packet_size: Option<u32>,
    pub wildcard_subscription_available: Option<u8>,
    pub subscription_identifier_available: Option<u8>,
    pub shared_subscription_available: Option<u8>,
}

impl Properties {
    pub fn is_empty(&self) -> bool {
        *self == Properties::default()
    }
}

/// Fields to leave out when re-encoding a forwarded PUBLISH; the caller
/// supplies per-delivery values instead.
#[derive(Clone, Copy, Default)]
pub struct Skip {
    pub topic_alias: bool,
    pub subscription_identifiers: bool,
    pub message_expiry_interval: bool,
}

pub(crate) trait Sink {
    fn byte(&mut self, id: u8, v: u8);
    fn u16(&mut self, id: u8, v: u16);
    fn u32(&mut self, id: u8, v: u32);
    fn var(&mut self, id: u8, v: u32);
    fn bin(&mut self, id: u8, v: &[u8]);
    fn pair(&mut self, id: u8, k: &str, v: &str);
}

pub(crate) struct Len(pub usize);
impl Sink for Len {
    fn byte(&mut self, _: u8, _: u8) {
        self.0 += 2;
    }
    fn u16(&mut self, _: u8, _: u16) {
        self.0 += 3;
    }
    fn u32(&mut self, _: u8, _: u32) {
        self.0 += 5;
    }
    fn var(&mut self, _: u8, v: u32) {
        self.0 += 1 + varint_len(v as usize);
    }
    fn bin(&mut self, _: u8, v: &[u8]) {
        self.0 += 3 + v.len();
    }
    fn pair(&mut self, _: u8, k: &str, v: &str) {
        self.0 += 5 + k.len() + v.len();
    }
}

pub(crate) struct Put<'a>(pub &'a mut BytesMut);
impl Sink for Put<'_> {
    fn byte(&mut self, id: u8, v: u8) {
        self.0.put_u8(id);
        self.0.put_u8(v);
    }
    fn u16(&mut self, id: u8, v: u16) {
        self.0.put_u8(id);
        self.0.put_u16(v);
    }
    fn u32(&mut self, id: u8, v: u32) {
        self.0.put_u8(id);
        self.0.put_u32(v);
    }
    fn var(&mut self, id: u8, v: u32) {
        self.0.put_u8(id);
        put_varint(self.0, v as usize);
    }
    fn bin(&mut self, id: u8, v: &[u8]) {
        self.0.put_u8(id);
        self.0.put_u16(v.len() as u16);
        self.0.put_slice(v);
    }
    fn pair(&mut self, id: u8, k: &str, v: &str) {
        self.0.put_u8(id);
        self.0.put_u16(k.len() as u16);
        self.0.put_slice(k.as_bytes());
        self.0.put_u16(v.len() as u16);
        self.0.put_slice(v.as_bytes());
    }
}

pub(crate) fn walk(p: &Properties, skip: Skip, s: &mut impl Sink) {
    macro_rules! opt {
        ($f:ident, $id:expr, bin) => {
            if let Some(v) = &p.$f {
                s.bin($id, v.as_ref());
            }
        };
        ($f:ident, $id:expr, $m:ident) => {
            if let Some(v) = &p.$f {
                s.$m($id, *v);
            }
        };
    }
    macro_rules! st {
        ($f:ident, $id:expr) => {
            if let Some(v) = &p.$f {
                s.bin($id, v.as_bytes());
            }
        };
    }
    opt!(payload_format_indicator, 0x01, byte);
    if !skip.message_expiry_interval {
        opt!(message_expiry_interval, 0x02, u32);
    }
    st!(content_type, 0x03);
    st!(response_topic, 0x08);
    opt!(correlation_data, 0x09, bin);
    if !skip.subscription_identifiers {
        for id in &p.subscription_identifiers {
            s.var(0x0B, *id);
        }
    }
    opt!(session_expiry_interval, 0x11, u32);
    st!(assigned_client_identifier, 0x12);
    opt!(server_keep_alive, 0x13, u16);
    st!(authentication_method, 0x15);
    opt!(authentication_data, 0x16, bin);
    opt!(request_problem_information, 0x17, byte);
    opt!(will_delay_interval, 0x18, u32);
    opt!(request_response_information, 0x19, byte);
    st!(response_information, 0x1A);
    st!(server_reference, 0x1C);
    st!(reason_string, 0x1F);
    opt!(receive_maximum, 0x21, u16);
    opt!(topic_alias_maximum, 0x22, u16);
    if !skip.topic_alias {
        opt!(topic_alias, 0x23, u16);
    }
    opt!(maximum_qos, 0x24, byte);
    opt!(retain_available, 0x25, byte);
    for (k, v) in &p.user_properties {
        s.pair(0x26, k, v);
    }
    opt!(maximum_packet_size, 0x27, u32);
    opt!(wildcard_subscription_available, 0x28, byte);
    opt!(subscription_identifier_available, 0x29, byte);
    opt!(shared_subscription_available, 0x2A, byte);
}

/// Encoded size of the property block body (without its length prefix).
pub fn properties_len(p: &Properties) -> usize {
    let mut l = Len(0);
    walk(p, Skip::default(), &mut l);
    l.0
}

/// Write a property block: varint length followed by the properties.
pub fn encode_properties(p: &Properties, out: &mut BytesMut) {
    let len = properties_len(p);
    put_varint(out, len);
    walk(p, Skip::default(), &mut Put(out));
}

/// Read a property block (length prefix included).
pub fn decode_properties(b: &mut Bytes) -> Result<Properties, Error> {
    let len = read_varint(b)?;
    if b.remaining() < len {
        return Err(Error::UnexpectedEof);
    }
    let mut b = b.split_to(len);
    let mut p = Properties::default();
    macro_rules! once {
        ($f:ident, $v:expr) => {{
            if p.$f.is_some() {
                return Err(Error::DuplicateProperty);
            }
            p.$f = Some($v);
        }};
    }
    let need = |b: &Bytes, n: usize| if b.remaining() < n { Err(Error::UnexpectedEof) } else { Ok(()) };
    while b.has_remaining() {
        let id = read_varint(&mut b)? as u32;
        match id {
            0x01 | 0x17 | 0x19 | 0x24 | 0x25 | 0x28 | 0x29 | 0x2A => {
                need(&b, 1)?;
                let v = b.get_u8();
                match id {
                    0x01 => once!(payload_format_indicator, v),
                    0x17 => once!(request_problem_information, v),
                    0x19 => once!(request_response_information, v),
                    0x24 => once!(maximum_qos, v),
                    0x25 => once!(retain_available, v),
                    0x28 => once!(wildcard_subscription_available, v),
                    0x29 => once!(subscription_identifier_available, v),
                    _ => once!(shared_subscription_available, v),
                }
            }
            0x13 | 0x21 | 0x22 | 0x23 => {
                need(&b, 2)?;
                let v = b.get_u16();
                match id {
                    0x13 => once!(server_keep_alive, v),
                    0x21 => once!(receive_maximum, v),
                    0x22 => once!(topic_alias_maximum, v),
                    _ => once!(topic_alias, v),
                }
            }
            0x02 | 0x11 | 0x18 | 0x27 => {
                need(&b, 4)?;
                let v = b.get_u32();
                match id {
                    0x02 => once!(message_expiry_interval, v),
                    0x11 => once!(session_expiry_interval, v),
                    0x18 => once!(will_delay_interval, v),
                    _ => once!(maximum_packet_size, v),
                }
            }
            0x0B => {
                let v = read_varint(&mut b)? as u32;
                if v == 0 {
                    return Err(Error::ProtocolViolation);
                }
                p.subscription_identifiers.push(v);
            }
            0x09 => once!(correlation_data, read_bin(&mut b)?),
            0x16 => once!(authentication_data, read_bin(&mut b)?),
            0x03 => once!(content_type, read_str(&mut b)?),
            0x08 => once!(response_topic, read_str(&mut b)?),
            0x12 => once!(assigned_client_identifier, read_str(&mut b)?),
            0x15 => once!(authentication_method, read_str(&mut b)?),
            0x1A => once!(response_information, read_str(&mut b)?),
            0x1C => once!(server_reference, read_str(&mut b)?),
            0x1F => once!(reason_string, read_str(&mut b)?),
            0x26 => {
                let k = read_str(&mut b)?;
                let v = read_str(&mut b)?;
                p.user_properties.push((k, v));
            }
            _ => return Err(Error::UnknownProperty(id as u8)),
        }
    }
    Ok(p)
}
