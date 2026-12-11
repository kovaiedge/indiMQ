//! MQTT-SN v1.2 packet encoding and decoding.

use bytes::{Buf, BufMut, Bytes, BytesMut};

pub mod msg {
    pub const ADVERTISE: u8 = 0x00;
    pub const SEARCHGW: u8 = 0x01;
    pub const GWINFO: u8 = 0x02;
    pub const CONNECT: u8 = 0x04;
    pub const CONNACK: u8 = 0x05;
    pub const WILLTOPICREQ: u8 = 0x06;
    pub const WILLTOPIC: u8 = 0x07;
    pub const WILLMSGREQ: u8 = 0x08;
    pub const WILLMSG: u8 = 0x09;
    pub const REGISTER: u8 = 0x0A;
    pub const REGACK: u8 = 0x0B;
    pub const PUBLISH: u8 = 0x0C;
    pub const PUBACK: u8 = 0x0D;
    pub const PUBCOMP: u8 = 0x0E;
    pub const PUBREC: u8 = 0x0F;
    pub const PUBREL: u8 = 0x10;
    pub const SUBSCRIBE: u8 = 0x12;
    pub const SUBACK: u8 = 0x13;
    pub const UNSUBSCRIBE: u8 = 0x14;
    pub const UNSUBACK: u8 = 0x15;
    pub const PINGREQ: u8 = 0x16;
    pub const PINGRESP: u8 = 0x17;
    pub const DISCONNECT: u8 = 0x18;
    pub const WILLTOPICUPD: u8 = 0x1A;
    pub const WILLTOPICRESP: u8 = 0x1B;
    pub const WILLMSGUPD: u8 = 0x1C;
    pub const WILLMSGRESP: u8 = 0x1D;
}

/// Return codes.
pub mod rc {
    pub const ACCEPTED: u8 = 0x00;
    pub const CONGESTION: u8 = 0x01;
    pub const INVALID_TOPIC_ID: u8 = 0x02;
    pub const NOT_SUPPORTED: u8 = 0x03;
}

/// Topic id types (flags bits 1-0).
pub mod topic_type {
    pub const NORMAL: u8 = 0;
    pub const PREDEFINED: u8 = 1;
    pub const SHORT: u8 = 2;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Flags {
    pub dup: bool,
    /// -1 (publish without connection), 0, 1 or 2.
    pub qos: i8,
    pub retain: bool,
    pub will: bool,
    pub clean: bool,
    pub topic_type: u8,
}

impl Flags {
    pub fn from_byte(b: u8) -> Flags {
        let qos = match (b >> 5) & 3 {
            0 => 0,
            1 => 1,
            2 => 2,
            _ => -1,
        };
        Flags { dup: b & 0x80 != 0, qos, retain: b & 0x10 != 0, will: b & 0x08 != 0, clean: b & 0x04 != 0, topic_type: b & 3 }
    }

    pub fn to_byte(self) -> u8 {
        let q = match self.qos {
            0 => 0,
            1 => 1,
            2 => 2,
            _ => 3,
        };
        (self.dup as u8) << 7 | q << 5 | (self.retain as u8) << 4 | (self.will as u8) << 3 | (self.clean as u8) << 2 | (self.topic_type & 3)
    }

    pub fn qos(qos: i8) -> Flags {
        Flags { qos, ..Default::default() }
    }
}

/// How a SUBSCRIBE / UNSUBSCRIBE names its topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicRef {
    Name(String),
    Predefined(u16),
    Short([u8; 2]),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Packet {
    Advertise {
        gw_id: u8,
        duration: u16,
    },
    SearchGw {
        radius: u8,
    },
    GwInfo {
        gw_id: u8,
    },
    Connect {
        flags: Flags,
        duration: u16,
        client_id: String,
    },
    ConnAck {
        rc: u8,
    },
    WillTopicReq,
    /// Empty `topic` = delete the will.
    WillTopic {
        flags: Flags,
        topic: String,
    },
    WillMsgReq,
    WillMsg {
        msg: Bytes,
    },
    Register {
        topic_id: u16,
        msg_id: u16,
        topic: String,
    },
    RegAck {
        topic_id: u16,
        msg_id: u16,
        rc: u8,
    },
    Publish {
        flags: Flags,
        topic_id: u16,
        msg_id: u16,
        data: Bytes,
    },
    PubAck {
        topic_id: u16,
        msg_id: u16,
        rc: u8,
    },
    PubRec {
        msg_id: u16,
    },
    PubRel {
        msg_id: u16,
    },
    PubComp {
        msg_id: u16,
    },
    Subscribe {
        flags: Flags,
        msg_id: u16,
        topic: TopicRef,
    },
    SubAck {
        flags: Flags,
        topic_id: u16,
        msg_id: u16,
        rc: u8,
    },
    Unsubscribe {
        flags: Flags,
        msg_id: u16,
        topic: TopicRef,
    },
    UnsubAck {
        msg_id: u16,
    },
    PingReq {
        client_id: Option<String>,
    },
    PingResp,
    /// `Some(duration)` = the client goes to sleep for that many seconds.
    Disconnect {
        duration: Option<u16>,
    },
    WillTopicUpd {
        flags: Flags,
        topic: String,
    },
    WillTopicResp {
        rc: u8,
    },
    WillMsgUpd {
        msg: Bytes,
    },
    WillMsgResp {
        rc: u8,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Truncated,
    BadLength,
    UnknownType(u8),
    BadUtf8,
}

fn u16_(b: &mut Bytes) -> Result<u16, Error> {
    if b.remaining() < 2 {
        return Err(Error::Truncated);
    }
    Ok(b.get_u16())
}

fn u8_(b: &mut Bytes) -> Result<u8, Error> {
    if b.remaining() < 1 {
        return Err(Error::Truncated);
    }
    Ok(b.get_u8())
}

fn text(b: Bytes) -> Result<String, Error> {
    String::from_utf8(b.to_vec()).map_err(|_| Error::BadUtf8)
}

fn topic_ref(flags: Flags, b: Bytes) -> Result<TopicRef, Error> {
    match flags.topic_type {
        topic_type::PREDEFINED => {
            let mut b = b;
            Ok(TopicRef::Predefined(u16_(&mut b)?))
        }
        topic_type::SHORT => {
            if b.len() != 2 {
                return Err(Error::BadLength);
            }
            Ok(TopicRef::Short([b[0], b[1]]))
        }
        _ => Ok(TopicRef::Name(text(b)?)),
    }
}

/// Decode one datagram.
pub fn decode(datagram: &[u8]) -> Result<Packet, Error> {
    let mut b = Bytes::copy_from_slice(datagram);
    let first = u8_(&mut b)?;
    let len = if first == 0x01 {
        let l = u16_(&mut b)? as usize;
        if l < 4 {
            return Err(Error::BadLength);
        }
        l - 3
    } else {
        if first < 2 {
            return Err(Error::BadLength);
        }
        first as usize - 1
    };
    if b.remaining() != len {
        return Err(Error::BadLength);
    }
    let t = u8_(&mut b)?;
    use msg::*;
    Ok(match t {
        ADVERTISE => Packet::Advertise { gw_id: u8_(&mut b)?, duration: u16_(&mut b)? },
        SEARCHGW => Packet::SearchGw { radius: u8_(&mut b)? },
        GWINFO => Packet::GwInfo { gw_id: u8_(&mut b)? },
        CONNECT => {
            let flags = Flags::from_byte(u8_(&mut b)?);
            let _protocol_id = u8_(&mut b)?;
            let duration = u16_(&mut b)?;
            Packet::Connect { flags, duration, client_id: text(b)? }
        }
        CONNACK => Packet::ConnAck { rc: u8_(&mut b)? },
        WILLTOPICREQ => Packet::WillTopicReq,
        WILLTOPIC => {
            if b.is_empty() {
                Packet::WillTopic { flags: Flags::default(), topic: String::new() }
            } else {
                let flags = Flags::from_byte(u8_(&mut b)?);
                Packet::WillTopic { flags, topic: text(b)? }
            }
        }
        WILLMSGREQ => Packet::WillMsgReq,
        WILLMSG => Packet::WillMsg { msg: b },
        REGISTER => Packet::Register { topic_id: u16_(&mut b)?, msg_id: u16_(&mut b)?, topic: text(b)? },
        REGACK => Packet::RegAck { topic_id: u16_(&mut b)?, msg_id: u16_(&mut b)?, rc: u8_(&mut b)? },
        PUBLISH => {
            let flags = Flags::from_byte(u8_(&mut b)?);
            let topic_id = u16_(&mut b)?;
            let msg_id = u16_(&mut b)?;
            Packet::Publish { flags, topic_id, msg_id, data: b }
        }
        PUBACK => Packet::PubAck { topic_id: u16_(&mut b)?, msg_id: u16_(&mut b)?, rc: u8_(&mut b)? },
        PUBREC => Packet::PubRec { msg_id: u16_(&mut b)? },
        PUBREL => Packet::PubRel { msg_id: u16_(&mut b)? },
        PUBCOMP => Packet::PubComp { msg_id: u16_(&mut b)? },
        SUBSCRIBE | UNSUBSCRIBE => {
            let flags = Flags::from_byte(u8_(&mut b)?);
            let msg_id = u16_(&mut b)?;
            let topic = topic_ref(flags, b)?;
            if t == SUBSCRIBE {
                Packet::Subscribe { flags, msg_id, topic }
            } else {
                Packet::Unsubscribe { flags, msg_id, topic }
            }
        }
        SUBACK => {
            let flags = Flags::from_byte(u8_(&mut b)?);
            Packet::SubAck { flags, topic_id: u16_(&mut b)?, msg_id: u16_(&mut b)?, rc: u8_(&mut b)? }
        }
        UNSUBACK => Packet::UnsubAck { msg_id: u16_(&mut b)? },
        PINGREQ => Packet::PingReq { client_id: if b.is_empty() { None } else { Some(text(b)?) } },
        PINGRESP => Packet::PingResp,
        DISCONNECT => Packet::Disconnect { duration: if b.is_empty() { None } else { Some(u16_(&mut b)?) } },
        WILLTOPICUPD => {
            if b.is_empty() {
                Packet::WillTopicUpd { flags: Flags::default(), topic: String::new() }
            } else {
                let flags = Flags::from_byte(u8_(&mut b)?);
                Packet::WillTopicUpd { flags, topic: text(b)? }
            }
        }
        WILLTOPICRESP => Packet::WillTopicResp { rc: u8_(&mut b)? },
        WILLMSGUPD => Packet::WillMsgUpd { msg: b },
        WILLMSGRESP => Packet::WillMsgResp { rc: u8_(&mut b)? },
        other => return Err(Error::UnknownType(other)),
    })
}

fn put_topic_ref(out: &mut BytesMut, t: &TopicRef) {
    match t {
        TopicRef::Name(n) => out.put_slice(n.as_bytes()),
        TopicRef::Predefined(id) => out.put_u16(*id),
        TopicRef::Short(s) => out.put_slice(s),
    }
}

/// Encode into a datagram.
pub fn encode(p: &Packet) -> Vec<u8> {
    let mut b = BytesMut::with_capacity(16);
    use msg::*;
    let t = match p {
        Packet::Advertise { gw_id, duration } => {
            b.put_u8(*gw_id);
            b.put_u16(*duration);
            ADVERTISE
        }
        Packet::SearchGw { radius } => {
            b.put_u8(*radius);
            SEARCHGW
        }
        Packet::GwInfo { gw_id } => {
            b.put_u8(*gw_id);
            GWINFO
        }
        Packet::Connect { flags, duration, client_id } => {
            b.put_u8(flags.to_byte());
            b.put_u8(0x01);
            b.put_u16(*duration);
            b.put_slice(client_id.as_bytes());
            CONNECT
        }
        Packet::ConnAck { rc } => {
            b.put_u8(*rc);
            CONNACK
        }
        Packet::WillTopicReq => WILLTOPICREQ,
        Packet::WillTopic { flags, topic } => {
            if !topic.is_empty() {
                b.put_u8(flags.to_byte());
                b.put_slice(topic.as_bytes());
            }
            WILLTOPIC
        }
        Packet::WillMsgReq => WILLMSGREQ,
        Packet::WillMsg { msg } => {
            b.put_slice(msg);
            WILLMSG
        }
        Packet::Register { topic_id, msg_id, topic } => {
            b.put_u16(*topic_id);
            b.put_u16(*msg_id);
            b.put_slice(topic.as_bytes());
            REGISTER
        }
        Packet::RegAck { topic_id, msg_id, rc } => {
            b.put_u16(*topic_id);
            b.put_u16(*msg_id);
            b.put_u8(*rc);
            REGACK
        }
        Packet::Publish { flags, topic_id, msg_id, data } => {
            b.put_u8(flags.to_byte());
            b.put_u16(*topic_id);
            b.put_u16(*msg_id);
            b.put_slice(data);
            PUBLISH
        }
        Packet::PubAck { topic_id, msg_id, rc } => {
            b.put_u16(*topic_id);
            b.put_u16(*msg_id);
            b.put_u8(*rc);
            PUBACK
        }
        Packet::PubRec { msg_id } => {
            b.put_u16(*msg_id);
            PUBREC
        }
        Packet::PubRel { msg_id } => {
            b.put_u16(*msg_id);
            PUBREL
        }
        Packet::PubComp { msg_id } => {
            b.put_u16(*msg_id);
            PUBCOMP
        }
        Packet::Subscribe { flags, msg_id, topic } | Packet::Unsubscribe { flags, msg_id, topic } => {
            b.put_u8(flags.to_byte());
            b.put_u16(*msg_id);
            put_topic_ref(&mut b, topic);
            if matches!(p, Packet::Subscribe { .. }) {
                SUBSCRIBE
            } else {
                UNSUBSCRIBE
            }
        }
        Packet::SubAck { flags, topic_id, msg_id, rc } => {
            b.put_u8(flags.to_byte());
            b.put_u16(*topic_id);
            b.put_u16(*msg_id);
            b.put_u8(*rc);
            SUBACK
        }
        Packet::UnsubAck { msg_id } => {
            b.put_u16(*msg_id);
            UNSUBACK
        }
        Packet::PingReq { client_id } => {
            if let Some(c) = client_id {
                b.put_slice(c.as_bytes());
            }
            PINGREQ
        }
        Packet::PingResp => PINGRESP,
        Packet::Disconnect { duration } => {
            if let Some(d) = duration {
                b.put_u16(*d);
            }
            DISCONNECT
        }
        Packet::WillTopicUpd { flags, topic } => {
            if !topic.is_empty() {
                b.put_u8(flags.to_byte());
                b.put_slice(topic.as_bytes());
            }
            WILLTOPICUPD
        }
        Packet::WillTopicResp { rc } => {
            b.put_u8(*rc);
            WILLTOPICRESP
        }
        Packet::WillMsgUpd { msg } => {
            b.put_slice(msg);
            WILLMSGUPD
        }
        Packet::WillMsgResp { rc } => {
            b.put_u8(*rc);
            WILLMSGRESP
        }
    };
    let body = b.len() + 1; // + message type
    let mut out = Vec::with_capacity(body + 3);
    if body < 255 {
        out.push((body + 1) as u8);
    } else {
        out.push(0x01);
        out.extend_from_slice(&((body + 3) as u16).to_be_bytes());
    }
    out.push(t);
    out.extend_from_slice(&b);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt(p: Packet) {
        let e = encode(&p);
        assert_eq!(decode(&e).unwrap(), p, "{e:02x?}");
    }

    #[test]
    fn roundtrip_every_packet() {
        let f = Flags { dup: true, qos: 2, retain: true, will: true, clean: true, topic_type: 0 };
        rt(Packet::Advertise { gw_id: 3, duration: 900 });
        rt(Packet::SearchGw { radius: 1 });
        rt(Packet::GwInfo { gw_id: 3 });
        rt(Packet::Connect { flags: f, duration: 60, client_id: "sensor-1".into() });
        rt(Packet::ConnAck { rc: 0 });
        rt(Packet::WillTopicReq);
        rt(Packet::WillTopic { flags: Flags { qos: 1, retain: true, ..Default::default() }, topic: "w/t".into() });
        rt(Packet::WillTopic { flags: Flags::default(), topic: String::new() });
        rt(Packet::WillMsgReq);
        rt(Packet::WillMsg { msg: Bytes::from_static(b"gone") });
        rt(Packet::Register { topic_id: 0, msg_id: 7, topic: "a/b".into() });
        rt(Packet::RegAck { topic_id: 1, msg_id: 7, rc: 0 });
        rt(Packet::Publish { flags: Flags::qos(-1), topic_id: 5, msg_id: 0, data: Bytes::from_static(b"x") });
        rt(Packet::PubAck { topic_id: 1, msg_id: 2, rc: 2 });
        rt(Packet::PubRec { msg_id: 9 });
        rt(Packet::PubRel { msg_id: 9 });
        rt(Packet::PubComp { msg_id: 9 });
        rt(Packet::Subscribe { flags: Flags::qos(1), msg_id: 3, topic: TopicRef::Name("a/+".into()) });
        rt(Packet::Subscribe { flags: Flags { qos: 1, topic_type: topic_type::PREDEFINED, ..Default::default() }, msg_id: 3, topic: TopicRef::Predefined(20) });
        rt(Packet::Unsubscribe { flags: Flags { topic_type: topic_type::SHORT, ..Default::default() }, msg_id: 4, topic: TopicRef::Short(*b"ab") });
        rt(Packet::SubAck { flags: Flags::qos(1), topic_id: 0, msg_id: 3, rc: 0 });
        rt(Packet::UnsubAck { msg_id: 4 });
        rt(Packet::PingReq { client_id: None });
        rt(Packet::PingReq { client_id: Some("sleepy".into()) });
        rt(Packet::PingResp);
        rt(Packet::Disconnect { duration: None });
        rt(Packet::Disconnect { duration: Some(300) });
        rt(Packet::WillTopicUpd { flags: Flags::qos(1), topic: "w".into() });
        rt(Packet::WillTopicResp { rc: 0 });
        rt(Packet::WillMsgUpd { msg: Bytes::from_static(b"m") });
        rt(Packet::WillMsgResp { rc: 0 });
    }

    #[test]
    fn long_form_length_and_bad_input() {
        let p = Packet::Publish { flags: Flags::qos(0), topic_id: 1, msg_id: 0, data: Bytes::from(vec![1u8; 600]) };
        let e = encode(&p);
        assert_eq!(e[0], 0x01);
        assert_eq!(decode(&e).unwrap(), p);
        assert_eq!(decode(&[]), Err(Error::Truncated));
        assert_eq!(decode(&[5, msg::PUBACK, 0]), Err(Error::BadLength));
        assert_eq!(decode(&[2, 0x99]), Err(Error::UnknownType(0x99)));
        assert_eq!(decode(&[0x01, 0x00, 0x02]), Err(Error::BadLength));
        assert_eq!(decode(&[4, msg::PUBREC, 0]), Err(Error::BadLength));
        // Fuzz-ish: no input panics.
        for n in 0..64u8 {
            for t in 0..0x20u8 {
                let mut d = vec![n, t];
                d.extend(std::iter::repeat_n(0xFF, n.saturating_sub(2) as usize));
                let _ = decode(&d);
            }
        }
    }

    #[test]
    fn flags_qos_minus_one() {
        assert_eq!(Flags::from_byte(0x60).qos, -1);
        assert_eq!(Flags::qos(-1).to_byte(), 0x60);
        assert!(Flags::from_byte(0x84).clean);
    }
}
