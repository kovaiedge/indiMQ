//! Randomised robustness test: the decoder must never panic, whatever the
//! bytes. Mixes pure noise with mutations of valid v3/v5 packets.

use bytes::{Bytes, BytesMut};
use indimq_codec::*;
use std::sync::Arc;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

fn seeds() -> Vec<(u8, Vec<u8>)> {
    let props = Properties {
        user_properties: vec![("k".into(), "v".into())],
        response_topic: Some("r".into()),
        correlation_data: Some(Bytes::from_static(b"c")),
        subscription_identifiers: vec![5],
        topic_alias: Some(1),
        message_expiry_interval: Some(9),
        ..Default::default()
    };
    let pkts = vec![
        Packet::Connect(Box::new(Connect {
            protocol_level: 5,
            clean_session: true,
            keep_alive: 1,
            client_id: "c".into(),
            will: Some(LastWill { topic: "w".into(), payload: Bytes::from_static(b"p"), qos: QoS::AtLeastOnce, retain: true, props: props.clone() }),
            username: Some("u".into()),
            password: Some(Bytes::from_static(b"p")),
            props: Properties { session_expiry_interval: Some(5), authentication_method: Some("SCRAM-SHA-256".into()), ..Default::default() },
        })),
        Packet::Publish(Publish {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: true,
            topic: "a/b".into(),
            pkid: 3,
            payload: Bytes::from_static(b"hello"),
            props: Some(Arc::new(props.clone())),
        }),
        Packet::Subscribe(Subscribe {
            pkid: 1,
            filters: vec![SubscribeFilter {
                filter: "a/+".into(),
                opts: SubOptions { qos: QoS::ExactlyOnce, no_local: true, retain_as_published: true, retain_handling: 1 },
            }],
            props: Some(Box::new(Properties { subscription_identifiers: vec![7], ..Default::default() })),
        }),
        Packet::Unsubscribe(Unsubscribe { pkid: 2, filters: vec!["a/#".into()], props: None }),
        Packet::PubAck(Ack::with_reason(4, 0x10)),
        Packet::Disconnect(Disconnect { reason: 0x04, props: Some(Box::new(props.clone())) }),
        Packet::Auth(Auth { reason: 0x18, props: Some(Box::new(Properties { authentication_data: Some(Bytes::from_static(b"x")), ..Default::default() })) }),
    ];
    let mut out = Vec::new();
    for p in &pkts {
        for v in [V311, V5] {
            let mut b = BytesMut::new();
            encode(p, &mut b, v);
            out.push((v, b.to_vec()));
        }
    }
    out
}

fn decode_all(v: u8, bytes: &[u8]) {
    let mut buf = BytesMut::from(bytes);
    for _ in 0..8 {
        match decode(&mut buf, 1 << 16, v) {
            Ok(Some(p)) => {
                // Whatever decodes must re-encode and decode again.
                let mut b = BytesMut::new();
                encode(&p, &mut b, v);
                let _ = decode(&mut b, usize::MAX, v);
            }
            _ => break,
        }
    }
}

#[test]
fn decoder_never_panics() {
    let mut r = Rng(0x9E3779B97F4A7C15);
    let seeds = seeds();
    for i in 0..200_000 {
        let v = if i % 2 == 0 { V311 } else { V5 };
        let bytes: Vec<u8> = if i % 3 == 0 {
            (0..r.below(64)).map(|_| r.next() as u8).collect()
        } else {
            let (_, s) = &seeds[r.below(seeds.len())];
            let mut s = s.clone();
            for _ in 0..1 + r.below(4) {
                match r.below(4) {
                    0 if !s.is_empty() => {
                        let at = r.below(s.len());
                        s[at] = r.next() as u8;
                    }
                    1 if !s.is_empty() => {
                        let at = r.below(s.len());
                        s.truncate(at);
                    }
                    2 => {
                        let at = r.below(s.len() + 1);
                        s.insert(at, r.next() as u8);
                    }
                    _ if s.len() > 1 => {
                        let at = 1 + r.below(s.len() - 1);
                        s[at] = 0xFF;
                    }
                    _ => {}
                }
            }
            s
        };
        decode_all(v, &bytes);
    }
}

#[test]
fn properties_never_panic() {
    let mut r = Rng(42);
    for _ in 0..100_000 {
        let bytes: Vec<u8> = (0..r.below(40)).map(|_| r.next() as u8).collect();
        let _ = decode_properties(&mut Bytes::from(bytes));
    }
}
