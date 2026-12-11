use super::*;
use alloc::vec;

fn roundtrip(p: Packet, v: u8) {
    let mut out = BytesMut::new();
    encode(&p, &mut out, v);
    let bytes = out.freeze();
    // Feed byte by byte to exercise partial reads.
    let mut buf = BytesMut::new();
    for (i, b) in bytes.iter().enumerate() {
        buf.extend_from_slice(&[*b]);
        let r = decode(&mut buf, 1 << 20, v).unwrap();
        if i + 1 < bytes.len() {
            assert!(r.is_none(), "decoded early at byte {i}");
        } else {
            assert_eq!(r.unwrap(), p, "v{v}");
        }
    }
    assert!(buf.is_empty());
}

fn rich_props() -> Properties {
    Properties {
        payload_format_indicator: Some(1),
        message_expiry_interval: Some(60),
        content_type: Some("application/json".into()),
        response_topic: Some("reply/x".into()),
        correlation_data: Some(Bytes::from_static(b"\x01\x02")),
        user_properties: vec![("site".into(), "cbe".into()), ("line".into(), "2".into())],
        ..Default::default()
    }
}

#[test]
fn roundtrips_v311() {
    let v = V311;
    roundtrip(
        Packet::Connect(Box::new(Connect {
            protocol_level: 4,
            clean_session: true,
            keep_alive: 30,
            client_id: "dev-1".into(),
            will: Some(LastWill {
                topic: "dev/1/status".into(),
                payload: Bytes::from_static(b"offline"),
                qos: QoS::AtLeastOnce,
                retain: true,
                props: Properties::default(),
            }),
            username: Some("u".into()),
            password: Some(Bytes::from_static(b"p")),
            props: Properties::default(),
        })),
        v,
    );
    roundtrip(Packet::ConnAck(Box::new(ConnAck { session_present: true, code: 0, props: Properties::default() })), v);
    roundtrip(
        Packet::Publish(Publish {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: true,
            topic: "a/b".into(),
            pkid: 7,
            payload: Bytes::from(vec![9u8; 300]),
            props: None,
        }),
        v,
    );
    roundtrip(
        Packet::Subscribe(Subscribe {
            pkid: 1,
            filters: vec![
                SubscribeFilter { filter: "a/+".into(), opts: SubOptions::qos(QoS::AtLeastOnce) },
                SubscribeFilter { filter: "#".into(), opts: SubOptions::default() },
            ],
            props: None,
        }),
        v,
    );
    roundtrip(Packet::SubAck(SubAck { pkid: 1, codes: vec![1, 0x80], props: None }), v);
    roundtrip(Packet::Unsubscribe(Unsubscribe { pkid: 2, filters: vec!["a/+".into()], props: None }), v);
    roundtrip(Packet::UnsubAck(UnsubAck { pkid: 2, codes: vec![], props: None }), v);
    for p in [
        Packet::PubAck(Ack::new(1)),
        Packet::PubRec(Ack::new(2)),
        Packet::PubRel(Ack::new(3)),
        Packet::PubComp(Ack::new(4)),
        Packet::PingReq,
        Packet::PingResp,
        Packet::Disconnect(Disconnect::default()),
    ] {
        roundtrip(p, v);
    }
}

#[test]
fn roundtrips_v5() {
    let v = V5;
    roundtrip(
        Packet::Connect(Box::new(Connect {
            protocol_level: 5,
            clean_session: false,
            keep_alive: 60,
            client_id: "".into(),
            will: Some(LastWill {
                topic: "w".into(),
                payload: Bytes::from_static(b"bye"),
                qos: QoS::ExactlyOnce,
                retain: false,
                props: Properties { will_delay_interval: Some(5), ..rich_props() },
            }),
            username: None,
            password: None,
            props: Properties {
                session_expiry_interval: Some(3600),
                receive_maximum: Some(20),
                topic_alias_maximum: Some(10),
                maximum_packet_size: Some(65536),
                ..Default::default()
            },
        })),
        v,
    );
    roundtrip(
        Packet::ConnAck(Box::new(ConnAck {
            session_present: false,
            code: reason::SUCCESS,
            props: Properties {
                assigned_client_identifier: Some("auto-1".into()),
                retain_available: Some(1),
                shared_subscription_available: Some(1),
                ..Default::default()
            },
        })),
        v,
    );
    roundtrip(
        Packet::Publish(Publish {
            dup: true,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "".into(),
            pkid: 9,
            payload: Bytes::from_static(b"{}"),
            props: Some(Arc::new(Properties { topic_alias: Some(3), subscription_identifiers: vec![1, 300_000], ..rich_props() })),
        }),
        v,
    );
    roundtrip(Packet::PubAck(Ack::with_reason(5, reason::NO_MATCHING_SUBSCRIBERS)), v);
    roundtrip(
        Packet::PubRec(Ack {
            pkid: 5,
            reason: reason::NOT_AUTHORIZED,
            props: Some(Box::new(Properties { reason_string: Some("acl".into()), ..Default::default() })),
        }),
        v,
    );
    roundtrip(Packet::PubRel(Ack::new(6)), v);
    roundtrip(
        Packet::Subscribe(Subscribe {
            pkid: 3,
            filters: vec![SubscribeFilter {
                filter: "s/#".into(),
                opts: SubOptions { qos: QoS::ExactlyOnce, no_local: true, retain_as_published: true, retain_handling: 2 },
            }],
            props: Some(Box::new(Properties { subscription_identifiers: vec![42], ..Default::default() })),
        }),
        v,
    );
    roundtrip(Packet::SubAck(SubAck { pkid: 3, codes: vec![2, reason::NOT_AUTHORIZED], props: None }), v);
    roundtrip(Packet::Unsubscribe(Unsubscribe { pkid: 4, filters: vec!["s/#".into()], props: None }), v);
    roundtrip(Packet::UnsubAck(UnsubAck { pkid: 4, codes: vec![0, reason::NO_SUBSCRIPTION_EXISTED], props: None }), v);
    roundtrip(Packet::Disconnect(Disconnect { reason: reason::SESSION_TAKEN_OVER, props: None }), v);
    roundtrip(Packet::Disconnect(Disconnect { reason: 0, props: Some(Box::new(Properties { session_expiry_interval: Some(0), ..Default::default() })) }), v);
    roundtrip(
        Packet::Auth(Auth {
            reason: reason::CONTINUE_AUTHENTICATION,
            props: Some(Box::new(Properties {
                authentication_method: Some("SCRAM".into()),
                authentication_data: Some(Bytes::from_static(b"x")),
                ..Default::default()
            })),
        }),
        v,
    );
    roundtrip(Packet::Disconnect(Disconnect::default()), v);
}

#[test]
fn v5_short_acks() {
    // Remaining length 2 = success, no properties.
    let mut b = BytesMut::from(&[0x40u8, 2, 0, 7][..]);
    assert_eq!(decode(&mut b, 64, V5).unwrap().unwrap(), Packet::PubAck(Ack::new(7)));
    let mut b = BytesMut::from(&[0xE0u8, 0][..]);
    assert_eq!(decode(&mut b, 64, V5).unwrap().unwrap(), Packet::Disconnect(Disconnect::default()));
}

#[test]
fn publish_overrides() {
    let base = rich_props();
    let mut out = BytesMut::new();
    let ov = PublishOverrides { topic_alias: Some(2), omit_topic: false, subscription_ids: &[7], message_expiry: Some(10) };
    encode_publish_header(&mut out, V5, false, QoS::AtLeastOnce, false, "t/1", 11, Some(&base), &ov, 3);
    out.put_slice(b"abc");
    let Packet::Publish(p) = decode(&mut out, 1024, V5).unwrap().unwrap() else { panic!() };
    let pr = p.props.unwrap();
    assert_eq!(pr.topic_alias, Some(2));
    assert_eq!(pr.subscription_identifiers, vec![7]);
    assert_eq!(pr.message_expiry_interval, Some(10));
    assert_eq!(pr.user_properties, base.user_properties);
    assert_eq!(&p.payload[..], b"abc");
    // v3 encoding drops properties entirely.
    let mut out = BytesMut::new();
    encode_publish_header(&mut out, V311, false, QoS::AtMostOnce, false, "t", 0, Some(&base), &ov, 0);
    assert_eq!(&out[..], &[0x30, 3, 0, 1, b't']);
}

#[test]
fn large_remaining_length() {
    let p = Packet::Publish(Publish {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "big".into(),
        pkid: 1,
        payload: Bytes::from(vec![1u8; 3_000_000]),
        props: None,
    });
    let mut out = BytesMut::new();
    encode(&p, &mut out, V311);
    assert_eq!(decode(&mut out, 4 << 20, V311).unwrap().unwrap(), p);
}

#[test]
fn rejects_garbage() {
    let mut b = BytesMut::from(&[0x30u8, 0xFF, 0xFF, 0xFF, 0xFF, 0x01][..]);
    assert_eq!(decode(&mut b, usize::MAX, V311), Err(Error::MalformedLength));
    let mut b = BytesMut::from(&[0x00u8, 0x00][..]);
    assert_eq!(decode(&mut b, 1024, V311), Err(Error::InvalidPacketType(0)));
    let mut b = BytesMut::from(&[0xF0u8, 0x00][..]);
    assert_eq!(decode(&mut b, 1024, V311), Err(Error::InvalidPacketType(15)));
    let mut b = BytesMut::from(&[0x82u8, 0x02, 0x00, 0x01][..]);
    assert_eq!(decode(&mut b, 1024, V311), Err(Error::EmptySubscription));
    let mut b = BytesMut::from(&[0x30u8, 0x03, 0x00, 0x01, b'#'][..]);
    assert_eq!(decode(&mut b, 1024, V311), Err(Error::InvalidTopic));
    // Empty topic is only legal in v5 (topic alias).
    let mut b = BytesMut::from(&[0x30u8, 0x02, 0x00, 0x00][..]);
    assert_eq!(decode(&mut b, 1024, V311), Err(Error::InvalidTopic));
    let mut b = BytesMut::from(&[0x30u8, 0x10, 0x00][..]);
    assert_eq!(decode(&mut b, 8, V311), Err(Error::PacketTooLarge(18)));
    // Duplicate property.
    let mut b = BytesMut::from(&[0x30u8, 0x0D, 0x00, 0x01, b't', 0x0A, 0x02, 0, 0, 0, 1, 0x02, 0, 0, 0][..]);
    assert!(decode(&mut b, 1024, V5).is_err());
}

#[test]
fn payload_is_zero_copy() {
    let p = Packet::Publish(Publish {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: false,
        topic: "t".into(),
        pkid: 0,
        payload: Bytes::from(vec![5u8; 64]),
        props: None,
    });
    let mut out = BytesMut::new();
    encode(&p, &mut out, V311);
    let base = out.as_ptr() as usize;
    let Packet::Publish(d) = decode(&mut out, 1024, V311).unwrap().unwrap() else { panic!() };
    assert_eq!(d.payload.as_ptr() as usize - base, 5);
}
