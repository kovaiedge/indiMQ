//! MQTT 5 enhanced authentication (AUTH packets): SCRAM-SHA-256 and a
//! custom method from a plugin.

mod common;

use std::sync::{Arc, Mutex};

use common::*;
use indimq::{AuthState, AuthStep, Broker, Bytes, Config, ConnectInfo, Hook};
use indimq_auth::{scram, AclAction, AclRule, AuthConfig, AuthPlugin, Permission, User};
use indimq_codec::{reason, Auth, Packet, Properties, QoS};
use indimq_connectors::client::{Client, ConnectOptions};
use tokio::net::TcpStream;

fn auth_plugin() -> AuthPlugin {
    AuthPlugin::new(AuthConfig {
        users: vec![User {
            username: "alice".into(),
            password: Some("wonderland".into()),
            password_hash: None,
            password_sha256: None,
            salt: String::new(),
            superuser: false,
        }],
        acl: vec![AclRule {
            id: None,
            permission: Permission::Allow,
            action: AclAction::All,
            topic: "users/%u/#".into(),
            username: None,
            clientid: None,
            listener: None,
        }],
        acl_default: Permission::Deny,
        ..Default::default()
    })
    .unwrap()
}

/// SCRAM connect: CONNECT carries client-first; the handler answers the
/// server-first challenge.
async fn scram_connect(addr: &str, id: &str, user: &str, pw: &str) -> std::io::Result<(Client, Arc<Mutex<scram::Client>>)> {
    let sc = Arc::new(Mutex::new(scram::Client::new(user, pw)));
    let first = sc.lock().unwrap().client_first();
    let o = ConnectOptions {
        props: Properties { authentication_method: Some(scram::METHOD.into()), authentication_data: Some(first.into_bytes().into()), ..Default::default() },
        ..opts5(id)
    };
    let s2 = sc.clone();
    let handler = Box::new(move |data: Option<&[u8]>| s2.lock().unwrap().client_final(data?).ok().map(String::into_bytes));
    let c = Client::connect_auth(Box::new(TcpStream::connect(addr).await?), o, Some(handler)).await?;
    Ok((c, sc))
}

#[tokio::test]
async fn scram_sha256_connect_and_acl_identity() {
    let (_b, addr) = start(Broker::builder().config(Config { allow_anonymous: false, ..cfg() }).hook(auth_plugin())).await;
    let (mut c, sc) = scram_connect(&addr, "dev1", "alice", "wonderland").await.unwrap();
    // CONNACK echoes the method and carries server-final; verify it (mutual auth).
    let p = &c.connack.props;
    assert_eq!(p.authentication_method.as_deref(), Some(scram::METHOD));
    assert!(sc.lock().unwrap().verify_server(p.authentication_data.as_deref().unwrap()), "server signature must verify");
    // No username in CONNECT, yet ACLs see "alice" from SCRAM.
    assert_eq!(c.subscribe(&[("users/alice/#", QoS::AtLeastOnce), ("users/bob/#", QoS::AtLeastOnce)]).await.unwrap(), vec![1, reason::NOT_AUTHORIZED]);
    c.publish("users/alice/x", "hi", QoS::AtLeastOnce, false).await.unwrap();
    assert_eq!(&next(&mut c).await.payload[..], b"hi");
}

#[tokio::test]
async fn scram_failures() {
    let (_b, addr) = start(Broker::builder().config(Config { allow_anonymous: false, ..cfg() }).hook(auth_plugin())).await;
    let e = scram_connect(&addr, "x", "alice", "wrong").await.err().unwrap();
    assert!(e.to_string().contains("0x87"), "{e}");
    let e = scram_connect(&addr, "y", "nobody", "x").await.err().unwrap();
    assert!(e.to_string().contains("0x87"), "{e}");
    // Unknown method.
    let o = ConnectOptions { props: Properties { authentication_method: Some("KERBEROS".into()), ..Default::default() }, ..opts5("z") };
    let e = Client::connect(&addr, o).await.err().unwrap();
    assert!(e.to_string().contains("0x8c"), "{e}");
    // Plain username/password still works for the same user (PBKDF2 check).
    let o = ConnectOptions { username: Some("alice".into()), password: Some("wonderland".into()), ..opts5("plain") };
    Client::connect(&addr, o).await.unwrap();
}

#[tokio::test]
async fn scram_reauthentication() {
    let (_b, addr) = start(Broker::builder().config(Config { allow_anonymous: false, ..cfg() }).hook(auth_plugin())).await;
    let (mut c, _) = scram_connect(&addr, "dev1", "alice", "wonderland").await.unwrap();
    let mut sc = scram::Client::new("alice", "wonderland");
    let auth = |reason, data: String| {
        Packet::Auth(Auth {
            reason,
            props: Some(Box::new(Properties {
                authentication_method: Some(scram::METHOD.into()),
                authentication_data: Some(data.into_bytes().into()),
                ..Default::default()
            })),
        })
    };
    c.send(&auth(reason::RE_AUTHENTICATE, sc.client_first())).await.unwrap();
    let Packet::Auth(a) = c.recv().await.unwrap() else { panic!("expected AUTH") };
    assert_eq!(a.reason, reason::CONTINUE_AUTHENTICATION);
    let fin = sc.client_final(a.props.unwrap().authentication_data.as_deref().unwrap()).unwrap();
    c.send(&auth(reason::CONTINUE_AUTHENTICATION, fin)).await.unwrap();
    let Packet::Auth(a) = c.recv().await.unwrap() else { panic!("expected AUTH") };
    assert_eq!(a.reason, reason::SUCCESS);
    assert!(sc.verify_server(a.props.unwrap().authentication_data.as_deref().unwrap()));
    // Connection keeps working.
    c.subscribe(&[("users/alice/#", QoS::AtMostOnce)]).await.unwrap();
}

#[tokio::test]
async fn auth_packet_without_enhanced_auth_is_protocol_error() {
    let (_b, addr) = plain().await;
    let mut c = connect5(&addr, "c").await;
    c.send(&Packet::Auth(Auth {
        reason: reason::RE_AUTHENTICATE,
        props: Some(Box::new(Properties { authentication_method: Some("X".into()), ..Default::default() })),
    }))
    .await
    .unwrap();
    match c.recv().await.unwrap() {
        Packet::Disconnect(d) => assert_eq!(d.reason, reason::PROTOCOL_ERROR),
        p => panic!("expected DISCONNECT, got {p:?}"),
    }
}

/// A custom two-step challenge/response method implemented by a plugin.
struct Totp;
impl Hook for Totp {
    fn name(&self) -> &str {
        "otp"
    }
    fn supports_auth_method(&self, m: &str) -> bool {
        m == "X-OTP"
    }
    fn auth_exchange(&self, c: &ConnectInfo<'_>, _m: &str, data: Option<&[u8]>, state: &mut AuthState) -> AuthStep {
        match state.take() {
            None => {
                *state = Some(Box::new(c.client_id.to_string()));
                AuthStep::Continue(Some(Bytes::from_static(b"challenge-42")))
            }
            Some(_) if data == Some(b"response-42") => AuthStep::Success { data: None, username: Some("otp-user".into()) },
            Some(_) => AuthStep::Fail(reason::NOT_AUTHORIZED),
        }
    }
}

#[tokio::test]
async fn custom_auth_method_plugin() {
    let (b, addr) = start(Broker::builder().config(cfg()).hook(Totp)).await;
    let o = ConnectOptions { props: Properties { authentication_method: Some("X-OTP".into()), ..Default::default() }, ..opts5("otp-client") };
    let h = Box::new(|d: Option<&[u8]>| (d == Some(b"challenge-42")).then(|| b"response-42".to_vec()));
    Client::connect_auth(Box::new(TcpStream::connect(&addr).await.unwrap()), o.clone(), Some(h)).await.unwrap();
    let c = b.handle.clients().into_iter().find(|c| c.client_id == "otp-client").unwrap();
    assert_eq!(c.username.as_deref(), Some("otp-user"));
    let bad = Box::new(|_: Option<&[u8]>| Some(b"guess".to_vec()));
    assert!(Client::connect_auth(Box::new(TcpStream::connect(&addr).await.unwrap()), o, Some(bad)).await.is_err());
}
