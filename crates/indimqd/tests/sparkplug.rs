//! Sparkplug B plugin end to end.

mod common;

use std::time::Duration;

use common::*;
use indimq::Broker;
use indimq_codec::{LastWill, Properties, Publish, QoS};
use indimq_connectors::client::{Client, ConnectOptions};
use indimq_rules::{ActionConfig, RuleConfig, RuleEngine};
use indimq_sparkplug::{
    proto::{datatype as dt, Metric, MetricValue, Payload},
    SparkplugConfig, SparkplugPlugin,
};
use prost::Message as _;
use serde_json::{json, Value};
use tokio::time::timeout;

fn metric(name: Option<&str>, alias: u64, t: u32, v: MetricValue) -> Metric {
    Metric { name: name.map(String::from), alias: Some(alias), datatype: Some(t), value: Some(v), ..Default::default() }
}

fn bd(seq: u64) -> Metric {
    Metric { name: Some("bdSeq".into()), datatype: Some(dt::INT64), value: Some(MetricValue::LongValue(seq)), ..Default::default() }
}

fn payload(seq: Option<u64>, metrics: Vec<Metric>) -> Vec<u8> {
    Payload { timestamp: Some(1_700_000_000_000), metrics, seq, uuid: None, body: None }.encode_to_vec()
}

/// Read until a PUBLISH on `topic` arrives.
async fn wait_topic(c: &mut Client, topic: &str) -> Publish {
    timeout(Duration::from_secs(5), async {
        loop {
            let m = c.next_publish().await.unwrap();
            if &*m.topic == topic {
                return m;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no message on {topic}"))
}

async fn wait_event(c: &mut Client, kind: &str) -> Value {
    timeout(Duration::from_secs(5), async {
        loop {
            let m = c.next_publish().await.unwrap();
            if &*m.topic == "$sparkplug/events" {
                let v: Value = serde_json::from_slice(&m.payload).unwrap();
                if v["event"] == kind {
                    return v;
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no {kind} event"))
}

fn j(p: &Publish) -> Value {
    serde_json::from_slice(&p.payload).unwrap()
}

#[tokio::test]
async fn sparkplug_lifecycle() {
    let sp = SparkplugPlugin::new(SparkplugConfig {
        json_prefix: Some("spJSON".into()),
        metric_prefix: Some("uns".into()),
        rebirth_interval_secs: 0,
        validate_payloads: true,
        ..Default::default()
    });
    let rules = RuleEngine::new(
        vec![RuleConfig {
            name: "hot".into(),
            sql: r#"SELECT sp_metric(payload, 'Temp') AS t FROM "spBv1.0/+/NBIRTH/+" WHERE sp_metric(payload, 'Temp') > 20"#.into(),
            enabled: true,
            actions: vec![ActionConfig::Republish { topic: "alerts/hot".into(), qos: 0, retain: false }],
        }],
        &Default::default(),
        64,
    )
    .unwrap();
    let (_b, addr) = start(Broker::builder().config(cfg()).hook(sp).hook(rules)).await;

    let mut w = connect5(&addr, "watch").await;
    w.subscribe(&[
        ("$sparkplug/#", QoS::AtMostOnce),
        ("uns/#", QoS::AtMostOnce),
        ("spJSON/#", QoS::AtMostOnce),
        ("spBv1.0/plant/NCMD/#", QoS::AtMostOnce),
        ("alerts/#", QoS::AtMostOnce),
    ])
    .await
    .unwrap();

    // Edge node with NDEATH will carrying bdSeq 0.
    let will = LastWill {
        topic: "spBv1.0/plant/NDEATH/gw1".into(),
        payload: payload(None, vec![bd(0)]).into(),
        qos: QoS::AtLeastOnce,
        retain: false,
        props: Properties::default(),
    };
    let mut gw = Client::connect(&addr, ConnectOptions { will: Some(will), ..opts("gw1") }).await.unwrap();

    // NBIRTH
    let nbirth = payload(
        Some(0),
        vec![
            bd(0),
            metric(Some("Temp"), 1, dt::FLOAT, MetricValue::FloatValue(20.5)),
            metric(Some("Line/Running"), 2, dt::BOOLEAN, MetricValue::BooleanValue(true)),
        ],
    );
    gw.publish("spBv1.0/plant/NBIRTH/gw1", nbirth, QoS::AtMostOnce, false).await.unwrap();
    let st = j(&wait_topic(&mut w, "$sparkplug/state/plant/gw1").await);
    assert_eq!(st["online"], true);
    assert_eq!(st["bdSeq"], 0);
    let temp = j(&wait_topic(&mut w, "uns/plant/gw1/Temp").await);
    assert_eq!(temp["value"], 20.5);
    assert_eq!(temp["datatype"], "Float");
    // Metric names with '/' become topic levels (UNS).
    assert_eq!(j(&wait_topic(&mut w, "uns/plant/gw1/Line/Running").await)["value"], true);
    // Rule engine decoded the protobuf payload.
    assert_eq!(j(&wait_topic(&mut w, "alerts/hot").await), json!({"t": 20.5}));

    // DBIRTH + alias-only DDATA: names resolved from the birth certificate.
    gw.publish(
        "spBv1.0/plant/DBIRTH/gw1/plc1",
        payload(Some(1), vec![metric(Some("Pressure"), 3, dt::INT16, MetricValue::IntValue(0xFFFF))]),
        QoS::AtMostOnce,
        false,
    )
    .await
    .unwrap();
    assert_eq!(j(&wait_topic(&mut w, "$sparkplug/state/plant/gw1/plc1").await)["online"], true);
    assert_eq!(j(&wait_topic(&mut w, "uns/plant/gw1/plc1/Pressure").await)["value"], -1, "Int16 is sign-extended");
    gw.publish("spBv1.0/plant/DDATA/gw1/plc1", payload(Some(2), vec![metric(None, 3, 0, MetricValue::IntValue(42))]), QoS::AtMostOnce, false).await.unwrap();
    let mirror = j(&wait_topic(&mut w, "spJSON/plant/DDATA/gw1/plc1").await);
    assert_eq!(mirror["metrics"][0]["name"], "Pressure");
    assert_eq!(mirror["metrics"][0]["value"], 42);
    assert_eq!(mirror["client"], "gw1");

    // Sequence gap (expected 3, got 7): event + Rebirth NCMD.
    gw.publish("spBv1.0/plant/NDATA/gw1", payload(Some(7), vec![metric(None, 1, 0, MetricValue::FloatValue(1.0))]), QoS::AtMostOnce, false).await.unwrap();
    let ev = wait_event(&mut w, "seq_gap").await;
    assert_eq!((ev["expected"].clone(), ev["got"].clone()), (json!(3), json!(7)));
    let cmd = wait_topic(&mut w, "spBv1.0/plant/NCMD/gw1").await;
    let cmd = Payload::decode(&cmd.payload[..]).unwrap();
    assert_eq!(cmd.metrics[0].name.as_deref(), Some("Node Control/Rebirth"));

    // Unknown alias.
    gw.publish("spBv1.0/plant/NDATA/gw1", payload(Some(8), vec![metric(None, 99, 0, MetricValue::IntValue(1))]), QoS::AtMostOnce, false).await.unwrap();
    assert_eq!(wait_event(&mut w, "unknown_alias").await["aliases"], json!([99]));

    // Invalid protobuf on spBv1.0 is dropped by validate_payloads.
    let mut raw = connect(&addr, "raw").await;
    raw.subscribe(&[("spBv1.0/plant/NDATA/#", QoS::AtMostOnce)]).await.unwrap();
    gw.publish("spBv1.0/plant/NDATA/gw1", &b"not protobuf \xff\xff\xff"[..], QoS::AtMostOnce, false).await.unwrap();
    none(&mut raw).await;

    // A stale NDEATH (old bdSeq) does not take the node offline.
    let mut other = connect(&addr, "other").await;
    other.publish("spBv1.0/plant/NDEATH/gw1", payload(None, vec![bd(41)]), QoS::AtMostOnce, false).await.unwrap();
    assert_eq!(wait_event(&mut w, "stale_death_ignored").await["bdSeq"], 41);

    // The real NDEATH (the will, bdSeq 0) does.
    gw.abort();
    let st = j(&wait_topic(&mut w, "$sparkplug/state/plant/gw1").await);
    assert_eq!(st["online"], false);
    assert_eq!(st["devices"]["plc1"]["online"], false);

    // State is retained for late subscribers.
    let mut late = connect(&addr, "late").await;
    late.subscribe(&[("$sparkplug/state/plant/gw1", QoS::AtMostOnce)]).await.unwrap();
    let m = next(&mut late).await;
    assert!(m.retain);
    assert_eq!(j(&m)["online"], false);
}
