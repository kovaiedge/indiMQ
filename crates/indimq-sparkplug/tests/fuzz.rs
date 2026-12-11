//! Sparkplug decoding + JSON conversion never panics on arbitrary input.

use indimq_sparkplug::{decode_to_json, parse_topic, proto::*};
use prost::Message;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

#[test]
fn decode_never_panics() {
    let seed = Payload {
        timestamp: Some(1),
        seq: Some(2),
        metrics: (1..35)
            .map(|t| Metric {
                name: Some(format!("m{t}")),
                alias: Some(t as u64),
                datatype: Some(t),
                value: Some(MetricValue::BytesValue(vec![1, 2, 3, 4, 5, 6, 7, 8, 9])),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
    .encode_to_vec();
    let mut r = Rng(7);
    for i in 0..50_000 {
        let mut b = if i % 2 == 0 { seed.clone() } else { (0..(r.next() % 200) as usize).map(|_| r.next() as u8).collect() };
        if !b.is_empty() {
            let n = b.len();
            for _ in 0..3 {
                b[(r.next() as usize) % n] = r.next() as u8;
            }
        }
        let _ = decode_to_json(&b);
    }
    // Hostile BooleanArray count (4 billion) must not spin.
    let evil = Payload {
        metrics: vec![Metric {
            datatype: Some(datatype::BOOLEAN_ARRAY),
            value: Some(MetricValue::BytesValue(vec![0xFF, 0xFF, 0xFF, 0xFF, 0xAA])),
            ..Default::default()
        }],
        ..Default::default()
    };
    let t = std::time::Instant::now();
    let j = decode_to_json(&evil.encode_to_vec()).unwrap();
    assert_eq!(j["metrics"][0]["value"].as_array().unwrap().len(), 8);
    assert!(t.elapsed() < std::time::Duration::from_millis(100));
    for t in ["spBv1.0", "spBv1.0/", "spBv1.0//NDATA/", "spBv1.0/a/NDATA/b/c/d", "spBv1.0/STATE/", "spBv1.0/a/DBIRTH/e"] {
        let _ = parse_topic(t);
    }
}
