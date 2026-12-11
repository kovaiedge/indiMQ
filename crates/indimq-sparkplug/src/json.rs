//! Sparkplug B payload → JSON, with typed value decoding (signed integers,
//! DateTime, packed arrays, DataSets, Templates, PropertySets).

use std::collections::HashMap;

use serde_json::{json, Map, Value};

use crate::proto::{datatype as dt, *};

fn num_f64(v: f64) -> Value {
    serde_json::Number::from_f64(v).map(Value::Number).unwrap_or(Value::Null)
}

/// Decode a metric's value according to its datatype.
pub fn metric_value(datatype: u32, v: &Option<MetricValue>) -> Value {
    let Some(v) = v else { return Value::Null };
    match v {
        MetricValue::IntValue(x) => match datatype {
            dt::INT8 => json!(*x as u8 as i8),
            dt::INT16 => json!(*x as u16 as i16),
            dt::INT32 => json!(*x as i32),
            _ => json!(*x),
        },
        MetricValue::LongValue(x) => match datatype {
            dt::INT64 => json!(*x as i64),
            _ => json!(*x),
        },
        MetricValue::FloatValue(x) => num_f64(*x as f64),
        MetricValue::DoubleValue(x) => num_f64(*x),
        MetricValue::BooleanValue(x) => json!(x),
        MetricValue::StringValue(s) => json!(s),
        MetricValue::BytesValue(b) => array_value(datatype, b).unwrap_or_else(|| Value::String(hex(b))),
        MetricValue::DatasetValue(d) => dataset(d),
        MetricValue::TemplateValue(t) => template(t),
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Sparkplug 3.0 packed arrays (little-endian).
fn array_value(t: u32, b: &[u8]) -> Option<Value> {
    macro_rules! le {
        ($ty:ty, $n:expr) => {
            Value::Array(b.chunks_exact($n).map(|c| json!(<$ty>::from_le_bytes(c.try_into().unwrap()))).collect())
        };
    }
    Some(match t {
        dt::INT8_ARRAY => Value::Array(b.iter().map(|x| json!(*x as i8)).collect()),
        dt::UINT8_ARRAY => Value::Array(b.iter().map(|x| json!(*x)).collect()),
        dt::INT16_ARRAY => le!(i16, 2),
        dt::UINT16_ARRAY => le!(u16, 2),
        dt::INT32_ARRAY => le!(i32, 4),
        dt::UINT32_ARRAY => le!(u32, 4),
        dt::INT64_ARRAY | dt::DATETIME_ARRAY => le!(i64, 8),
        dt::UINT64_ARRAY => le!(u64, 8),
        dt::FLOAT_ARRAY => Value::Array(b.chunks_exact(4).map(|c| num_f64(f32::from_le_bytes(c.try_into().unwrap()) as f64)).collect()),
        dt::DOUBLE_ARRAY => Value::Array(b.chunks_exact(8).map(|c| num_f64(f64::from_le_bytes(c.try_into().unwrap()))).collect()),
        dt::BOOLEAN_ARRAY => {
            if b.len() < 4 {
                return None;
            }
            let bits = &b[4..];
            // The count is attacker-controlled: never iterate past the bits
            // actually present (a 4-billion count would spin the worker).
            let n = (u32::from_le_bytes(b[..4].try_into().unwrap()) as usize).min(bits.len() * 8);
            Value::Array((0..n).filter_map(|i| bits.get(i / 8).map(|byte| json!(byte & (0x80 >> (i % 8)) != 0))).collect())
        }
        dt::STRING_ARRAY => Value::Array(b.split(|c| *c == 0).filter(|s| !s.is_empty()).map(|s| json!(String::from_utf8_lossy(s))).collect()),
        _ => return None,
    })
}

fn dataset(d: &DataSet) -> Value {
    let rows: Vec<Value> = d
        .rows
        .iter()
        .map(|r| {
            Value::Array(
                r.elements
                    .iter()
                    .enumerate()
                    .map(|(i, e)| {
                        let t = d.types.get(i).copied().unwrap_or(0);
                        match &e.value {
                            Some(DataSetValueKind::IntValue(x)) => metric_value(t, &Some(MetricValue::IntValue(*x))),
                            Some(DataSetValueKind::LongValue(x)) => metric_value(t, &Some(MetricValue::LongValue(*x))),
                            Some(DataSetValueKind::FloatValue(x)) => num_f64(*x as f64),
                            Some(DataSetValueKind::DoubleValue(x)) => num_f64(*x),
                            Some(DataSetValueKind::BooleanValue(x)) => json!(x),
                            Some(DataSetValueKind::StringValue(s)) => json!(s),
                            None => Value::Null,
                        }
                    })
                    .collect(),
            )
        })
        .collect();
    json!({ "columns": d.columns, "types": d.types.iter().map(|t| dt::name(*t)).collect::<Vec<_>>(), "rows": rows })
}

fn template(t: &Template) -> Value {
    let params: Map<String, Value> = t
        .parameters
        .iter()
        .map(|p| {
            let v = match &p.value {
                Some(ParameterValue::IntValue(x)) => json!(x),
                Some(ParameterValue::LongValue(x)) => json!(x),
                Some(ParameterValue::FloatValue(x)) => num_f64(*x as f64),
                Some(ParameterValue::DoubleValue(x)) => num_f64(*x),
                Some(ParameterValue::BooleanValue(x)) => json!(x),
                Some(ParameterValue::StringValue(s)) => json!(s),
                None => Value::Null,
            };
            (p.name.clone().unwrap_or_default(), v)
        })
        .collect();
    json!({
        "template_ref": t.template_ref,
        "is_definition": t.is_definition.unwrap_or(false),
        "version": t.version,
        "parameters": params,
        "metrics": t.metrics.iter().map(|m| metric(m, None)).collect::<Vec<_>>(),
    })
}

fn property_value(p: &PropertyValue) -> Value {
    if p.is_null == Some(true) {
        return Value::Null;
    }
    match &p.value {
        Some(PropertyValueKind::IntValue(x)) => json!(x),
        Some(PropertyValueKind::LongValue(x)) => json!(x),
        Some(PropertyValueKind::FloatValue(x)) => num_f64(*x as f64),
        Some(PropertyValueKind::DoubleValue(x)) => num_f64(*x),
        Some(PropertyValueKind::BooleanValue(x)) => json!(x),
        Some(PropertyValueKind::StringValue(s)) => json!(s),
        Some(PropertyValueKind::PropertysetValue(s)) => property_set(s),
        Some(PropertyValueKind::PropertysetsValue(l)) => Value::Array(l.propertyset.iter().map(property_set).collect()),
        None => Value::Null,
    }
}

pub fn property_set(p: &PropertySet) -> Value {
    Value::Object(p.keys.iter().cloned().zip(p.values.iter().map(property_value)).collect())
}

/// Alias → (name, datatype) learned from BIRTH certificates.
pub type AliasMap = HashMap<u64, (String, u32)>;

/// One metric as JSON. `aliases` fills in name/datatype for alias-only
/// DATA metrics.
pub fn metric(m: &Metric, aliases: Option<&AliasMap>) -> Value {
    let known = m.alias.and_then(|a| aliases.and_then(|al| al.get(&a)));
    let name = m.name.clone().or_else(|| known.map(|k| k.0.clone()));
    let datatype = m.datatype.or_else(|| known.map(|k| k.1)).unwrap_or(0);
    let mut o = Map::new();
    o.insert("name".into(), name.map(Value::String).unwrap_or(Value::Null));
    if let Some(a) = m.alias {
        o.insert("alias".into(), json!(a));
    }
    if let Some(t) = m.timestamp {
        o.insert("timestamp".into(), json!(t));
    }
    o.insert("datatype".into(), json!(dt::name(datatype)));
    let value = if m.is_null == Some(true) { Value::Null } else { metric_value(datatype, &m.value) };
    o.insert("value".into(), value);
    if m.is_historical == Some(true) {
        o.insert("is_historical".into(), json!(true));
    }
    if m.is_transient == Some(true) {
        o.insert("is_transient".into(), json!(true));
    }
    if let Some(p) = &m.properties {
        o.insert("properties".into(), property_set(p));
    }
    Value::Object(o)
}

/// A whole payload as JSON.
pub fn payload(p: &Payload, aliases: Option<&AliasMap>) -> Value {
    let mut o = Map::new();
    if let Some(t) = p.timestamp {
        o.insert("timestamp".into(), json!(t));
    }
    if let Some(s) = p.seq {
        o.insert("seq".into(), json!(s));
    }
    if let Some(u) = &p.uuid {
        o.insert("uuid".into(), json!(u));
    }
    o.insert("metrics".into(), Value::Array(p.metrics.iter().map(|m| metric(m, aliases)).collect()));
    Value::Object(o)
}
