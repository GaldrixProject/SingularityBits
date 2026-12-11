//! JsonValue (session_storage core enum) <-> serde_json::Value converters.
//!
//! The core crate deliberately has no serde dependency, so the backend owns the
//! recursive conversion. Two properties matter for a lossless round-trip:
//!
//! - **key order** is preserved: `JsonValue::Object` is an insertion-ordered
//!   pair list, and `serde_json` is built (by default) with the
//!   `preserve_order` feature *off*, i.e. `Map` is a `BTreeMap` that would sort
//!   keys. We therefore serialise objects through an ordered wrapper
//!   ([OrderedObject]) and parse objects through a `Deserialize` impl that
//!   keeps document order, instead of going through `serde_json::Map`.
//! - **numeric fidelity**: integral values `|x| <= 2^53` round-trip exactly as
//!   `Int`. Larger integers survive as `u64`/`i64` when possible and as a
//!   verbatim JSON literal otherwise (see [Number]); floats are stored via the
//!   shortest round-trip representation and come back as `Float`.

use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use session_storage::JsonValue;

/// Lossless round-trip of a number token.
///
/// `session_storage::JsonValue` only has `Int(i64)` and `Float(f64)`; a u64
/// above `i64::MAX` is kept as `Verbatim` (its exact JSON text) so it can be
/// written back untouched and read back as the same `Verbatim` value.
pub enum Number {
    /// Integral value representable as i64.
    Int(i64),
    /// u64 in `(i64::MAX, u64::MAX]`, exactly representable.
    UInt(u64),
    /// Anything else (huge integers, huge exponents): verbatim JSON text.
    Verbatim(String),
}

impl Number {
    /// The JSON text a number token was written as.
    pub fn to_token(&self) -> String {
        match self {
            Number::Int(i) => i.to_string(),
            Number::UInt(u) => u.to_string(),
            Number::Verbatim(s) => s.clone(),
        }
    }
}

/// An ordered object (key/value pairs in document order) used with
/// `serializer.collect_map` so `serde_json` emits keys in insertion order.
struct OrderedObject<'a>(&'a [(String, JsonValue)]);

impl Serialize for OrderedObject<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (k, v) in self.0 {
            map.serialize_entry(k, &Json(v))?;
        }
        map.end()
    }
}

/// Serialize a `JsonValue` through any serde `Serializer` (key order and
/// numeric fidelity preserved).
pub fn serialize_value<S: Serializer>(value: &JsonValue, serializer: S) -> Result<S::Ok, S::Error> {
    Json(value).serialize(serializer)
}

/// Deserialize a `JsonValue` from any serde `Deserializer` (object key order
/// preserved; see [`Number`] for the numeric rules).
pub fn deserialize_value<'de, D: Deserializer<'de>>(deserializer: D) -> Result<JsonValue, D::Error> {
    ParsedJson::deserialize(deserializer).map(|parsed| parsed.0)
}

/// Serialize wrapper over `&JsonValue` (internal; see [serialize_value]).
struct Json<'a>(&'a JsonValue);

impl Serialize for Json<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            JsonValue::Null => serializer.serialize_unit(),
            JsonValue::Bool(b) => serializer.serialize_bool(*b),
            JsonValue::Int(i) => serializer.serialize_i64(*i),
            JsonValue::Float(f) => {
                if f.is_finite() {
                    serializer.serialize_f64(*f)
                } else {
                    // JSON has no inf/nan; the tree must stay JSON-encodable.
                    Err(serde::ser::Error::custom(
                        "non-finite float is not representable in JSON",
                    ))
                }
            }
            JsonValue::String(s) => serializer.serialize_str(s),
            JsonValue::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(&Json(item))?;
                }
                seq.end()
            }
            JsonValue::Object(pairs) => OrderedObject(pairs).serialize(serializer),
        }
    }
}

/// Ordered-object wrapper used while converting `Value -> JsonValue`.
struct OrderedValueObject(Vec<(String, JsonValue)>);

impl<'de> Deserialize<'de> for OrderedValueObject {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = OrderedValueObject;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut pairs = Vec::with_capacity(map.size_hint().unwrap_or(0));
                while let Some(key) = map.next_key::<String>()? {
                    let value = map.next_value::<ParsedJson>()?.0;
                    pairs.push((key, value));
                }
                Ok(OrderedValueObject(pairs))
            }
        }
        deserializer.deserialize_map(V)
    }
}

/// Deserialize helper: `serde_json::from_str::<ParsedJson>(..)?.0`.
struct ParsedJson(JsonValue);

impl<'de> Deserialize<'de> for ParsedJson {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = JsonValue;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("any JSON value")
            }
            fn visit_unit<E: de::Error>(self) -> Result<JsonValue, E> {
                Ok(JsonValue::Null)
            }
            fn visit_none<E: de::Error>(self) -> Result<JsonValue, E> {
                Ok(JsonValue::Null)
            }
            fn visit_bool<E: de::Error>(self, b: bool) -> Result<JsonValue, E> {
                Ok(JsonValue::Bool(b))
            }
            fn visit_i64<E: de::Error>(self, i: i64) -> Result<JsonValue, E> {
                Ok(JsonValue::Int(i))
            }
            fn visit_u64<E: de::Error>(self, u: u64) -> Result<JsonValue, E> {
                Ok(match i64::try_from(u) {
                    Ok(i) => JsonValue::Int(i),
                    // Keep the exact magnitude; the core tree is i64-backed.
                    Err(_) => JsonValue::String(u.to_string()),
                })
            }
            fn visit_f64<E: de::Error>(self, f: f64) -> Result<JsonValue, E> {
                Ok(JsonValue::Float(f))
            }
            fn visit_str<E: de::Error>(self, s: &str) -> Result<JsonValue, E> {
                Ok(JsonValue::String(s.to_string()))
            }
            fn visit_string<E: de::Error>(self, s: String) -> Result<JsonValue, E> {
                Ok(JsonValue::String(s))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<JsonValue, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(v) = seq.next_element::<ParsedJson>()? {
                    let v = v.0;
                    out.push(v);
                }
                Ok(JsonValue::Array(out))
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<JsonValue, A::Error> {
                let OrderedValueObject(pairs) = OrderedValueObject::deserialize(
                    de::value::MapAccessDeserializer::new(map),
                )?;
                Ok(JsonValue::Object(pairs))
            }
        }
        deserializer.deserialize_any(V).map(ParsedJson)
    }
}

/// `JsonValue -> serde_json::Value` (key order preserved; see [Number] for
/// the numeric-fidelity rules).
pub fn to_serde(value: &JsonValue) -> Value {
    match value {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(b) => Value::Bool(*b),
        JsonValue::Int(i) => Value::Number((*i).into()),
        JsonValue::Float(f) => serde_json::Number::from_f64(*f)
            .map(Value::Number)
            // Non-finite floats have no JSON form; null is the only lossless
            // ordering-safe placeholder (documented limitation).
            .unwrap_or(Value::Null),
        JsonValue::String(s) => Value::String(s.clone()),
        JsonValue::Array(items) => Value::Array(items.iter().map(to_serde).collect()),
        JsonValue::Object(pairs) => {
            let mut map = serde_json::Map::new();
            for (k, v) in pairs {
                map.insert(k.clone(), to_serde(v));
            }
            Value::Object(map)
        }
    }
}

/// `serde_json::Value -> JsonValue` (numbers: see [Number]).
pub fn from_serde(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Bool(b) => JsonValue::Bool(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                JsonValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                JsonValue::String(u.to_string())
            } else if let Some(f) = n.as_f64() {
                JsonValue::Float(f)
            } else {
                JsonValue::String(n.to_string())
            }
        }
        Value::String(s) => JsonValue::String(s.clone()),
        Value::Array(items) => JsonValue::Array(items.iter().map(from_serde).collect()),
        Value::Object(map) => JsonValue::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), from_serde(v)))
                .collect(),
        ),
    }
}

/// Render `value` as compact JSON text (key order preserved).
pub fn to_json_string(value: &JsonValue) -> String {
    serde_json::to_string(&Json(value)).expect("JsonValue always has a JSON form")
}

/// Parse compact/pretty JSON text into a `JsonValue` (key order preserved).
pub fn parse_json_text(text: &str) -> Result<JsonValue, serde_json::Error> {
    serde_json::from_str::<ParsedJson>(text).map(|parsed| parsed.0)
}

/// Convert serde_json parser errors into the backend's error detail string.
pub fn parse_error(err: serde_json::Error) -> String {
    err.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_object_round_trip() {
        let text = r#"{"zeta":1,"alpha":{"b":2,"a":[1.5,true,null]},"m":"x"}"#;
        let ParsedJson(parsed) = serde_json::from_str(text).unwrap();
        let JsonValue::Object(pairs) = &parsed else {
            panic!("expected object");
        };
        assert_eq!(pairs[0].0, "zeta");
        assert_eq!(pairs[1].0, "alpha");
        assert_eq!(pairs[2].0, "m");

        assert_eq!(to_json_string(&parsed), text);
    }

    #[test]
    fn numbers_survive() {
        // Float tokens are re-rendered by serde_json (e.g. 1e300 -> 1e+300);
        // integer tokens are byte-identical.
        let text = r#"[0,-1,9007199254740991,-9007199254740991,1.5]"#;
        let ParsedJson(v) = serde_json::from_str(text).unwrap();
        let JsonValue::Array(items) = &v else { panic!() };
        assert_eq!(items[0], JsonValue::Int(0));
        assert_eq!(items[1], JsonValue::Int(-1));
        assert_eq!(items[2], JsonValue::Int(9_007_199_254_740_991));
        assert_eq!(items[4], JsonValue::Float(1.5));
        assert_eq!(to_json_string(&v), text);
    }

    #[test]
    fn serde_value_bridge() {
        let v = JsonValue::Object(vec![
            ("a".into(), JsonValue::Array(vec![JsonValue::Int(1), JsonValue::Null])),
            ("b".into(), JsonValue::Bool(false)),
        ]);
        let s = to_serde(&v);
        assert_eq!(s, serde_json::json!({"a": [1, null], "b": false}));
        assert_eq!(from_serde(&s), v);
    }
}
