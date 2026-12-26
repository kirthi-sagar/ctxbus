//! Stable v2 wire and audit encodings. Never hash a SQLite row's physical layout.
use crate::{Error, Result};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

pub fn digest(bytes: impl AsRef<[u8]>) -> String {
    hex(&Sha256::digest(bytes.as_ref()))
}
pub(crate) fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 15)]));
    }
    out
}
pub const GENESIS: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn validate(v: &Value) -> Result<()> {
    match v {
        Value::Array(a) => {
            for item in a {
                validate(item)?
            }
        }
        Value::Object(o) => {
            for item in o.values() {
                validate(item)?
            }
        }
        Value::Number(n)
            if n.as_f64()
                .is_none_or(|x| !x.is_finite() || x.abs() > 9007199254740991.) =>
        {
            return Err(Error::Invalid("JSON number, use a decimal string"));
        }
        _ => {}
    }
    Ok(())
}
pub fn json<T: Serialize>(v: &T) -> Result<String> {
    let value = serde_json::to_value(v)?;
    validate(&value)?;
    Ok(serde_json_canonicalizer::to_string(&value)?)
}
/// Parse untrusted wire bytes before converting them to a typed envelope.
/// Deserializing straight to Value would discard duplicate map entries.
pub fn parse(input: &[u8]) -> Result<Value> {
    parse_with_limit(input, 1024 * 1024)
}
/// Use a larger bound only after verifying a fragmented response.
pub fn parse_with_limit(input: &[u8], limit: usize) -> Result<Value> {
    use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
    struct Unique(Value);
    impl<'de> Deserialize<'de> for Unique {
        fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Unique;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("JSON")
                }
                fn visit_unit<E>(self) -> std::result::Result<Unique, E> {
                    Ok(Unique(Value::Null))
                }
                fn visit_str<E>(self, x: &str) -> std::result::Result<Unique, E> {
                    Ok(Unique(x.into()))
                }
                fn visit_i64<E>(self, x: i64) -> std::result::Result<Unique, E> {
                    Ok(Unique(x.into()))
                }
                fn visit_u64<E>(self, x: u64) -> std::result::Result<Unique, E> {
                    Ok(Unique(x.into()))
                }
                fn visit_f64<E>(self, x: f64) -> std::result::Result<Unique, E> {
                    Ok(Unique(x.into()))
                }
                fn visit_bool<E>(self, x: bool) -> std::result::Result<Unique, E> {
                    Ok(Unique(x.into()))
                }
                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> std::result::Result<Unique, A::Error> {
                    let mut out = serde_json::Map::new();
                    while let Some(k) = map.next_key::<String>()? {
                        if out.insert(k, map.next_value::<Unique>()?.0).is_some() {
                            return Err(de::Error::custom("duplicate JSON key"));
                        }
                    }
                    Ok(Unique(Value::Object(out)))
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<Unique, A::Error> {
                    let mut out = Vec::new();
                    while let Some(item) = seq.next_element::<Unique>()? {
                        out.push(item.0)
                    }
                    Ok(Unique(Value::Array(out)))
                }
            }
            d.deserialize_any(V)
        }
    }
    if input.len() > limit {
        return Err(Error::Invalid("frame size"));
    }
    let Unique(v) = serde_json::from_slice(input)?;
    validate(&v)?;
    Ok(v)
}
pub fn event_hash(prev: &str, seq: u64, epoch: u64, fields: [&str; 6]) -> Result<String> {
    let [ws, room, peer, kind, key, payload] = fields;
    if fields.iter().any(|s| s.contains('\0')) {
        return Err(Error::Invalid("NUL in hash input"));
    }
    Ok(digest(format!(
        "{prev}\0{seq}\0{epoch}\0{ws}\0{room}\0{peer}\0{kind}\0{key}\0{payload}"
    )))
}
