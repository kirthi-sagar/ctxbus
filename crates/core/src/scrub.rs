use crate::{Error, Result, canonical::digest};
use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;
static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?s:-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\z))",
        r"|(?i:bearer)[ \t]+[A-Za-z0-9_~./+=-]+",
        r"|(?-u:\b)(?:sk-|ghp_|xoxb-)[A-Za-z0-9_./+=-]+",
        r"|[A-Za-z0-9_+/=-]{32,}"
    ))
    .expect("constant token regex")
});
static FIELD: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)(?:api[_-]?key|password|access[_-]?token|(?:lease[_-]?token|page[_-]?receipt|token[_-]?hash)["']?|secret|authorization)[ \t]*[:=][ \t]*["']?([^\s"',;}\]]+)"#).expect("constant field regex")
});

fn credential(s: &str) -> bool {
    if s.starts_with("-----BEGIN")
        || s.starts_with("sk-")
        || s.starts_with("ghp_")
        || s.starts_with("xoxb-")
        || s.to_ascii_lowercase().starts_with("bearer")
    {
        return true;
    }
    if matches!(s.len(), 40 | 64) && s.bytes().all(|c| c.is_ascii_hexdigit())
        || uuid::Uuid::try_parse(s).is_ok()
    {
        return false;
    }
    let mut count = [0usize; 256];
    for b in s.bytes() {
        count[b as usize] += 1
    }
    let entropy: f64 = count
        .into_iter()
        .filter(|n| *n > 0)
        .map(|n| {
            let p = n as f64 / s.len() as f64;
            -p * p.log2()
        })
        .sum();
    entropy >= 4.3
}
fn marker(s: &str) -> String {
    format!("[REDACTED:{}]", &digest(s)[..12])
}
#[derive(Debug, Default, Clone, Copy)]
pub struct SecretScrubber;
impl SecretScrubber {
    pub fn scrub_text(&self, input: &str) -> String {
        let pass = TOKEN.replace_all(input, |c: &regex::Captures<'_>| {
            if credential(&c[0]) {
                marker(&c[0])
            } else {
                c[0].to_string()
            }
        });
        FIELD
            .replace_all(&pass, |c: &regex::Captures<'_>| {
                if c[1].starts_with("[REDACTED:") {
                    c[0].to_string()
                } else {
                    format!("{}{}", &c[0][..c[0].len() - c[1].len()], marker(&c[1]))
                }
            })
            .into_owned()
    }
    pub fn scrub_json(&self, value: &Value) -> Result<Value> {
        Ok(match value {
            Value::String(s) => Value::String(self.scrub_text(s)),
            Value::Array(a) => Value::Array(
                a.iter()
                    .map(|v| self.scrub_json(v))
                    .collect::<Result<_>>()?,
            ),
            Value::Object(o) => {
                let mut out = serde_json::Map::new();
                for (k, v) in o {
                    let secret = matches!(
                        k.to_ascii_lowercase().as_str(),
                        "password"
                            | "secret"
                            | "token"
                            | "authorization"
                            | "api_key"
                            | "apikey"
                            | "api-key"
                            | "accesstoken"
                            | "access-token"
                            | "privatekey"
                            | "access_token"
                            | "page_receipt"
                            | "pagereceipt"
                            | "page-receipt"
                            | "token_hash"
                            | "tokenhash"
                            | "token-hash"
                            | "lease_token"
                            | "leasetoken"
                            | "lease-token"
                            | "private_key"
                    );
                    let val = if secret
                        && !v.as_str().is_some_and(|s| {
                            s.starts_with("[REDACTED:") && s.len() == 23 && s.ends_with(']')
                        }) {
                        Value::String(marker(&v.to_string()))
                    } else {
                        self.scrub_json(v)?
                    };
                    if out.insert(self.scrub_text(k), val).is_some() {
                        return Err(Error::Invalid("redacted keys collide"));
                    }
                }
                Value::Object(out)
            }
            _ => value.clone(),
        })
    }
    pub fn safe_identifier(&self, s: &str) -> Result<()> {
        if s.contains('\0') || s != self.scrub_text(s) {
            return Err(Error::Invalid("unsafe metadata"));
        }
        Ok(())
    }
}
