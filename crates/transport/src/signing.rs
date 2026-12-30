//! Offline release signing. Hub identity keys are never enrolled here implicitly.
use ctxbus_core::canonical;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::Deserialize;
use std::collections::BTreeSet;

pub const TRUSTED_RELEASE_KEYS: &[(&str, &str)] = &[(
    "cc251d9424529763",
    "6f788a95f9e44558c7f98ac12b6c36a3982e8d75717393b2d2a90e1cab4ef63a",
)];
const DOMAIN: &str = "ctxbus-release-manifest-v1\n";
type Checked<T> = Result<T, &'static str>;

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(s, "{b:02x}").expect("write to string");
    }
    s
}
fn decode<const N: usize>(s: &str) -> Checked<[u8; N]> {
    if s.len() != 2 * N
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    {
        return Err("invalid lowercase hex length or encoding");
    }
    let mut bytes = [0; N];
    for (i, b) in bytes.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|_| "invalid hex")?;
    }
    Ok(bytes)
}
pub fn public_key(s: &str) -> Checked<[u8; 32]> {
    let bytes = decode(s)?;
    let k = VerifyingKey::from_bytes(&bytes).map_err(|_| "invalid public key")?;
    if k.is_weak() {
        return Err("weak public key");
    }
    Ok(bytes)
}
pub fn key_id(key: &[u8; 32]) -> String {
    canonical::digest(key)[..16].to_owned()
}

pub fn generate_release_key() -> Checked<(String, String)> {
    let mut seed = [0; 32];
    getrandom::fill(&mut seed).map_err(|_| "key generation failed")?;
    let key = SigningKey::from_bytes(&seed);
    Ok((hex(&seed), hex(&key.verifying_key().to_bytes())))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format_version: u64,
    min_schema_version: Option<u32>,
    max_schema_version: Option<u32>,
    tag: String,
    commit_sha: String,
    key_id: String,
    created_at_utc: String,
    assets: Vec<Asset>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Asset {
    name: String,
    sha256: String,
    size_bytes: u64,
}

// The existing time dependency has no parsing feature. Validate the calendar
// and offset explicitly, accepting fractional seconds and numeric offsets.
fn timestamp(s: &str) -> Option<()> {
    if !s.is_ascii() || s.len() < 20 {
        return None;
    }
    let number = |x: &str| {
        x.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| x.parse::<u16>().ok())
            .flatten()
    };
    if &s[4..5] != "-"
        || &s[7..8] != "-"
        || !s[10..11].eq_ignore_ascii_case("T")
        || &s[13..14] != ":"
        || &s[16..17] != ":"
    {
        return None;
    }
    time::Date::from_calendar_date(
        number(&s[..4])?.into(),
        time::Month::try_from(number(&s[5..7])? as u8).ok()?,
        number(&s[8..10])? as u8,
    )
    .ok()?;
    time::Time::from_hms(
        number(&s[11..13])? as u8,
        number(&s[14..16])? as u8,
        number(&s[17..19])? as u8,
    )
    .ok()?;
    let mut zone = &s[19..];
    if let Some(frac) = zone.strip_prefix('.') {
        zone = frac.trim_start_matches(|c: char| c.is_ascii_digit());
        if zone.len() == frac.len() {
            return None;
        }
    }
    if zone.eq_ignore_ascii_case("Z") {
        return Some(());
    }
    (zone.len() == 6
        && zone.starts_with(['+', '-'])
        && &zone[3..4] == ":"
        && number(&zone[1..3])? < 24
        && number(&zone[4..])? < 60)
        .then_some(())
}
fn parse(bytes: &[u8]) -> Checked<(Manifest, Vec<u8>)> {
    let value = canonical::parse(bytes).map_err(|_| "invalid release JSON")?;
    // serde also permits positional struct arrays. The signed schema requires objects.
    if value
        .get("assets")
        .and_then(serde_json::Value::as_array)
        .is_none_or(|assets| assets.iter().any(|a| !a.is_object()))
    {
        return Err("expected manifest and asset objects");
    }
    let json = canonical::json(&value).map_err(|_| "invalid canonical manifest")?;
    let has_range =
        value.get("min_schema_version").is_some() || value.get("max_schema_version").is_some();
    let m: Manifest = serde_json::from_value(value).map_err(|_| "invalid release schema")?;
    match (m.format_version, m.min_schema_version, m.max_schema_version) {
        (1, None, None) if !has_range => {}
        (2, Some(min), Some(max)) if min > 0 && min <= max && max <= i32::MAX as u32 => {}
        _ => return Err("invalid manifest version or schema range"),
    }
    if !m.tag.starts_with('v')
        || !m.tag.as_bytes().get(1).is_some_and(u8::is_ascii_digit)
        || !safe_name(&m.tag)
        || m.assets.is_empty()
    {
        return Err("invalid release version, tag or assets");
    }
    decode::<20>(&m.commit_sha)?;
    decode::<8>(&m.key_id)?;
    timestamp(&m.created_at_utc).ok_or("invalid release timestamp")?;
    let mut names = BTreeSet::new();
    for a in &m.assets {
        if !safe_name(&a.name) || !names.insert(&a.name) {
            return Err("invalid or duplicate asset name");
        }
        decode::<32>(&a.sha256)?;
    }
    Ok((m, format!("{DOMAIN}{json}").into_bytes()))
}
fn safe_name(s: &str) -> bool {
    !s.is_empty()
        && !s.contains("..")
        && s != "."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
/// Use the same calendar and strict schema as the offline signer.
pub fn manifest_bytes(
    tag: &str,
    commit: &str,
    id: &str,
    assets: Vec<serde_json::Value>,
) -> Checked<Vec<u8>> {
    let now = time::OffsetDateTime::from(std::time::SystemTime::now());
    let utc = format!(
        "{}T{:02}:{:02}:{:02}Z",
        now.date(),
        now.hour(),
        now.minute(),
        now.second()
    );
    let value = serde_json::json!({"format_version":1,"tag":tag,"commit_sha":commit,"key_id":id,"created_at_utc":utc,"assets":assets});
    let bytes = canonical::json(&value)
        .map_err(|_| "invalid manifest")?
        .into_bytes();
    parse(&bytes)?;
    Ok(bytes)
}
pub fn sign_manifest(seed: &str, bytes: &[u8]) -> Checked<String> {
    let (m, data) = parse(bytes)?;
    let key = SigningKey::from_bytes(&decode(seed)?);
    if key_id(&key.verifying_key().to_bytes()) != m.key_id {
        return Err("release key ID mismatch");
    }
    Ok(hex(&key.sign(&data).to_bytes()))
}
pub fn verify_signed_manifest(
    bytes: &[u8],
    sig: &[u8],
    expected_tag: &str,
    asset_name: &str,
    archive: &[u8],
    keys: &[(&str, &str)],
) -> Checked<()> {
    verify_manifest_range(bytes, sig, expected_tag, asset_name, archive, keys).map(|_| ())
}

/// Only expose compatibility bounds after validating the signature and asset.
pub fn verify_manifest_range(
    bytes: &[u8],
    sig: &[u8],
    expected_tag: &str,
    asset_name: &str,
    archive: &[u8],
    keys: &[(&str, &str)],
) -> Checked<Option<(u32, u32)>> {
    let (m, data) = parse(bytes)?;
    if m.tag != expected_tag {
        return Err("unexpected release tag");
    }
    let (_, pin) = keys
        .iter()
        .find(|(id, _)| *id == m.key_id)
        .ok_or("unknown release signing key")?;
    let key = public_key(pin)?;
    if key_id(&key) != m.key_id {
        return Err("pinned key ID mismatch");
    }
    let sig = Signature::from_bytes(&decode(
        std::str::from_utf8(sig).map_err(|_| "invalid signature")?,
    )?);
    VerifyingKey::from_bytes(&key)
        .map_err(|_| "invalid signing key")?
        .verify_strict(&data, &sig)
        .map_err(|_| "invalid release signature")?;
    let asset = m
        .assets
        .iter()
        .find(|a| a.name == asset_name)
        .ok_or("missing signed asset")?;
    if asset.size_bytes != archive.len() as u64 || asset.sha256 != canonical::digest(archive) {
        return Err("signed asset size or SHA-256 mismatch");
    }
    Ok(m.min_schema_version.zip(m.max_schema_version))
}

// Use the existing updater's platform selector. Never install from this index
// until verify_signed_manifest authenticates the exact tag, file and bytes.
pub fn manifest_index(bytes: &[u8]) -> Checked<(String, String)> {
    let (m, _) = parse(bytes)?;
    Ok((
        m.tag,
        m.assets
            .iter()
            .map(|a| format!("{}  {}\n", a.sha256, a.name))
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn trusted_release_keys_are_valid_and_unique() {
        let mut ids = BTreeSet::new();
        for &(id, encoded) in TRUSTED_RELEASE_KEYS {
            let bytes = public_key(encoded).expect("invalid or weak release public key");
            assert_eq!(key_id(&bytes), id);
            assert!(ids.insert(id), "duplicate release key ID {id}");
        }
        assert!(!ids.is_empty(), "no trusted release keys enrolled");
    }

    #[test]
    fn rotation_and_signed_asset_constraints() {
        let keys: Vec<_> = (0..3)
            .map(|_| {
                let (seed, pubkey) = generate_release_key().unwrap();
                (seed, key_id(&public_key(&pubkey).unwrap()), pubkey)
            })
            .collect();
        let pins: Vec<_> = keys[..2]
            .iter()
            .map(|(_, id, k)| (id.as_str(), k.as_str()))
            .collect();
        for (n, (seed, id, _)) in keys.iter().enumerate() {
            let mut m = json!({"format_version":1,"tag":"v0.8.0","commit_sha":"a".repeat(40),"key_id":id,"created_at_utc":"2026-01-02T03:04:05.001Z","assets":[{"name":"a.zip","size_bytes":3,"sha256":canonical::digest("abc")}]});
            let data = canonical::json(&m).unwrap();
            let sig = sign_manifest(seed, data.as_bytes()).unwrap();
            let check = |bytes: &str, tag: &str, archive: &[u8], sig: &str| {
                verify_signed_manifest(
                    bytes.as_bytes(),
                    sig.as_bytes(),
                    tag,
                    "a.zip",
                    archive,
                    &pins,
                )
            };
            assert_eq!(check(&data, "v0.8.0", b"abc", &sig).is_ok(), n < 2);
            if n != 0 {
                continue;
            }
            assert!(check(&data, "v0.8.1", b"abc", &sig).is_err());
            assert!(check(&data, "v0.8.0", b"abd", &sig).is_err());
            assert!(check(&data.replace("2026", "2025"), "v0.8.0", b"abc", &sig).is_err());
            assert!(
                verify_signed_manifest(
                    data.as_bytes(),
                    sig.as_bytes(),
                    "v0.8.0",
                    "a.zip",
                    b"abc",
                    &[(id, &keys[1].2)]
                )
                .is_err()
            );
            assert!(sign_manifest(&keys[1].0, data.as_bytes()).is_err());
            m["assets"][0]["size_bytes"] = json!(4);
            let wrong = m.to_string();
            assert!(
                check(
                    &wrong,
                    "v0.8.0",
                    b"abc",
                    &sign_manifest(seed, wrong.as_bytes()).unwrap()
                )
                .is_err()
            );
            for malformed in [
                data.replace("a.zip", "../a.zip"),
                data.replace("01-02", "02-30"),
                data.replacen('{', "{\"extra\":1,", 1),
                data.replacen('{', "{\"tag\":\"v0.8.0\",", 1),
            ] {
                assert!(sign_manifest(seed, malformed.as_bytes()).is_err());
            }
            let asset = m["assets"][0].clone();
            m["assets"] = json!([asset, asset]);
            assert!(sign_manifest(seed, m.to_string().as_bytes()).is_err());
        }
    }
}
