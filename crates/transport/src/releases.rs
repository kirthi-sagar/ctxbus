//! Public release downloads use platform trust, separate from the private hub CA.
pub use crate::signing::*;
use std::{error::Error, time::Duration};
type Download = Result<Vec<u8>, Box<dyn Error>>;

/// Keep the v1 builder and wire format unchanged unless both bounds are supplied.
pub fn manifest_with_schema(
    tag: &str,
    commit: &str,
    id: &str,
    assets: Vec<serde_json::Value>,
    range: Option<(u32, u32)>,
) -> Result<Vec<u8>, &'static str> {
    use ctxbus_core::canonical;
    let bytes = manifest_bytes(tag, commit, id, assets)?;
    let Some((min, max)) = range else {
        return Ok(bytes);
    };
    let mut doc = canonical::parse(&bytes).map_err(|_| "invalid manifest")?;
    doc["format_version"] = 2.into();
    doc["min_schema_version"] = min.into();
    doc["max_schema_version"] = max.into();
    let bytes = canonical::json(&doc)
        .map_err(|_| "invalid manifest")?
        .into_bytes();
    manifest_index(&bytes)?;
    Ok(bytes)
}

fn describe(err: &dyn Error) -> String {
    let mut message = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}
fn transient(err: &(dyn Error + 'static)) -> bool {
    err.downcast_ref::<reqwest::Error>().is_some_and(|e| {
        e.is_connect() || e.is_timeout() || e.is_body() || e.is_decode() && e.status().is_none()
    }) || err.downcast_ref::<std::io::Error>().is_some_and(|e| {
        matches!(
            e.kind(),
            std::io::ErrorKind::Interrupted
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::UnexpectedEof
        )
    })
}
async fn retry(mut attempt: impl AsyncFnMut() -> Download) -> Download {
    for delay in [200, 400] {
        match attempt().await {
            Err(e) if transient(e.as_ref()) => {
                tokio::time::sleep(Duration::from_millis(delay)).await
            }
            other => return other.map_err(|e| describe(e.as_ref()).into()),
        }
    }
    attempt().await.map_err(|e| describe(e.as_ref()).into())
}

pub async fn download(path: &str, limit: usize) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let _ = (*crate::identity::ring_provider())
        .clone()
        .install_default();
    let client = reqwest::Client::builder()
        .https_only(true)
        .user_agent(concat!("ctxbus/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120))
        .build()?;
    retry(async || fetch(&client, path, limit).await).await
}
async fn fetch(client: &reqwest::Client, path: &str, limit: usize) -> Download {
    let mut response = client
        .get(format!(
            "https://github.com/kirthi-sagar/ctxbus/releases/{path}"
        ))
        .send()
        .await?
        .error_for_status()?;
    if response.status() != reqwest::StatusCode::OK {
        return Err("unexpected release response".into());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > limit - bytes.len() {
            return Err("release download exceeds size limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn transient_retries_are_bounded() {
        let mut n = 0;
        let data = retry(async || {
            n += 1;
            if n < 3 {
                Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into())
            } else {
                Ok(vec![42])
            }
        })
        .await
        .unwrap();
        assert_eq!(data, [42]);
        n = 0;
        assert!(
            retry(async || {
                n += 1;
                Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into())
            })
            .await
            .is_err()
        );
        assert_eq!(n, 3);
    }
    #[tokio::test]
    async fn permanent_failure_includes_source() {
        let mut n = 0;
        let e = retry(async || {
            n += 1;
            Err(crate::Failure::Io(std::io::Error::other("root cause")).into())
        })
        .await
        .unwrap_err();
        assert_eq!(n, 1);
        assert!(e.to_string().ends_with(": root cause"));
    }
}
