//! Public release downloads use platform trust, separate from the private hub CA.
use std::time::Duration;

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
