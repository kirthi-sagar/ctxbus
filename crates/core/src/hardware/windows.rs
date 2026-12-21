use super::{DiskTier, disk_kind};
use std::{path::Path, process::Command};
pub(super) fn probe(path: &Path) -> DiskTier {
    // Path is never interpolated into a command. sysinfo supplies the seek-penalty fallback.
    if let Some(std::path::Component::Prefix(prefix)) = path.components().next()
        && let std::path::Prefix::Disk(letter) = prefix.kind()
        && let Ok(result) = Command::new("powershell.exe")
            .args([
                "-NonInteractive",
                "-NoProfile",
                "-Command",
                "(Get-Partition -DriveLetter $env:CTXBUS_DISK | Get-Disk).BusType",
            ])
            .env("CTXBUS_DISK", char::from(letter).to_string())
            .output()
        && result.status.success()
        && String::from_utf8_lossy(&result.stdout)
            .trim()
            .eq_ignore_ascii_case("nvme")
    {
        return DiskTier::Nvme;
    }
    disk_kind(path)
}
