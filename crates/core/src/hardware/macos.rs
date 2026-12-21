use super::{DiskTier, disk_kind};
use std::{path::Path, process::Command};
pub(super) fn probe(path: &Path) -> DiskTier {
    let Some(path) = path.ancestors().find_map(|p| p.canonicalize().ok()) else {
        return DiskTier::Unknown;
    };
    let disks = sysinfo::Disks::new_with_refreshed_list();
    let Some(mount) = disks
        .list()
        .iter()
        .map(|d| d.mount_point())
        .filter(|m| path.starts_with(m))
        .max_by_key(|m| m.components().count())
    else {
        return DiskTier::Unknown;
    };
    if let Ok(result) = Command::new("/usr/sbin/diskutil")
        .arg("info")
        .arg(mount)
        .output()
        && result.status.success()
        && String::from_utf8_lossy(&result.stdout)
            .lines()
            .any(|s| s.contains("Protocol:") && (s.contains("NVMe") || s.contains("NVMExpress")))
    {
        return DiskTier::Nvme;
    }
    disk_kind(&path)
}
