use super::{DiskTier, classify_disk};
use std::{fs, os::unix::fs::MetadataExt, path::Path};
pub(super) fn probe(path: &Path) -> DiskTier {
    let Some(meta) = path.ancestors().find_map(|p| fs::metadata(p).ok()) else {
        return DiskTier::Unknown;
    };
    let dev = meta.dev();
    let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & 0xfffff000);
    let minor = (dev & 255) | ((dev >> 12) & 0xffffff00);
    inspect(Path::new(&format!("/sys/dev/block/{major}:{minor}")), 0)
}
fn inspect(path: &Path, depth: u8) -> DiskTier {
    if depth > 8 {
        return DiskTier::Unknown;
    }
    let Ok(mut p) = path.canonicalize() else {
        return DiskTier::Unknown;
    };
    if p.join("partition").exists() {
        p.pop();
    }
    if let Ok(entries) = fs::read_dir(p.join("slaves")) {
        let mut tiers = entries.flatten().map(|e| inspect(&e.path(), depth + 1));
        if let Some(first) = tiers.next() {
            return if tiers.all(|t| t == first) {
                first
            } else {
                DiskTier::Unknown
            };
        }
    }
    let name = p.file_name().unwrap_or_default().to_string_lossy();
    let model = fs::read_to_string(p.join("device/model")).unwrap_or_default();
    let rot = fs::read_to_string(p.join("queue/rotational"))
        .ok()
        .and_then(|v| match v.trim() {
            "0" => Some(false),
            "1" => Some(true),
            _ => None,
        });
    classify_disk(&name, &model, rot, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resolves_partitions_and_mixed_device_mapper_backing() {
        let dir = tempfile::tempdir().unwrap();
        let partition = dir.path().join("nvme0n1/nvme0n1p2");
        fs::create_dir_all(&partition).unwrap();
        fs::write(partition.join("partition"), "2\n").unwrap();
        assert_eq!(inspect(&partition, 0), DiskTier::Nvme);
        let slaves = dir.path().join("dm-0/slaves");
        fs::create_dir_all(slaves.join("sda/queue")).unwrap();
        fs::write(slaves.join("sda/queue/rotational"), "1\n").unwrap();
        assert_eq!(inspect(slaves.parent().unwrap(), 0), DiskTier::Hdd);
        std::os::unix::fs::symlink(&partition, slaves.join("nvme0n1p2")).unwrap();
        assert_eq!(inspect(slaves.parent().unwrap(), 0), DiskTier::Unknown);
    }
}
