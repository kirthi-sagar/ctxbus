//! Presentation only. Never change the signed hardware report or ranking input.
fn describe(logical: u32, virtualized: bool, physical: Option<u32>) -> String {
    if virtualized {
        return format!("{logical} vCPU{}", if logical == 1 { "" } else { "s" });
    }
    let logical_text = format!(
        "{logical} logical CPU{}",
        if logical == 1 { "" } else { "s" }
    );
    let Some(cores) = physical.filter(|&n| n > 0 && n <= logical) else {
        return logical_text;
    };
    let label = format!("{cores} physical core{}", if cores == 1 { "" } else { "s" });
    if logical == cores {
        label
    } else {
        format!("{label} ({logical_text})")
    }
}

#[cfg(any(target_os = "linux", test))]
fn linux(cpu: &str, hints: &str, logical: u32) -> String {
    let hints = hints.to_ascii_lowercase();
    let virtualized = cpu.split_whitespace().any(|s| s == "hypervisor")
        || [
            "kvm",
            "qemu",
            "virtualbox",
            "virtual machine",
            "vmware",
            "xen",
            "parallels",
            "bochs",
            "google compute engine",
            "docker",
            "kubepods",
            "containerd",
            "libpod",
            "lxc",
            "microsoft-standard-wsl",
        ]
        .iter()
        .any(|m| hints.contains(m));
    let mut cores = std::collections::BTreeSet::new();
    let mut processors = 0;
    for block in cpu.split("\n\n") {
        let field = |key: &str| {
            block
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(k, _)| k.trim() == key)
                .and_then(|(_, v)| v.trim().parse::<u32>().ok())
        };
        if field("processor").is_none() {
            continue;
        }
        let (Some(socket), Some(core)) = (field("physical id"), field("core id")) else {
            return describe(logical, virtualized, None);
        };
        cores.insert((socket, core));
        processors += 1;
    }
    // A partial affinity mask can hide siblings. Do not assign host totals to it.
    describe(
        logical,
        virtualized,
        (processors == logical).then_some(cores.len() as u32),
    )
}

#[cfg(target_os = "linux")]
pub fn report(logical: u32) -> String {
    use std::{fs, path::Path};
    if [
        "/.dockerenv",
        "/run/.containerenv",
        "/run/systemd/container",
        "/sys/hypervisor/type",
    ]
    .iter()
    .any(|p| Path::new(p).exists())
    {
        return describe(logical, true, None);
    }
    let hints = [
        "/sys/class/dmi/id/sys_vendor",
        "/sys/class/dmi/id/product_name",
        "/proc/1/cgroup",
        "/proc/sys/kernel/osrelease",
    ]
    .iter()
    .filter_map(|p| fs::read_to_string(p).ok())
    .collect::<Vec<_>>()
    .join("\n");
    linux(
        &fs::read_to_string("/proc/cpuinfo").unwrap_or_default(),
        &hints,
        logical,
    )
}

#[cfg(target_os = "macos")]
pub fn report(logical: u32) -> String {
    let sysctl = |name: &str| -> Option<u32> {
        let out = std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", name])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        std::str::from_utf8(&out.stdout).ok()?.trim().parse().ok()
    };
    let physical = sysctl("hw.physicalcpu").filter(|_| sysctl("hw.logicalcpu") == Some(logical));
    describe(logical, sysctl("kern.hv_vmm_present") == Some(1), physical)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn report(logical: u32) -> String {
    describe(logical, false, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn topology_and_fallback() {
        let cpu =
            "processor: 0\nphysical id: 0\ncore id: 0\n\nprocessor: 1\nphysical id: 0\ncore id: 0";
        assert_eq!(linux(cpu, "", 2), "1 physical core (2 logical CPUs)");
        assert_eq!(
            linux(
                &cpu.replace(
                    "physical id: 0\ncore id: 0\n\n",
                    "physical id: 1\ncore id: 0\n\n"
                ),
                "",
                2
            ),
            "2 physical cores"
        );
        assert_eq!(linux(cpu, "", 1), "1 logical CPU");
        assert_eq!(linux("processor: 0", "", 4), "4 logical CPUs");
        assert_eq!(describe(4, false, Some(8)), "4 logical CPUs");
        assert_eq!(linux(cpu, "VMware", 2), "2 vCPUs");
        assert_eq!(linux("flags: sse hypervisor", "", 4), "4 vCPUs");
        assert_eq!(linux("", "/docker/container", 1), "1 vCPU");
    }
}
