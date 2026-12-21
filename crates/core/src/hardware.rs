use crate::{Error, Result, canonical::digest};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs,
    path::PathBuf,
    sync::{LazyLock, Mutex},
    thread,
    time::{Duration, Instant},
};
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(windows)]
mod windows;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum DiskTier {
    Unknown = 0,
    Hdd = 1,
    Ssd = 2,
    Nvme = 3,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiskProbeSource {
    Override,
    Platform,
    Unknown,
}
#[derive(Clone, Debug)]
pub struct ProbeConfig {
    pub database_path: PathBuf,
    pub disk_override: Option<DiskTier>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HardwareProfile {
    pub vcpus: u32,
    pub cpu_model: String,
    pub cpu_arch: String,
    pub cpu_score: u64,
    pub cpu_bench_verified: bool,
    pub ram_total_mb: u64,
    pub disk_tier: DiskTier,
    pub disk_probe_source: DiskProbeSource,
}
pub fn process_rss_kib(pid: u32) -> Option<u64> {
    use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
    let mut system = System::new();
    let pid = Pid::from_u32(pid);
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    system.process(pid).map(|p| p.memory() / 1024)
}
pub const BENCH_VERSION: u16 = 1;
pub const SCORE_CEILING: u64 = 100_000_000;
pub fn classify_disk(
    name: &str,
    model: &str,
    rotational: Option<bool>,
    override_tier: Option<DiskTier>,
) -> DiskTier {
    if let Some(t) = override_tier {
        return t;
    }
    let m = model.to_ascii_lowercase();
    let nvme = name.starts_with("nvme") || m.contains("nvme");
    let virtualized = name.starts_with("vd")
        || name.starts_with("xvd")
        || ["virtual", "virtio", "qemu", "cloud", "elastic block"]
            .iter()
            .any(|v| m.contains(v));
    if virtualized || rotational == Some(true) && (nvme || m.contains("ssd")) {
        return DiskTier::Unknown;
    }
    if nvme {
        return DiskTier::Nvme;
    }
    match rotational {
        Some(false) => DiskTier::Ssd,
        Some(true) => DiskTier::Hdd,
        None if m.contains("ssd") => DiskTier::Ssd,
        None => DiskTier::Unknown,
    }
}
#[derive(Debug, Clone, Copy)]
pub struct HealthSample {
    pub ram_avail_mb: u64,
    pub load_pct: f32,
}
/// CPU usage is a delta. Collect the first sample on a later heartbeat
/// instead of blocking peer registration for the OS sampling interval.
pub struct HealthSampler {
    system: sysinfo::System,
    last: Instant,
}
impl Default for HealthSampler {
    fn default() -> Self {
        let mut system = sysinfo::System::new();
        system.refresh_cpu_usage();
        Self {
            system,
            last: Instant::now(),
        }
    }
}
impl HealthSampler {
    pub fn sample(&mut self) -> Option<HealthSample> {
        if self.last.elapsed() < sysinfo::MINIMUM_CPU_UPDATE_INTERVAL {
            return None;
        }
        self.system.refresh_cpu_usage();
        self.system.refresh_memory();
        self.last = Instant::now();
        Some(HealthSample {
            ram_avail_mb: self.system.available_memory() / 1_048_576,
            load_pct: self.system.global_cpu_usage(),
        })
    }
}
impl HardwareProfile {
    pub fn detect(config: &ProbeConfig) -> Result<Self> {
        let mut sys = sysinfo::System::new();
        sys.refresh_memory();
        sys.refresh_cpu_all();
        let cpu_model = sys
            .cpus()
            .first()
            .map_or_else(|| "unknown".into(), |cpu| cpu.brand().trim().to_owned());
        #[cfg(target_os = "linux")]
        let probed = linux::probe(&config.database_path);
        #[cfg(target_os = "macos")]
        let probed = macos::probe(&config.database_path);
        #[cfg(windows)]
        let probed = windows::probe(&config.database_path);
        #[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
        let probed = DiskTier::Unknown;
        let disk_tier = config.disk_override.unwrap_or(probed);
        Ok(Self {
            vcpus: thread::available_parallelism()?.get() as u32,
            cpu_model,
            cpu_arch: std::env::consts::ARCH.into(),
            cpu_score: 0,
            cpu_bench_verified: false,
            ram_total_mb: sys.total_memory() / 1_048_576,
            disk_tier,
            disk_probe_source: if config.disk_override.is_some() {
                DiskProbeSource::Override
            } else if probed == DiskTier::Unknown {
                DiskProbeSource::Unknown
            } else {
                DiskProbeSource::Platform
            },
        })
    }
    pub fn cache_key(&self) -> String {
        digest(format!(
            "{}\0{}\0{}",
            self.cpu_arch,
            self.cpu_model.trim().to_ascii_lowercase(),
            BENCH_VERSION
        ))
    }
    pub fn effective_score(&self) -> u64 {
        if self.cpu_bench_verified && self.cpu_score <= SCORE_CEILING {
            self.cpu_score
        } else {
            0
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CpuBenchmark {
    pub bench_version: u16,
    pub cache_key: String,
    pub score: u64,
    pub elapsed_us: u64,
    pub workload_checksum: String,
    pub batches: u64,
}
fn workload() -> [u8; 32] {
    let mut x = 0x9e3779b97f4a7c15u64;
    let mut bytes = [0u8; 4096];
    for chunk in bytes.as_chunks_mut::<8>().0 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
        x = if x & 4 == 0 {
            x.rotate_left(13)
        } else {
            x.rotate_right(19)
        };
        chunk.copy_from_slice(&x.to_le_bytes());
    }
    Sha256::digest(bytes).into()
}
impl CpuBenchmark {
    pub fn run(cache_key: String) -> Self {
        let start = Instant::now();
        let mut batches = 0u64;
        let mut result = [0; 32];
        while batches < 10_000_000 && start.elapsed() < Duration::from_millis(250) {
            result = std::hint::black_box(workload());
            batches += 1;
        }
        let elapsed_us = (start.elapsed().as_micros() as u64).max(1);
        Self {
            cache_key,
            bench_version: BENCH_VERSION,
            score: batches * 1_000_000 / elapsed_us,
            elapsed_us,
            workload_checksum: digest(result),
            batches,
        }
    }
    pub fn valid(&self, key: &str) -> bool {
        self.cache_key == key
            && self.bench_version == BENCH_VERSION
            && (200_000..=1_000_000).contains(&self.elapsed_us)
            && (1..=10_000_000).contains(&self.batches)
            && (1..=SCORE_CEILING).contains(&self.score)
            && self.score == self.batches * 1_000_000 / self.elapsed_us
            && self.workload_checksum == digest(workload())
    }
}
#[derive(Clone, Debug)]
pub struct BenchmarkCache(pub PathBuf);
pub enum BenchmarkStatus {
    Cached(CpuBenchmark),
    Running,
    Started(thread::JoinHandle<Result<CpuBenchmark>>),
}
static RUNNING: LazyLock<Mutex<BTreeSet<PathBuf>>> = LazyLock::new(Mutex::default);
impl BenchmarkCache {
    fn path(&self, key: &str) -> Result<PathBuf> {
        if key.len() != 64 || !key.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(Error::Invalid("cache key"));
        }
        Ok(self.0.join(format!("{key}.json")))
    }
    pub fn load(&self, key: &str) -> Result<Option<CpuBenchmark>> {
        let bytes = match fs::read(self.path(key)?) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(serde_json::from_slice::<CpuBenchmark>(&bytes)
            .ok()
            .filter(|b| b.valid(key)))
    }
    pub fn start_once(&self, key: String) -> Result<BenchmarkStatus> {
        let path = self.path(&key)?;
        let mut running = RUNNING.lock().map_err(|_| Error::Busy)?;
        if let Some(b) = self.load(&key)? {
            return Ok(BenchmarkStatus::Cached(b));
        }
        if !running.insert(path.clone()) {
            return Ok(BenchmarkStatus::Running);
        }
        let cache = self.clone();
        let job = thread::spawn(move || {
            let result = (|| {
                fs::create_dir_all(&cache.0)?;
                let bench = CpuBenchmark::run(key.clone());
                if !bench.valid(&key) {
                    return Err(Error::Invalid("benchmark measurement"));
                }
                let tmp = path.with_extension(format!("{}.tmp", std::process::id()));
                fs::write(&tmp, serde_json::to_vec(&bench)?)?;
                fs::rename(tmp, &path)?;
                Ok(bench)
            })();
            RUNNING.lock().map_err(|_| Error::Busy)?.remove(&path);
            result
        });
        Ok(BenchmarkStatus::Started(job))
    }
}
/// Compare canonical database paths with the deepest matching volume.
/// On Windows canonicalize() produces a verbatim path, while sysinfo
/// normally reports drive roots in ordinary DOS syntax.
pub(crate) fn containing_disk<'a>(
    disks: &'a sysinfo::Disks,
    canonical_path: &std::path::Path,
) -> Option<&'a sysinfo::Disk> {
    disks
        .list()
        .iter()
        .filter_map(|disk| {
            let mount = disk.mount_point();
            #[cfg(windows)]
            let canonical_mount = mount.canonicalize().ok()?;
            #[cfg(windows)]
            let mount = canonical_mount.as_path();
            canonical_path
                .starts_with(mount)
                .then(|| (mount.components().count(), disk))
        })
        .max_by_key(|(depth, _)| *depth)
        .map(|(_, disk)| disk)
}

#[cfg(any(windows, target_os = "macos"))]
fn disk_kind(path: &std::path::Path) -> DiskTier {
    let Some(real) = path.ancestors().find_map(|p| p.canonicalize().ok()) else {
        return DiskTier::Unknown;
    };
    let disks = sysinfo::Disks::new_with_refreshed_list();
    let Some(disk) = containing_disk(&disks, &real) else {
        return DiskTier::Unknown;
    };
    let rotation = match disk.kind() {
        sysinfo::DiskKind::HDD => Some(true),
        sysinfo::DiskKind::SSD => Some(false),
        _ => None,
    };
    classify_disk("", &disk.name().to_string_lossy(), rotation, None)
}
