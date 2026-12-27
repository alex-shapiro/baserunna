//! Linux cgroup v2 isolation for out-of-process owner workers.
//!
//! Each worker runs in `<root>/tenants/owner-<id>-<suffix>` with memory and CPU limits.
//! The server runs outside `tenants`, so tenant memory pressure cannot trigger an OOM kill on the
//! server.

use baserunna_util::error::{Error, Result};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[cfg(any(target_os = "linux", test))]
const CGROUP_FS_ROOT: &str = "/sys/fs/cgroup";
#[cfg(target_os = "linux")]
const SELF_CGROUP_PATH: &str = "/proc/self/cgroup";
#[cfg(any(target_os = "linux", test))]
const PROC_MEMINFO_PATH: &str = "/proc/meminfo";
#[cfg(any(target_os = "linux", test))]
const SUBTREE_CONTROLLERS: &str = "+memory +cpu";

const CPU_PERIOD_US: u64 = 100_000;
const CPU_WEIGHT_MIN: u32 = 1;
const CPU_WEIGHT_MAX: u32 = 10_000;

const DEFAULT_MEMORY_MAX_BYTES: u64 = 1024 << 20;
const DEFAULT_CPU_MAX_PCT: u32 = 100;
const DEFAULT_CPU_WEIGHT: u32 = 100;
const DEFAULT_SERVER_RESERVE_BYTES: u64 = 256 << 20;

const KILL_REMOVE_ATTEMPTS: usize = 10;
const KILL_REMOVE_POLL: Duration = Duration::from_millis(5);

/// Resource limits enforced on an owner worker cgroup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CgroupLimits {
    /// Hard memory limit in bytes for `memory.max`. `None` disables the limit.
    pub memory_max_bytes: Option<u64>,
    /// CPU quota percentage for `cpu.max`, where `100` equals a full core. `None` disables the limit.
    pub cpu_max_pct: Option<u32>,
    /// Relative CPU share written to `cpu.weight`, from 1 to 10000.
    pub cpu_weight: u32,
}

impl Default for CgroupLimits {
    fn default() -> CgroupLimits {
        CgroupLimits {
            memory_max_bytes: Some(DEFAULT_MEMORY_MAX_BYTES),
            cpu_max_pct: Some(DEFAULT_CPU_MAX_PCT),
            cpu_weight: DEFAULT_CPU_WEIGHT,
        }
    }
}

/// Configuration for cgroup v2 enforcement on child worker processes.
#[derive(Clone, Debug)]
pub struct CgroupConfig {
    /// Delegated cgroup v2 root directory, or `None` to detect it from `/proc/self/cgroup`.
    pub root: Option<PathBuf>,
    /// Memory reserved outside the `tenants` cgroup for the server process, in bytes.
    pub server_reserve_bytes: u64,
    /// Default limits applied to every owner worker cgroup.
    pub limits: CgroupLimits,
}

impl Default for CgroupConfig {
    fn default() -> CgroupConfig {
        CgroupConfig { root: None, server_reserve_bytes: DEFAULT_SERVER_RESERVE_BYTES, limits: CgroupLimits::default() }
    }
}

/// Manages the `tenants` cgroup subtree for a node's child worker processes.
pub(crate) struct CgroupManager {
    tenants_dir: PathBuf,
    default_limits: CgroupLimits,
}

/// Handle to an owner worker's cgroup directory.
pub(crate) struct OwnerCgroup {
    dir: PathBuf,
}

impl CgroupManager {
    /// Initializes cgroup v2 enforcement if available.
    ///
    /// If `cfg.root` is set and setup fails, returns an error.
    /// If `cfg.root` is `None` and setup fails, logs a warning and returns `Ok(None)`.
    pub(crate) fn init(cfg: &CgroupConfig) -> Result<Option<CgroupManager>> {
        #[cfg(not(target_os = "linux"))]
        {
            if cfg.root.is_some() {
                return Err(Error::invalid("BASERUNNA_CGROUP_ROOT requires Linux cgroup v2"));
            }
            baserunna_util::warn!("cgroup v2 requires Linux; running worker processes without cgroup limits");
            return Ok(None);
        }
        #[cfg(target_os = "linux")]
        {
            let explicit = cfg.root.is_some();
            let root = match &cfg.root {
                Some(p) => p.clone(),
                None => match detect_self_cgroup_dir() {
                    Ok(p) => p,
                    Err(msg) => {
                        baserunna_util::warn!("cgroup v2 unavailable: {msg}; running worker processes without limits");
                        return Ok(None);
                    }
                },
            };
            match CgroupManager::setup_tree(&root, cfg.server_reserve_bytes, cfg.limits, true) {
                Ok(mgr) => {
                    baserunna_util::info!("cgroup v2 active at {}", mgr.tenants_dir.display());
                    Ok(Some(mgr))
                }
                Err(e) if !explicit => {
                    baserunna_util::warn!(
                        "cgroup v2 unavailable at {}: {e}; running worker processes without limits",
                        root.display()
                    );
                    Ok(None)
                }
                Err(e) => Err(e),
            }
        }
    }

    #[cfg(any(target_os = "linux", test))]
    fn setup_tree(
        root: &Path,
        server_reserve_bytes: u64,
        default_limits: CgroupLimits,
        move_self: bool,
    ) -> Result<CgroupManager> {
        let controllers = std::fs::read_to_string(root.join("cgroup.controllers"))
            .map_err(|e| Error::internal(format!("read cgroup.controllers in {}: {e}", root.display())))?;
        let has_mem = controllers.split_whitespace().any(|c| c == "memory");
        let has_cpu = controllers.split_whitespace().any(|c| c == "cpu");
        if !has_mem || !has_cpu {
            return Err(Error::internal(format!(
                "cgroup {} is missing required memory or cpu controllers: found {:?}",
                root.display(),
                controllers.trim()
            )));
        }

        // Linux forbids enabling subtree controllers on a cgroup that has live processes.
        // Move this process to `root/server` if `root/cgroup.procs` lists it.
        if move_self {
            let pid = std::process::id().to_string();
            let procs = std::fs::read_to_string(root.join("cgroup.procs")).unwrap_or_default();
            if procs.lines().any(|line| line.trim() == pid) {
                let server_dir = root.join("server");
                std::fs::create_dir_all(&server_dir)
                    .map_err(|e| Error::internal(format!("create {}: {e}", server_dir.display())))?;
                write_cgroup_file(&server_dir.join("cgroup.procs"), &pid)?;
            }
        }

        write_cgroup_file(&root.join("cgroup.subtree_control"), SUBTREE_CONTROLLERS)?;

        let tenants_dir = root.join("tenants");
        std::fs::create_dir_all(&tenants_dir)
            .map_err(|e| Error::internal(format!("create {}: {e}", tenants_dir.display())))?;
        write_cgroup_file(&tenants_dir.join("cgroup.subtree_control"), SUBTREE_CONTROLLERS)?;

        if let Some(total) = available_memory_bytes(root)
            && total > server_reserve_bytes
        {
            write_cgroup_file(&tenants_dir.join("memory.max"), &(total - server_reserve_bytes).to_string())?;
        }

        Ok(CgroupManager { tenants_dir, default_limits })
    }

    /// Creates a cgroup for `owner_id` with the manager's default limits.
    pub(crate) fn create_owner_cgroup(&self, owner_id: &str, suffix: &str) -> Result<OwnerCgroup> {
        let dir = self.tenants_dir.join(format!("owner-{}-{suffix}", sanitize_name(owner_id)));
        std::fs::create_dir_all(&dir).map_err(|e| Error::internal(format!("create {}: {e}", dir.display())))?;
        let cg = OwnerCgroup { dir };
        if let Err(e) = cg.init_limits(&self.default_limits) {
            let _ = std::fs::remove_dir(&cg.dir);
            return Err(e);
        }
        Ok(cg)
    }
}

impl Drop for CgroupManager {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir(&self.tenants_dir);
    }
}

impl OwnerCgroup {
    fn init_limits(&self, limits: &CgroupLimits) -> Result<()> {
        write_cgroup_file(&self.dir.join("memory.oom.group"), "1")?;
        // Disable swap inside worker cgroups so memory limits trigger OOM instead of swap stalls.
        let swap_max = self.dir.join("memory.swap.max");
        if swap_max.exists() {
            let _ = std::fs::write(&swap_max, "0");
        }
        self.apply_limits(limits)
    }

    fn apply_limits(&self, limits: &CgroupLimits) -> Result<()> {
        let mem = limits.memory_max_bytes.map_or_else(|| "max".into(), |b| b.to_string());
        write_cgroup_file(&self.dir.join("memory.max"), &mem)?;
        let cpu = match limits.cpu_max_pct {
            Some(pct) => format!("{} {CPU_PERIOD_US}", (pct as u64).max(1) * (CPU_PERIOD_US / 100)),
            None => format!("max {CPU_PERIOD_US}"),
        };
        write_cgroup_file(&self.dir.join("cpu.max"), &cpu)?;
        let weight = limits.cpu_weight.clamp(CPU_WEIGHT_MIN, CPU_WEIGHT_MAX);
        write_cgroup_file(&self.dir.join("cpu.weight"), &weight.to_string())?;
        Ok(())
    }

    /// Moves process `pid` into this cgroup.
    pub(crate) fn add_pid(&self, pid: u32) -> Result<()> {
        write_cgroup_file(&self.dir.join("cgroup.procs"), &pid.to_string())
    }

    /// Kills remaining processes in this cgroup and removes its directory.
    pub(crate) fn kill_and_remove(&self) {
        let kill_file = self.dir.join("cgroup.kill");
        if kill_file.exists() {
            let _ = std::fs::write(&kill_file, "1");
            for _ in 0..KILL_REMOVE_ATTEMPTS {
                if std::fs::remove_dir(&self.dir).is_ok() {
                    return;
                }
                std::thread::sleep(KILL_REMOVE_POLL);
            }
        }
        let _ = std::fs::remove_dir(&self.dir);
    }

    /// Removes the cgroup directory after the worker process exits.
    pub(crate) fn remove(&self) {
        let _ = std::fs::remove_dir(&self.dir);
    }
}

impl Drop for OwnerCgroup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir(&self.dir);
    }
}

fn write_cgroup_file(path: &Path, value: &str) -> Result<()> {
    std::fs::write(path, value).map_err(|e| Error::internal(format!("write {}: {e}", path.display())))
}

fn sanitize_name(s: &str) -> String {
    let clean: String =
        s.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' }).collect();
    if clean.is_empty() { "owner".into() } else { clean }
}

#[cfg(target_os = "linux")]
fn detect_self_cgroup_dir() -> std::result::Result<PathBuf, String> {
    let text = std::fs::read_to_string(SELF_CGROUP_PATH).map_err(|e| format!("read {SELF_CGROUP_PATH}: {e}"))?;
    for line in text.lines() {
        if let Some(rel) = line.strip_prefix("0::") {
            let rel = rel.trim().trim_start_matches('/');
            let base = Path::new(CGROUP_FS_ROOT);
            let dir = if rel.is_empty() { base.to_path_buf() } else { base.join(rel) };
            // Reuse the parent root if an earlier `Node::start` already moved this process into `<root>/server`.
            if dir.file_name().and_then(|n| n.to_str()) == Some("server")
                && let Some(parent) = dir.parent()
                && parent.join("cgroup.controllers").exists()
            {
                return Ok(parent.to_path_buf());
            }
            return Ok(dir);
        }
    }
    Err(format!("missing cgroup v2 hierarchy entry in {SELF_CGROUP_PATH}"))
}

#[cfg(any(target_os = "linux", test))]
fn available_memory_bytes(root: &Path) -> Option<u64> {
    let mut cap = read_proc_meminfo_bytes();
    let mut dir = Some(root);
    let fs_root = Path::new(CGROUP_FS_ROOT);
    while let Some(d) = dir {
        if let Some(v) = std::fs::read_to_string(d.join("memory.max")).ok().and_then(|s| s.trim().parse::<u64>().ok()) {
            cap = Some(cap.map_or(v, |c| c.min(v)));
        }
        if d == fs_root || !d.starts_with(fs_root) {
            break;
        }
        dir = d.parent();
    }
    cap
}

#[cfg(any(target_os = "linux", test))]
fn read_proc_meminfo_bytes() -> Option<u64> {
    let text = std::fs::read_to_string(PROC_MEMINFO_PATH).ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kib: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return kib.checked_mul(1024);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDir(PathBuf);
    impl TestDir {
        fn new(name: &str) -> TestDir {
            let p = std::env::temp_dir().join(format!("br-cg-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&p);
            std::fs::create_dir_all(&p).unwrap();
            TestDir(p)
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn sets_up_tenants_and_owner_cgroup_limits() {
        let dir = TestDir::new("limits");
        std::fs::write(dir.0.join("cgroup.controllers"), "cpuset cpu io memory pids\n").unwrap();
        std::fs::write(dir.0.join("memory.max"), format!("{}\n", 2u64 << 30)).unwrap();

        let limits = CgroupLimits { memory_max_bytes: Some(256 << 20), cpu_max_pct: Some(50), cpu_weight: 100 };
        let mgr = CgroupManager::setup_tree(&dir.0, 256 << 20, limits, false).unwrap();

        assert_eq!(std::fs::read_to_string(dir.0.join("cgroup.subtree_control")).unwrap(), SUBTREE_CONTROLLERS);
        assert_eq!(std::fs::read_to_string(dir.0.join("tenants/cgroup.subtree_control")).unwrap(), SUBTREE_CONTROLLERS);
        assert_eq!(
            std::fs::read_to_string(dir.0.join("tenants/memory.max")).unwrap(),
            ((2u64 << 30) - (256 << 20)).to_string()
        );

        let owner = mgr.create_owner_cgroup("alice/1", "abc").unwrap();
        assert!(owner.dir.ends_with("tenants/owner-alice_1-abc"));
        assert_eq!(std::fs::read_to_string(owner.dir.join("memory.oom.group")).unwrap(), "1");
        assert_eq!(std::fs::read_to_string(owner.dir.join("memory.max")).unwrap(), (256u64 << 20).to_string());
        assert_eq!(std::fs::read_to_string(owner.dir.join("cpu.max")).unwrap(), "50000 100000");
        assert_eq!(std::fs::read_to_string(owner.dir.join("cpu.weight")).unwrap(), "100");
        assert!(!owner.dir.join("memory.high").exists(), "memory.high must never be set");

        owner.add_pid(4242).unwrap();
        assert_eq!(std::fs::read_to_string(owner.dir.join("cgroup.procs")).unwrap(), "4242");

        owner.apply_limits(&CgroupLimits { memory_max_bytes: None, cpu_max_pct: Some(200), cpu_weight: 250 }).unwrap();
        assert_eq!(std::fs::read_to_string(owner.dir.join("memory.max")).unwrap(), "max");
        assert_eq!(std::fs::read_to_string(owner.dir.join("cpu.max")).unwrap(), "200000 100000");
        assert_eq!(std::fs::read_to_string(owner.dir.join("cpu.weight")).unwrap(), "250");
    }

    #[test]
    fn fails_if_required_controllers_are_missing() {
        let dir = TestDir::new("missing");
        std::fs::write(dir.0.join("cgroup.controllers"), "cpu io\n").unwrap();
        let err = CgroupManager::setup_tree(&dir.0, 256 << 20, CgroupLimits::default(), false).err().unwrap();
        assert!(err.to_string().contains("memory or cpu"), "{err}");
    }
}
