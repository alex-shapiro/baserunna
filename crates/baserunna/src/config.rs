//! Server, node, worker, rate-limit, and cgroup configuration.

use crate::meta::SignupPolicy;
pub use baserunna_storage::engine::EngineConfig;
use baserunna_storage::events::exec::Limits as QueryLimits;
use baserunna_storage::txns::TxnLimits;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

const MIB: u64 = 1024 * 1024;
const DEFAULT_LISTEN: &str = "0.0.0.0:8080";
const DEFAULT_PORT: &str = "8080";
const DEFAULT_STORE_URL: &str = "fs:./data";
const DEFAULT_DISK_CACHE_MB: u64 = 10_240;
const DEFAULT_MAIL_FROM: &str = "Baserunna <noreply@localhost>";
const DEFAULT_WORKER_THREADS: usize = 1;
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(20);
const DEFAULT_MEMORY_MAX_BYTES: u64 = 1024 << 20;
const DEFAULT_CPU_MAX_PCT: u32 = 100;
const DEFAULT_CPU_WEIGHT: u32 = 100;
const DEFAULT_SERVER_RESERVE_BYTES: u64 = 256 << 20;

const ENV_CLUSTER_SECRET: &str = "BASERUNNA_CLUSTER_SECRET";
const ENV_ADMIN_EMAIL: &str = "BASERUNNA_ADMIN_EMAIL";
const ENV_ADMIN_PASSWORD: &str = "BASERUNNA_ADMIN_PASSWORD";
const ENV_GOOGLE_CLIENT_ID: &str = "BASERUNNA_GOOGLE_CLIENT_ID";
const ENV_GOOGLE_CLIENT_SECRET: &str = "BASERUNNA_GOOGLE_CLIENT_SECRET";
const ENV_MAIL_WEBHOOK_URL: &str = "BASERUNNA_MAIL_WEBHOOK_URL";
const ENV_MAIL_WEBHOOK_TOKEN: &str = "BASERUNNA_MAIL_WEBHOOK_TOKEN";

/// Server secret environment variables stripped before spawning a child worker process.
pub(crate) const REDACTED_WORKER_ENV: &[&str] = &[
    ENV_CLUSTER_SECRET,
    ENV_ADMIN_EMAIL,
    ENV_ADMIN_PASSWORD,
    ENV_GOOGLE_CLIENT_ID,
    ENV_GOOGLE_CLIENT_SECRET,
    ENV_MAIL_WEBHOOK_URL,
    ENV_MAIL_WEBHOOK_TOKEN,
];

/// A sustained rate with a burst allowance.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rate {
    pub per_sec: f64,
    pub burst: f64,
}

impl Rate {
    /// Disables rate limiting.
    pub const OFF: Rate = Rate { per_sec: f64::INFINITY, burst: f64::INFINITY };

    /// Sustained rate of `n` requests per second with a burst capacity of `2n` (minimum 1.0).
    /// Zero or negative disables the limit.
    pub fn per_sec(n: f64) -> Rate {
        if n <= 0.0 { Rate::OFF } else { Rate { per_sec: n, burst: (2.0 * n).max(1.0) } }
    }

    /// Sustained rate of `n` requests per hour with custom `burst` capacity.
    pub fn per_hour(n: f64, burst: f64) -> Rate {
        if n <= 0.0 { Rate::OFF } else { Rate { per_sec: n / 3600.0, burst: burst.max(1.0) } }
    }

    pub(crate) fn is_unlimited(&self) -> bool {
        self.per_sec.is_infinite()
    }
}

/// Request rate limits and authentication failure backoff settings.
#[derive(Clone, Debug)]
pub struct LimitConfig {
    /// Maximum request rate per user across all credentials.
    pub user: Rate,
    /// Default request rate per API key.
    pub api_key: Rate,
    /// Authentication request rate per client IP.
    pub auth_per_client: Rate,
    /// Account creation rate per client IP.
    pub signup_per_client: Rate,
    /// Outbound email rate per recipient address.
    pub mail_per_account: Rate,
    /// Failed authentication attempts allowed per account before backoff begins.
    pub account_free_failures: u32,
    /// Failed authentication attempts allowed per client IP before backoff begins.
    pub client_free_failures: u32,
    /// Initial backoff duration after exceeding the free failure threshold.
    pub failure_backoff_ms: u64,
    /// Maximum backoff duration between failed authentication attempts.
    pub failure_backoff_max_ms: u64,
    /// Maximum concurrent PBKDF2 password hashing operations.
    pub hash_concurrency: usize,
    /// Timeout waiting for an available password hashing slot.
    pub hash_wait_ms: u64,
    /// Number of upstream reverse proxy hops to skip when parsing `X-Forwarded-For`.
    pub trusted_proxy_hops: usize,
}

impl Default for LimitConfig {
    fn default() -> Self {
        LimitConfig {
            user: Rate::per_sec(500.0),
            api_key: Rate::per_sec(500.0),
            auth_per_client: Rate { per_sec: 1.0, burst: 20.0 },
            signup_per_client: Rate::per_hour(20.0, 5.0),
            mail_per_account: Rate::per_hour(6.0, 3.0),
            account_free_failures: 5,
            client_free_failures: 20,
            failure_backoff_ms: 1_000,
            failure_backoff_max_ms: 15 * 60_000,
            hash_concurrency: std::thread::available_parallelism().map_or(2, |n| n.get()),
            hash_wait_ms: 5_000,
            trusted_proxy_hops: 0,
        }
    }
}

impl LimitConfig {
    /// Returns a configuration with all rate limits and backoff disabled.
    pub fn unlimited() -> LimitConfig {
        LimitConfig {
            user: Rate::OFF,
            api_key: Rate::OFF,
            auth_per_client: Rate::OFF,
            signup_per_client: Rate::OFF,
            mail_per_account: Rate::OFF,
            account_free_failures: u32::MAX,
            client_free_failures: u32::MAX,
            ..LimitConfig::default()
        }
    }
}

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
#[derive(Clone, Debug, PartialEq, Eq)]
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

/// Local disk cache directory and byte budget.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskCacheConfig {
    pub dir: PathBuf,
    pub max_bytes: u64,
}

/// Execution mode for per-owner workers on a [`crate::node::Node`].
#[derive(Clone, Debug, Default)]
pub enum WorkerMode {
    /// Runs owner workers in the server process.
    #[default]
    InProcess,
    /// Runs each owner worker in a separate OS process over a Unix domain socket.
    Process(ProcessWorkerConfig),
}

/// Configuration for running owner workers in separate OS processes.
#[derive(Clone, Debug)]
pub struct ProcessWorkerConfig {
    /// Path to the `baserunna` binary, invoked as `<worker_bin> worker`.
    pub worker_bin: PathBuf,
    /// Object store URL opened by each worker.
    pub store_url: String,
    /// Root directory and per-owner byte limit for the local disk cache.
    pub disk_cache: Option<DiskCacheConfig>,
    /// Tokio worker threads per owner process.
    pub worker_threads: usize,
    /// Linux cgroup v2 configuration for child worker processes.
    pub cgroups: CgroupConfig,
}

/// Worker configuration shared between the server and child worker processes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerConfig {
    /// Maximum rows per transaction during index backfill.
    pub index_backfill_batch_rows: usize,
    pub json_value_max: u64,
    pub max_json_body: usize,
    pub txn_idle_ms: u64,
    pub txn_max_ms: u64,
    pub txns_per_user: usize,
    pub db_idle_evict_ms: u64,
    pub txn_retries: u32,
    /// Manifest poll interval while waiting on a change feed.
    pub watch_poll_ms: u64,
    pub engine: EngineConfig,
    /// Maximum time in milliseconds before a bulk insert buffer is flushed.
    pub event_insert_buffer_ms: u64,
    /// Byte threshold at which a bulk insert buffer is flushed.
    pub event_insert_buffer_bytes: usize,
    /// Resource limits for an event query.
    pub query_limits: QueryLimits,
    /// Maximum number of concurrent event queries per worker.
    pub query_concurrency: usize,
}

impl Default for WorkerConfig {
    fn default() -> WorkerConfig {
        WorkerConfig {
            index_backfill_batch_rows: 1000,
            json_value_max: 1024 * 1024,
            max_json_body: 32 * 1024 * 1024,
            txn_idle_ms: 30_000,
            txn_max_ms: 5 * 60_000,
            txns_per_user: 100,
            db_idle_evict_ms: 5 * 60_000,
            txn_retries: 4,
            watch_poll_ms: 1_000,
            engine: EngineConfig { db_max_bytes: 10 << 30, ..EngineConfig::default() },
            event_insert_buffer_ms: 200,
            event_insert_buffer_bytes: 16 << 20,
            query_limits: QueryLimits::default(),
            query_concurrency: std::thread::available_parallelism().map_or(4, |n| n.get()),
        }
    }
}

impl WorkerConfig {
    pub(crate) fn txn_limits(&self) -> TxnLimits {
        TxnLimits {
            per_user: self.txns_per_user,
            idle: Duration::from_millis(self.txn_idle_ms),
            lifetime: Duration::from_millis(self.txn_max_ms),
        }
    }
}

/// Configuration for a [`crate::node::Node`].
#[derive(Clone, Debug)]
pub struct NodeConfig {
    /// Human-readable prefix of the node id.
    pub name: String,
    /// Base URL peers use to reach this node.
    pub addr: String,
    /// External base URL for browser redirects and emailed links.
    pub public_url: String,
    pub cluster_secret: Option<String>,
    pub signup: SignupPolicy,
    pub admin_email: Option<String>,
    pub admin_password: Option<String>,
    pub pbkdf2_iterations: u32,
    pub session_ttl_ms: u64,
    /// Interval between node membership heartbeats.
    pub heartbeat_ms: u64,
    /// Interval between membership table refreshes.
    pub members_refresh_ms: u64,
    pub auth_cache_ms: u64,
    pub sys_staleness_ms: u64,
    pub db_delete_grace_ms: u64,
    /// Maximum databases per user or organization.
    pub max_dbs_per_owner: usize,
    /// Maximum organizations a user may belong to.
    pub max_orgs_per_user: usize,
    pub max_members_per_org: usize,
    pub secure_cookies: bool,
    pub limits: LimitConfig,
    pub worker: WorkerConfig,
    pub worker_mode: WorkerMode,
}

impl Default for NodeConfig {
    fn default() -> Self {
        NodeConfig {
            name: "node".into(),
            addr: "http://127.0.0.1:8080".into(),
            public_url: "http://127.0.0.1:8080".into(),
            cluster_secret: None,
            signup: SignupPolicy::FirstUserOnly,
            admin_email: None,
            admin_password: None,
            pbkdf2_iterations: 600_000,
            session_ttl_ms: 30 * 24 * 3_600_000,
            heartbeat_ms: 120_000,
            members_refresh_ms: 30_000,
            auth_cache_ms: 30_000,
            sys_staleness_ms: 2_000,
            db_delete_grace_ms: 10 * 60_000,
            max_dbs_per_owner: 1000,
            max_orgs_per_user: 100,
            max_members_per_org: 1000,
            secure_cookies: false,
            limits: LimitConfig::default(),
            worker: WorkerConfig::default(),
            worker_mode: WorkerMode::InProcess,
        }
    }
}

/// Graceful shutdown timings for the server binary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShutdownConfig {
    /// Delay before stopping connection acceptance to allow health-check draining.
    pub drain_delay: Duration,
    /// Grace period for in-flight requests before forced lease release.
    pub timeout: Duration,
}

impl Default for ShutdownConfig {
    fn default() -> ShutdownConfig {
        ShutdownConfig { drain_delay: Duration::ZERO, timeout: DEFAULT_SHUTDOWN_TIMEOUT }
    }
}

/// Google OIDC credentials for browser sign-in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GoogleOidcConfig {
    pub client_id: String,
    pub client_secret: String,
}

/// Outbound mail webhook settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MailWebhookConfig {
    pub url: String,
    pub token: Option<String>,
    pub from: String,
}

/// Full configuration parsed from `BASERUNNA_*` environment variables for the server binary.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub listen: String,
    pub store_url: String,
    pub disk_cache: Option<DiskCacheConfig>,
    pub shutdown: ShutdownConfig,
    pub google_oidc: Option<GoogleOidcConfig>,
    pub mail_webhook: Option<MailWebhookConfig>,
    pub node: NodeConfig,
}

impl ServerConfig {
    /// Loads server configuration from process environment variables.
    pub fn from_env() -> std::result::Result<ServerConfig, String> {
        ServerConfig::from_lookup(
            |k| std::env::var(k).ok(),
            || std::env::current_exe().map_err(|e| format!("cannot locate baserunna binary: {e}")),
        )
    }

    /// Parses server configuration using `get` to look up `BASERUNNA_*` variables.
    pub fn from_lookup(
        get: impl Fn(&str) -> Option<String>,
        worker_bin: impl FnOnce() -> std::result::Result<PathBuf, String>,
    ) -> std::result::Result<ServerConfig, String> {
        let listen = var(&get, "BASERUNNA_LISTEN").unwrap_or_else(|| DEFAULT_LISTEN.into());
        let port = listen.rsplit(':').next().unwrap_or(DEFAULT_PORT);
        let advertise = var(&get, "BASERUNNA_ADVERTISE").unwrap_or_else(|| format!("http://127.0.0.1:{port}"));
        let public_url = var(&get, "BASERUNNA_PUBLIC_URL").unwrap_or_else(|| advertise.clone());

        let mut node = NodeConfig {
            addr: advertise,
            secure_cookies: public_url.starts_with("https://"),
            public_url,
            cluster_secret: var(&get, ENV_CLUSTER_SECRET),
            admin_email: var(&get, ENV_ADMIN_EMAIL),
            admin_password: var(&get, ENV_ADMIN_PASSWORD),
            ..NodeConfig::default()
        };
        if let Some(name) = var(&get, "BASERUNNA_NODE_ID") {
            node.name = name;
        }
        if let Some(s) = var(&get, "BASERUNNA_SIGNUP") {
            node.signup = SignupPolicy::parse(&s).ok_or_else(|| format!("invalid BASERUNNA_SIGNUP {s:?}"))?;
        }
        if let Some(v) = parse_opt(&get, "BASERUNNA_PBKDF2_ITERATIONS")? {
            node.pbkdf2_iterations = v;
        }

        let eng = &mut node.worker.engine;
        if let Some(mb) = parse_opt::<usize>(&get, "BASERUNNA_CACHE_MB")? {
            eng.cache_bytes = mb.saturating_mul(MIB as usize);
        }
        if let Some(mb) = parse_opt::<usize>(&get, "BASERUNNA_DB_MEMORY_MB")? {
            eng.memory_bytes = mb.saturating_mul(MIB as usize);
        }
        if let Some(ms) = parse_opt::<u64>(&get, "BASERUNNA_LEASE_MS")? {
            eng.lease_ms = ms;
            eng.read_lease_ms = ms.saturating_mul(3);
        }
        if let Some(ms) = parse_opt::<u64>(&get, "BASERUNNA_PUT_HEDGE_MS")? {
            eng.manifest_put_hedge_ms = ms;
        }
        if let Some(mb) = parse_opt::<u64>(&get, "BASERUNNA_DB_MAX_MB")? {
            eng.db_max_bytes = mb.saturating_mul(MIB);
        }

        let disk_cache = match var(&get, "BASERUNNA_DISK_CACHE_DIR") {
            Some(dir) => {
                let mb = parse_opt::<u64>(&get, "BASERUNNA_DISK_CACHE_MB")?.unwrap_or(DEFAULT_DISK_CACHE_MB);
                Some(DiskCacheConfig { dir: PathBuf::from(dir), max_bytes: mb.saturating_mul(MIB) })
            }
            None => None,
        };

        let lim = &mut node.limits;
        if let Some(rps) = parse_opt::<f64>(&get, "BASERUNNA_USER_RPS")? {
            lim.user = Rate::per_sec(rps);
        }
        if let Some(rps) = parse_opt::<f64>(&get, "BASERUNNA_API_KEY_RPS")? {
            lim.api_key = Rate::per_sec(rps);
        }
        if let Some(rps) = parse_opt::<f64>(&get, "BASERUNNA_AUTH_RPS_PER_CLIENT")? {
            lim.auth_per_client = Rate { per_sec: rps, burst: lim.auth_per_client.burst };
        }
        if let Some(rph) = parse_opt::<f64>(&get, "BASERUNNA_SIGNUPS_PER_HOUR_PER_CLIENT")? {
            lim.signup_per_client = Rate::per_hour(rph, lim.signup_per_client.burst);
        }
        if let Some(hops) = parse_opt(&get, "BASERUNNA_TRUSTED_PROXY_HOPS")? {
            lim.trusted_proxy_hops = hops;
        }
        if let Some(n) = parse_opt(&get, "BASERUNNA_HASH_CONCURRENCY")? {
            lim.hash_concurrency = n;
        }

        let mut shutdown = ShutdownConfig::default();
        if let Some(ms) = parse_opt::<u64>(&get, "BASERUNNA_DRAIN_DELAY_MS")? {
            shutdown.drain_delay = Duration::from_millis(ms);
        }
        if let Some(ms) = parse_opt::<u64>(&get, "BASERUNNA_SHUTDOWN_TIMEOUT_MS")? {
            shutdown.timeout = Duration::from_millis(ms);
        }

        let store_url = var(&get, "BASERUNNA_STORE").unwrap_or_else(|| DEFAULT_STORE_URL.into());
        let workers_mode = var(&get, "BASERUNNA_WORKERS").unwrap_or_else(|| "in-process".into());
        match workers_mode.as_str() {
            "in-process" => {}
            "process" => {
                if store_url == "mem" || store_url == "mem:" {
                    return Err("BASERUNNA_WORKERS=process cannot be used with an in-memory store".into());
                }
                let worker_threads =
                    parse_opt::<usize>(&get, "BASERUNNA_WORKER_THREADS")?.unwrap_or(DEFAULT_WORKER_THREADS).max(1);
                let mut cgroups = CgroupConfig {
                    root: var(&get, "BASERUNNA_CGROUP_ROOT").map(PathBuf::from),
                    ..CgroupConfig::default()
                };
                if let Some(mb) = parse_opt::<u64>(&get, "BASERUNNA_WORKER_MEMORY_MB")? {
                    cgroups.limits.memory_max_bytes = (mb > 0).then(|| mb.saturating_mul(MIB));
                }
                if let Some(pct) = parse_opt::<u32>(&get, "BASERUNNA_WORKER_CPU_PCT")? {
                    cgroups.limits.cpu_max_pct = (pct > 0).then_some(pct);
                }
                if let Some(mb) = parse_opt::<u64>(&get, "BASERUNNA_SERVER_RESERVE_MB")? {
                    cgroups.server_reserve_bytes = mb.saturating_mul(MIB);
                }
                node.worker_mode = WorkerMode::Process(ProcessWorkerConfig {
                    worker_bin: worker_bin()?,
                    store_url: store_url.clone(),
                    disk_cache: disk_cache.clone(),
                    worker_threads,
                    cgroups,
                });
            }
            other => {
                return Err(format!("invalid BASERUNNA_WORKERS {other:?}; expected \"process\" or \"in-process\""));
            }
        }

        let google_oidc = match (var(&get, ENV_GOOGLE_CLIENT_ID), var(&get, ENV_GOOGLE_CLIENT_SECRET)) {
            (Some(client_id), Some(client_secret)) => Some(GoogleOidcConfig { client_id, client_secret }),
            _ => None,
        };
        let mail_webhook = var(&get, ENV_MAIL_WEBHOOK_URL).map(|url| MailWebhookConfig {
            url,
            token: var(&get, ENV_MAIL_WEBHOOK_TOKEN),
            from: var(&get, "BASERUNNA_MAIL_FROM").unwrap_or_else(|| DEFAULT_MAIL_FROM.into()),
        });

        Ok(ServerConfig { listen, store_url, disk_cache, shutdown, google_oidc, mail_webhook, node })
    }
}

fn var(get: &impl Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    get(key).filter(|v| !v.is_empty())
}

fn parse_opt<T: FromStr>(get: &impl Fn(&str) -> Option<String>, key: &str) -> std::result::Result<Option<T>, String> {
    match var(get, key) {
        None => Ok(None),
        Some(v) => v.parse().map(Some).map_err(|_| format!("invalid value for {key}: {v:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn load(pairs: &[(&str, &str)]) -> std::result::Result<ServerConfig, String> {
        let map: HashMap<String, String> = pairs.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect();
        ServerConfig::from_lookup(|k| map.get(k).cloned(), || Ok(PathBuf::from("/usr/local/bin/baserunna")))
    }

    #[test]
    fn default_env_matches_struct_defaults() {
        let cfg = load(&[]).unwrap();
        let def = NodeConfig::default();
        assert_eq!(cfg.listen, "0.0.0.0:8080");
        assert_eq!(cfg.store_url, "fs:./data");
        assert_eq!(cfg.node.addr, "http://127.0.0.1:8080");
        assert_eq!(cfg.node.public_url, "http://127.0.0.1:8080");
        assert!(!cfg.node.secure_cookies);
        assert_eq!(cfg.node.pbkdf2_iterations, def.pbkdf2_iterations);
        assert_eq!(cfg.node.worker.engine.cache_bytes, def.worker.engine.cache_bytes);
        assert_eq!(cfg.node.worker.engine.memory_bytes, def.worker.engine.memory_bytes);
        assert_eq!(cfg.node.worker.engine.lease_ms, def.worker.engine.lease_ms);
        assert_eq!(cfg.node.worker.engine.read_lease_ms, 3 * def.worker.engine.lease_ms);
        assert_eq!(cfg.node.worker.engine.db_max_bytes, 10 << 30);
        assert_eq!(cfg.shutdown, ShutdownConfig::default());
        assert!(matches!(cfg.node.worker_mode, WorkerMode::InProcess));
        assert!(cfg.disk_cache.is_none());
        assert!(cfg.google_oidc.is_none());
        assert!(cfg.mail_webhook.is_none());
    }

    #[test]
    fn parses_process_mode_cgroups_limits_and_services() {
        let cfg = load(&[
            ("BASERUNNA_LISTEN", "127.0.0.1:9090"),
            ("BASERUNNA_PUBLIC_URL", "https://db.example.com"),
            ("BASERUNNA_STORE", "fs:/var/lib/br"),
            ("BASERUNNA_DISK_CACHE_DIR", "/var/cache/br"),
            ("BASERUNNA_DISK_CACHE_MB", "512"),
            ("BASERUNNA_LEASE_MS", "2000"),
            ("BASERUNNA_DB_MAX_MB", "0"),
            ("BASERUNNA_USER_RPS", "0"),
            ("BASERUNNA_DRAIN_DELAY_MS", "250"),
            ("BASERUNNA_SHUTDOWN_TIMEOUT_MS", "5000"),
            ("BASERUNNA_WORKERS", "process"),
            ("BASERUNNA_WORKER_THREADS", "2"),
            ("BASERUNNA_CGROUP_ROOT", "/sys/fs/cgroup/br"),
            ("BASERUNNA_WORKER_MEMORY_MB", "0"),
            ("BASERUNNA_WORKER_CPU_PCT", "50"),
            ("BASERUNNA_SERVER_RESERVE_MB", "128"),
            ("BASERUNNA_GOOGLE_CLIENT_ID", "cid"),
            ("BASERUNNA_GOOGLE_CLIENT_SECRET", "csec"),
            ("BASERUNNA_MAIL_WEBHOOK_URL", "https://mail.example.com/send"),
            ("BASERUNNA_MAIL_WEBHOOK_TOKEN", "tok"),
        ])
        .unwrap();

        assert_eq!(cfg.node.addr, "http://127.0.0.1:9090");
        assert!(cfg.node.secure_cookies);
        assert_eq!(cfg.node.worker.engine.lease_ms, 2000);
        assert_eq!(cfg.node.worker.engine.read_lease_ms, 6000);
        assert_eq!(cfg.node.worker.engine.db_max_bytes, 0);
        assert!(cfg.node.limits.user.is_unlimited());
        assert_eq!(cfg.shutdown.drain_delay, Duration::from_millis(250));
        assert_eq!(cfg.shutdown.timeout, Duration::from_millis(5000));
        assert_eq!(cfg.disk_cache, Some(DiskCacheConfig { dir: PathBuf::from("/var/cache/br"), max_bytes: 512 << 20 }));
        let WorkerMode::Process(proc_cfg) = &cfg.node.worker_mode else {
            panic!("expected process mode");
        };
        assert_eq!(proc_cfg.worker_threads, 2);
        assert_eq!(proc_cfg.disk_cache, cfg.disk_cache);
        assert_eq!(proc_cfg.cgroups.root, Some(PathBuf::from("/sys/fs/cgroup/br")));
        assert_eq!(proc_cfg.cgroups.server_reserve_bytes, 128 << 20);
        assert_eq!(proc_cfg.cgroups.limits.memory_max_bytes, None);
        assert_eq!(proc_cfg.cgroups.limits.cpu_max_pct, Some(50));
        assert_eq!(cfg.google_oidc, Some(GoogleOidcConfig { client_id: "cid".into(), client_secret: "csec".into() }));
        assert_eq!(
            cfg.mail_webhook,
            Some(MailWebhookConfig {
                url: "https://mail.example.com/send".into(),
                token: Some("tok".into()),
                from: DEFAULT_MAIL_FROM.into(),
            })
        );
    }

    #[test]
    fn rejects_invalid_env_combinations() {
        assert!(load(&[("BASERUNNA_WORKERS", "process"), ("BASERUNNA_STORE", "mem:")]).is_err());
        assert!(load(&[("BASERUNNA_WORKERS", "bogus")]).is_err());
        assert!(load(&[("BASERUNNA_SIGNUP", "bogus")]).is_err());
        assert!(load(&[("BASERUNNA_LEASE_MS", "not-a-number")]).is_err());
    }
}
