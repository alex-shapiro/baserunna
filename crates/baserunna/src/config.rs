//! Server, node, worker, rate-limit, and cgroup configuration.

use crate::limits::Rate;
use crate::meta::SignupPolicy;
use baserunna_storage::engine::EngineConfig;
use baserunna_storage::events::exec::Limits as QueryLimits;
use baserunna_storage::txns::TxnLimits;
use baserunna_util::log::{LOG_FORMAT_ENV, LOG_LEVEL_ENV};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

/// Full server configuration parsed from `BASERUNNA_*` environment variables.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// TCP bind address for the HTTP listener.
    pub addr: String,
    /// Object store URL opened by the server and child workers.
    pub store_url: String,
    /// Local disk cache directory and byte limit.
    pub disk_cache: Option<DiskCacheConfig>,
    /// Graceful shutdown drain and timeout settings.
    pub shutdown: ShutdownConfig,
    /// Google OIDC credentials for browser sign-in.
    pub google_oidc: Option<GoogleOidcConfig>,
    /// Outbound mail webhook settings.
    pub mail_webhook: Option<MailWebhookConfig>,
    /// Runtime configuration for the service node.
    pub node: NodeConfig,
}

impl ServerConfig {
    /// Loads server configuration from process environment variables.
    ///
    /// Logs a warning for each unrecognized or unused non-empty `BASERUNNA_*` variable.
    pub fn from_env() -> std::result::Result<ServerConfig, String> {
        let (cfg, ignored) = ServerConfig::from_vars(std::env::vars(), || {
            std::env::current_exe().map_err(|e| format!("cannot locate baserunna binary: {e}"))
        })?;
        for key in ignored {
            baserunna_util::warn!("ignoring unrecognized or unused environment variable {key}");
        }
        Ok(cfg)
    }

    fn from_vars(
        vars: impl IntoIterator<Item = (String, String)>,
        worker_bin: impl FnOnce() -> std::result::Result<PathBuf, String>,
    ) -> std::result::Result<(ServerConfig, Vec<String>), String> {
        let mut env = EnvMap::new(vars);

        let addr = env.take("BASERUNNA_ADDR").unwrap_or_else(|| DEFAULT_ADDR.into());
        let port = addr.rsplit_once(':').map_or("8080", |(_, p)| p);
        let peer_url = env.take("BASERUNNA_PEER_URL").unwrap_or_else(|| format!("http://127.0.0.1:{port}"));
        let public_url = env.take("BASERUNNA_PUBLIC_URL").unwrap_or_else(|| peer_url.clone());

        let mut node = NodeConfig {
            peer_url,
            secure_cookies: public_url.starts_with("https://"),
            public_url,
            cluster_secret: env.take("BASERUNNA_CLUSTER_SECRET"),
            admin_email: env.take("BASERUNNA_ADMIN_EMAIL"),
            admin_password: env.take("BASERUNNA_ADMIN_PASSWORD"),
            ..NodeConfig::default()
        };
        if let Some(name) = env.take("BASERUNNA_NODE_NAME") {
            node.name = name;
        }
        if let Some(s) = env.take("BASERUNNA_SIGNUP_POLICY") {
            node.signup = SignupPolicy::parse(&s).ok_or_else(|| format!("invalid BASERUNNA_SIGNUP_POLICY {s:?}"))?;
        }
        if let Some(v) = env.parse_opt("BASERUNNA_PBKDF2_ITERATIONS")? {
            node.pbkdf2_iterations = v;
        }

        let eng = &mut node.worker.engine;
        if let Some(mb) = env.parse_opt::<usize>("BASERUNNA_CACHE_MB")? {
            eng.cache_bytes = mb.saturating_mul(MIB as usize);
        }
        if let Some(mb) = env.parse_opt::<usize>("BASERUNNA_DB_MEMORY_MB")? {
            eng.memory_bytes = mb.saturating_mul(MIB as usize);
        }
        if let Some(ms) = env.parse_opt::<u64>("BASERUNNA_LEASE_MS")? {
            eng.lease_ms = ms;
            eng.read_lease_ms = ms.saturating_mul(3);
        }
        if let Some(ms) = env.parse_opt::<u64>("BASERUNNA_PUT_HEDGE_MS")? {
            eng.manifest_put_hedge_ms = ms;
        }
        if let Some(mb) = env.parse_opt::<u64>("BASERUNNA_DB_MAX_MB")? {
            eng.db_max_bytes = mb.saturating_mul(MIB);
        }

        let disk_cache = match env.take("BASERUNNA_DISK_CACHE_DIR") {
            Some(dir) => {
                let mb = env.parse_opt::<u64>("BASERUNNA_DISK_CACHE_MB")?.unwrap_or(DEFAULT_DISK_CACHE_MB);
                Some(DiskCacheConfig { dir: PathBuf::from(dir), max_bytes: mb.saturating_mul(MIB) })
            }
            None => None,
        };

        let lim = &mut node.limits;
        if let Some(rps) = env.parse_opt::<f64>("BASERUNNA_USER_RPS")? {
            lim.user = Rate::per_sec(rps);
        }
        if let Some(rps) = env.parse_opt::<f64>("BASERUNNA_API_KEY_RPS")? {
            lim.api_key = Rate::per_sec(rps);
        }
        if let Some(rps) = env.parse_opt::<f64>("BASERUNNA_AUTH_RPS_PER_CLIENT")? {
            lim.auth_per_client = Rate { per_sec: rps, burst: lim.auth_per_client.burst };
        }
        if let Some(rph) = env.parse_opt::<f64>("BASERUNNA_SIGNUPS_PER_HOUR_PER_CLIENT")? {
            lim.signup_per_client = Rate::per_hour(rph, lim.signup_per_client.burst);
        }
        if let Some(hops) = env.parse_opt("BASERUNNA_TRUSTED_PROXY_HOPS")? {
            lim.trusted_proxy_hops = hops;
        }
        if let Some(n) = env.parse_opt("BASERUNNA_HASH_CONCURRENCY")? {
            lim.hash_concurrency = n;
        }

        let mut shutdown = ShutdownConfig::default();
        if let Some(ms) = env.parse_opt::<u64>("BASERUNNA_DRAIN_DELAY_MS")? {
            shutdown.drain_delay = Duration::from_millis(ms);
        }
        if let Some(ms) = env.parse_opt::<u64>("BASERUNNA_SHUTDOWN_TIMEOUT_MS")? {
            shutdown.timeout = Duration::from_millis(ms);
        }

        let store_url = env.take("BASERUNNA_STORE").unwrap_or_else(|| DEFAULT_STORE_URL.into());
        let worker_mode = env.take("BASERUNNA_WORKER_MODE").unwrap_or_else(|| "in-process".into());
        match worker_mode.as_str() {
            "in-process" => {}
            "process" => {
                if store_url == "mem" || store_url == "mem:" {
                    return Err("BASERUNNA_WORKER_MODE=process cannot be used with an in-memory store".into());
                }
                let worker_threads =
                    env.parse_opt::<usize>("BASERUNNA_WORKER_THREADS")?.unwrap_or(DEFAULT_WORKER_THREADS).max(1);
                let mut cgroups = CgroupConfig {
                    root: env.take("BASERUNNA_CGROUP_ROOT").map(PathBuf::from),
                    ..CgroupConfig::default()
                };
                if let Some(mb) = env.parse_opt::<u64>("BASERUNNA_WORKER_MEMORY_MB")? {
                    cgroups.limits.memory_max_bytes = (mb > 0).then(|| mb.saturating_mul(MIB));
                }
                if let Some(pct) = env.parse_opt::<u32>("BASERUNNA_WORKER_CPU_PCT")? {
                    cgroups.limits.cpu_max_pct = (pct > 0).then_some(pct);
                }
                if let Some(mb) = env.parse_opt::<u64>("BASERUNNA_SERVER_RESERVE_MB")? {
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
                return Err(format!("invalid BASERUNNA_WORKER_MODE {other:?}; expected \"process\" or \"in-process\""));
            }
        }

        let google_oidc = match (env.take("BASERUNNA_GOOGLE_CLIENT_ID"), env.take("BASERUNNA_GOOGLE_CLIENT_SECRET")) {
            (Some(client_id), Some(client_secret)) => Some(GoogleOidcConfig { client_id, client_secret }),
            _ => None,
        };
        let mail_webhook = env.take("BASERUNNA_MAIL_WEBHOOK_URL").map(|url| MailWebhookConfig {
            url,
            token: env.take("BASERUNNA_MAIL_WEBHOOK_TOKEN"),
            from: env.take("BASERUNNA_MAIL_FROM").unwrap_or_else(|| DEFAULT_MAIL_FROM.into()),
        });

        let ignored = env.remaining_baserunna_keys();
        Ok((ServerConfig { addr, store_url, disk_cache, shutdown, google_oidc, mail_webhook, node }, ignored))
    }
}

/// Configuration for a [`crate::node::Node`].
#[derive(Clone, Debug)]
pub struct NodeConfig {
    /// Human-readable prefix of the node ID.
    pub name: String,
    /// Base URL that peers use to reach this node.
    pub peer_url: String,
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
    /// Maximum organizations a user can belong to.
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
            peer_url: "http://127.0.0.1:8080".into(),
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
    /// Maximum time in milliseconds before the worker flushes a bulk insert buffer.
    pub event_insert_buffer_ms: u64,
    /// Byte threshold at which the worker flushes a bulk insert buffer.
    pub event_insert_buffer_bytes: usize,
    /// Resource limits for an event query.
    pub query_limits: QueryLimits,
    /// Maximum concurrent event queries per worker.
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

/// Configuration for Linux cgroup v2 enforcement on child worker processes.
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
        CgroupConfig { root: None, server_reserve_bytes: 256 << 20, limits: CgroupLimits::default() }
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
        CgroupLimits { memory_max_bytes: Some(1024 << 20), cpu_max_pct: Some(100), cpu_weight: 100 }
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
    /// Failed authentication attempts allowed per account before backoff starts.
    pub account_free_failures: u32,
    /// Failed authentication attempts allowed per client IP before backoff starts.
    pub client_free_failures: u32,
    /// Initial backoff duration after exceeding the free failure threshold.
    pub failure_backoff_ms: u64,
    /// Maximum backoff duration between failed authentication attempts.
    pub failure_backoff_max_ms: u64,
    /// Maximum concurrent PBKDF2 password hashing operations.
    pub hash_concurrency: usize,
    /// Timeout waiting for an available password hashing slot.
    pub hash_wait_ms: u64,
    /// Number of upstream reverse proxy hops to skip if `X-Forwarded-For` is present.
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

/// Local disk cache directory and byte budget.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskCacheConfig {
    pub dir: PathBuf,
    pub max_bytes: u64,
}

/// Graceful shutdown timings for the server binary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShutdownConfig {
    /// Delay before stopping new connections so health checks can fail first.
    pub drain_delay: Duration,
    /// Grace period for in-flight requests before forced lease release.
    pub timeout: Duration,
}

impl Default for ShutdownConfig {
    fn default() -> ShutdownConfig {
        ShutdownConfig { drain_delay: Duration::ZERO, timeout: Duration::from_secs(20) }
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

const MIB: u64 = 1024 * 1024;
const DEFAULT_ADDR: &str = "0.0.0.0:8080";
const DEFAULT_STORE_URL: &str = "fs:./data";
const DEFAULT_DISK_CACHE_MB: u64 = 10_240;
const DEFAULT_MAIL_FROM: &str = "Baserunna <noreply@localhost>";
const DEFAULT_WORKER_THREADS: usize = 1;

struct EnvMap(BTreeMap<String, String>);

impl EnvMap {
    fn new(vars: impl IntoIterator<Item = (String, String)>) -> EnvMap {
        EnvMap(vars.into_iter().filter(|(_, v)| !v.is_empty()).collect())
    }

    fn take(&mut self, key: &str) -> Option<String> {
        self.0.remove(key)
    }

    fn parse_opt<T: FromStr>(&mut self, key: &str) -> std::result::Result<Option<T>, String> {
        match self.take(key) {
            None => Ok(None),
            Some(v) => v.parse().map(Some).map_err(|_| format!("invalid value for {key}: {v:?}")),
        }
    }

    fn remaining_baserunna_keys(self) -> Vec<String> {
        self.0
            .into_keys()
            .filter(|k| k.starts_with("BASERUNNA_") && k != LOG_LEVEL_ENV && k != LOG_FORMAT_ENV)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(pairs: &[(&str, &str)]) -> std::result::Result<(ServerConfig, Vec<String>), String> {
        let vars = pairs.iter().map(|(k, v)| ((*k).into(), (*v).into()));
        ServerConfig::from_vars(vars, || Ok(PathBuf::from("/usr/local/bin/baserunna")))
    }

    #[test]
    fn default_env_matches_struct_defaults() {
        let (cfg, ignored) = load(&[]).unwrap();
        let def = NodeConfig::default();
        assert!(ignored.is_empty());
        assert_eq!(cfg.addr, "0.0.0.0:8080");
        assert_eq!(cfg.store_url, "fs:./data");
        assert_eq!(cfg.node.peer_url, "http://127.0.0.1:8080");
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
        let (cfg, ignored) = load(&[
            ("BASERUNNA_ADDR", "127.0.0.1:9090"),
            ("BASERUNNA_PEER_URL", "http://10.0.0.2:9090"),
            ("BASERUNNA_PUBLIC_URL", "https://db.example.com"),
            ("BASERUNNA_NODE_NAME", "edge"),
            ("BASERUNNA_SIGNUP_POLICY", "open"),
            ("BASERUNNA_STORE", "fs:/var/lib/br"),
            ("BASERUNNA_DISK_CACHE_DIR", "/var/cache/br"),
            ("BASERUNNA_DISK_CACHE_MB", "512"),
            ("BASERUNNA_LEASE_MS", "2000"),
            ("BASERUNNA_DB_MAX_MB", "0"),
            ("BASERUNNA_USER_RPS", "0"),
            ("BASERUNNA_DRAIN_DELAY_MS", "250"),
            ("BASERUNNA_SHUTDOWN_TIMEOUT_MS", "5000"),
            ("BASERUNNA_WORKER_MODE", "process"),
            ("BASERUNNA_WORKER_THREADS", "2"),
            ("BASERUNNA_CGROUP_ROOT", "/sys/fs/cgroup/br"),
            ("BASERUNNA_WORKER_MEMORY_MB", "0"),
            ("BASERUNNA_WORKER_CPU_PCT", "50"),
            ("BASERUNNA_SERVER_RESERVE_MB", "128"),
            ("BASERUNNA_GOOGLE_CLIENT_ID", "cid"),
            ("BASERUNNA_GOOGLE_CLIENT_SECRET", "csec"),
            ("BASERUNNA_MAIL_WEBHOOK_URL", "https://mail.example.com/send"),
            ("BASERUNNA_MAIL_WEBHOOK_TOKEN", "tok"),
            ("BASERUNNA_LOG_LEVEL", "warn"),
            ("BASERUNNA_LOG_FORMAT", "text"),
        ])
        .unwrap();

        assert!(ignored.is_empty());
        assert_eq!(cfg.addr, "127.0.0.1:9090");
        assert_eq!(cfg.node.name, "edge");
        assert_eq!(cfg.node.peer_url, "http://10.0.0.2:9090");
        assert_eq!(cfg.node.signup, SignupPolicy::Open);
        assert!(cfg.node.secure_cookies);
        assert_eq!(cfg.node.worker.engine.lease_ms, 2000);
        assert_eq!(cfg.node.worker.engine.read_lease_ms, 6000);
        assert_eq!(cfg.node.worker.engine.db_max_bytes, 0);
        assert_eq!(cfg.node.limits.user, Rate::OFF);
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
    fn reports_unrecognized_and_unused_baserunna_vars() {
        let (_, ignored) = load(&[
            ("BASERUNNA_SIGNUP", "closed"),
            ("BASERUNNA_WORKER_MEMORY_MB", "512"),
            ("BASERUNNA_LOG_LEVEL", "warn"),
            ("AWS_REGION", "us-east-1"),
        ])
        .unwrap();
        assert_eq!(ignored, vec!["BASERUNNA_SIGNUP", "BASERUNNA_WORKER_MEMORY_MB"]);
    }

    #[test]
    fn rejects_invalid_env_combinations() {
        assert!(load(&[("BASERUNNA_WORKER_MODE", "process"), ("BASERUNNA_STORE", "mem:")]).is_err());
        assert!(load(&[("BASERUNNA_WORKER_MODE", "bogus")]).is_err());
        assert!(load(&[("BASERUNNA_SIGNUP_POLICY", "bogus")]).is_err());
        assert!(load(&[("BASERUNNA_LEASE_MS", "not-a-number")]).is_err());
    }
}
