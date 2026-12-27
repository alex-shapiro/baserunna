//! Server binary entry point and environment configuration.

use baserunna::cgroup::{CgroupConfig, CgroupLimits};
use baserunna::cluster::{HttpTransport, Transport};
use baserunna::limits::Rate;
use baserunna::meta::SignupPolicy;
use baserunna::node::{Node, NodeConfig, Services};
use baserunna::worker_process::{ProcessWorkerConfig, WorkerMode, run_worker_main, store_from_url};
use baserunna_storage::engine::local::{DiskCache, LocalTier};
use baserunna_util::env::Env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

fn var(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}

fn parse<T: std::str::FromStr>(k: &str, default: T) -> Result<T, String> {
    match var(k) {
        None => Ok(default),
        Some(v) => v.parse().map_err(|_| format!("invalid value for {k}: {v:?}")),
    }
}

#[cfg(feature = "cloud")]
async fn verify_store_conditional_writes(url: &str) -> Result<(), String> {
    let nonce = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let ns = format!("{}/preflight/{nonce:x}-{}", url.trim_end_matches('/'), std::process::id());
    let store: baserunna_storage::store::DynStore = Arc::new(baserunna_storage::store::CloudStore::from_url(&ns)?);
    baserunna_storage::store::conformance::preflight(store)
        .await
        .map_err(|e| format!("object store at {url} failed conditional-write verification: {e}"))
}

struct Shutdown {
    /// Delay before stopping connection acceptance to allow health-check draining.
    drain_delay: Duration,
    /// Grace period for in-flight requests before forced termination.
    timeout: Duration,
}

fn config() -> Result<(NodeConfig, String, String, Shutdown), String> {
    let listen = var("BASERUNNA_LISTEN").unwrap_or_else(|| "0.0.0.0:8080".into());
    let port = listen.rsplit(':').next().unwrap_or("8080").to_string();
    let advertise = var("BASERUNNA_ADVERTISE").unwrap_or_else(|| format!("http://127.0.0.1:{port}"));
    let public_url = var("BASERUNNA_PUBLIC_URL").unwrap_or_else(|| advertise.clone());
    let mut cfg = NodeConfig {
        name: var("BASERUNNA_NODE_ID").unwrap_or_else(|| "node".into()),
        addr: advertise,
        secure_cookies: public_url.starts_with("https://"),
        public_url,
        cluster_secret: var("BASERUNNA_CLUSTER_SECRET"),
        signup: match var("BASERUNNA_SIGNUP") {
            None => SignupPolicy::FirstUserOnly,
            Some(s) => SignupPolicy::parse(&s).ok_or_else(|| format!("invalid BASERUNNA_SIGNUP {s:?}"))?,
        },
        admin_email: var("BASERUNNA_ADMIN_EMAIL"),
        admin_password: var("BASERUNNA_ADMIN_PASSWORD"),
        pbkdf2_iterations: parse("BASERUNNA_PBKDF2_ITERATIONS", 600_000u32)?,
        ..NodeConfig::default()
    };
    cfg.worker.engine.cache_bytes = parse("BASERUNNA_CACHE_MB", 512usize)? * 1024 * 1024;
    cfg.worker.engine.memory_bytes = parse("BASERUNNA_DB_MEMORY_MB", 256usize)? * 1024 * 1024;
    let disk_cache = if let Some(dir) = var("BASERUNNA_DISK_CACHE_DIR") {
        let bytes = parse("BASERUNNA_DISK_CACHE_MB", 10_240u64)? * 1024 * 1024;
        let tier = DiskCache::open(&dir, bytes).map_err(|e| format!("cannot open disk cache {dir}: {e}"))?;
        cfg.worker.engine.local_tier = Some(LocalTier(Arc::new(tier)));
        Some((PathBuf::from(dir), bytes))
    } else {
        None
    };
    cfg.worker.engine.lease_ms = parse("BASERUNNA_LEASE_MS", 5_000u64)?;
    cfg.worker.engine.read_lease_ms = 3 * cfg.worker.engine.lease_ms;
    cfg.worker.engine.manifest_put_hedge_ms = parse("BASERUNNA_PUT_HEDGE_MS", 250u64)?;
    cfg.worker.engine.db_max_bytes = parse("BASERUNNA_DB_MAX_MB", 10_240u64)? * 1024 * 1024;
    let l = &mut cfg.limits;
    l.user = Rate::per_sec(parse("BASERUNNA_USER_RPS", 500.0)?);
    l.api_key = Rate::per_sec(parse("BASERUNNA_API_KEY_RPS", 500.0)?);
    l.auth_per_client = Rate { per_sec: parse("BASERUNNA_AUTH_RPS_PER_CLIENT", 1.0)?, burst: 20.0 };
    l.signup_per_client = Rate::per_hour(parse("BASERUNNA_SIGNUPS_PER_HOUR_PER_CLIENT", 20.0)?, 5.0);
    l.trusted_proxy_hops = parse("BASERUNNA_TRUSTED_PROXY_HOPS", 0usize)?;
    l.hash_concurrency = parse("BASERUNNA_HASH_CONCURRENCY", l.hash_concurrency)?;
    let shutdown = Shutdown {
        drain_delay: Duration::from_millis(parse("BASERUNNA_DRAIN_DELAY_MS", 0u64)?),
        timeout: Duration::from_millis(parse("BASERUNNA_SHUTDOWN_TIMEOUT_MS", 20_000u64)?),
    };
    let store = var("BASERUNNA_STORE").unwrap_or_else(|| "fs:./data".into());
    let is_mem = store == "mem" || store == "mem:";
    let workers_mode = var("BASERUNNA_WORKERS").unwrap_or_else(|| "in-process".into());
    match workers_mode.as_str() {
        "in-process" => {}
        "process" => {
            if is_mem {
                return Err("BASERUNNA_WORKERS=process cannot be used with an in-memory store".into());
            }
            let worker_bin = std::env::current_exe().map_err(|e| format!("cannot locate baserunna binary: {e}"))?;
            let worker_threads = parse("BASERUNNA_WORKER_THREADS", 1usize)?.max(1);
            let memory_mb = parse("BASERUNNA_WORKER_MEMORY_MB", 1024u64)?;
            let cpu_pct = parse("BASERUNNA_WORKER_CPU_PCT", 100u32)?;
            let reserve_mb = parse("BASERUNNA_SERVER_RESERVE_MB", 256u64)?;
            let cgroups = CgroupConfig {
                root: var("BASERUNNA_CGROUP_ROOT").map(PathBuf::from),
                server_reserve_bytes: reserve_mb.saturating_mul(1024 * 1024),
                limits: CgroupLimits {
                    memory_max_bytes: (memory_mb > 0).then(|| memory_mb.saturating_mul(1024 * 1024)),
                    cpu_max_pct: (cpu_pct > 0).then_some(cpu_pct),
                    ..CgroupLimits::default()
                },
            };
            cfg.worker_mode = WorkerMode::Process(ProcessWorkerConfig {
                worker_bin,
                store_url: store.clone(),
                disk_cache,
                worker_threads,
                cgroups,
            });
        }
        other => return Err(format!("invalid BASERUNNA_WORKERS {other:?}; expected \"process\" or \"in-process\"")),
    }
    Ok((cfg, listen, store, shutdown))
}

/// Resolves on SIGTERM or SIGINT.
async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) {
            (Ok(mut term), Ok(mut int)) => {
                let either = std::future::poll_fn(|cx| match (term.poll_recv(cx), int.poll_recv(cx)) {
                    (std::task::Poll::Pending, std::task::Poll::Pending) => std::task::Poll::Pending,
                    _ => std::task::Poll::Ready(()),
                });
                either.await;
                return;
            }
            _ => baserunna_util::warn!("cannot install signal handlers; stopping on Ctrl-C only"),
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn main() {
    if let Err(e) = baserunna_util::log::init_from_env() {
        eprintln!("baserunna: {e}");
        std::process::exit(1);
    }
    baserunna_util::log::start_background_writer();
    let result = if std::env::args().nth(1).as_deref() == Some("worker") {
        run_worker_main()
    } else {
        match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
            Ok(rt) => rt.block_on(run()),
            Err(e) => Err(format!("build server runtime: {e}")),
        }
    };
    if let Err(e) = &result {
        baserunna_util::error!("{e}");
    }
    baserunna_util::log::flush();
    if result.is_err() {
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let (cfg, listen, store_url, shutdown) = config()?;
    let store = store_from_url(&store_url)?;
    #[cfg(feature = "cloud")]
    if store_url.starts_with("s3://") {
        verify_store_conditional_writes(&store_url).await?;
    }
    let oidc: Option<Arc<dyn baserunna::auth::OidcProvider>> =
        match (var("BASERUNNA_GOOGLE_CLIENT_ID"), var("BASERUNNA_GOOGLE_CLIENT_SECRET")) {
            #[cfg(feature = "cloud")]
            (Some(id), Some(secret)) => Some(Arc::new(baserunna::auth::GoogleOidc::new(id, secret))),
            _ => None,
        };
    let mailer: Option<Arc<dyn baserunna::mail::Mailer>> = match var("BASERUNNA_MAIL_WEBHOOK_URL") {
        #[cfg(feature = "cloud")]
        Some(url) => Some(Arc::new(baserunna::mail::WebhookMailer::new(
            url,
            var("BASERUNNA_MAIL_WEBHOOK_TOKEN"),
            var("BASERUNNA_MAIL_FROM").unwrap_or_else(|| "Baserunna <noreply@localhost>".into()),
        ))),
        #[cfg(not(feature = "cloud"))]
        Some(_) => return Err("BASERUNNA_MAIL_WEBHOOK_URL needs the `cloud` feature".into()),
        None => None,
    };
    let transport: Arc<dyn Transport> = Arc::new(HttpTransport::new());
    let env = Arc::new(Env::real());
    let services = Services { transport, oidc, mailer };
    let node = Node::start(cfg, env.clone(), store, services).await.map_err(|e| format!("startup failed: {e}"))?;
    let n = node.clone();
    env.spawn(async move {
        const PERIOD: std::time::Duration = std::time::Duration::from_millis(100);
        loop {
            let started = tokio::time::Instant::now();
            tokio::time::sleep(PERIOD).await;
            n.metrics.lag(started.elapsed().saturating_sub(PERIOD));
        }
    });
    baserunna_util::log::set_process_node(&node.id);
    let app = baserunna::api::router(node.clone());
    let listener =
        tokio::net::TcpListener::bind(&listen).await.map_err(|e| format!("cannot listen on {listen}: {e}"))?;
    baserunna_util::info!("listening on {listen} (store {store_url})");
    if node.worker_pool.is_process_mode() {
        let cgroup_state = if node.worker_pool.cgroups_active() { "active" } else { "inactive" };
        baserunna_util::warn!(
            "process worker mode active; cgroups {cgroup_state}; cache and memory budgets apply per owner; idle workers stay running until shutdown"
        );
    }
    let n2 = node.clone();
    let stopping = async move {
        stop_signal().await;
        baserunna_util::info!("shutting down: draining for {:?}", shutdown.drain_delay);
        n2.drain();
        tokio::time::sleep(shutdown.drain_delay).await;
        n2.end_waits();
        // Allow in-flight requests up to `timeout` to complete before forcing lease release.
        let n3 = n2.clone();
        env.spawn(async move {
            tokio::time::sleep(shutdown.timeout).await;
            baserunna_util::warn!("shutting down: requests still in flight after {:?}", shutdown.timeout);
            n3.shutdown().await;
            baserunna_util::log::flush();
            std::process::exit(0);
        });
    };
    let listener = axum::serve::ListenerExt::tap_io(listener, |tcp| {
        let _ = tcp.set_nodelay(true);
    });
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(stopping)
        .await
        .map_err(|e| e.to_string())?;
    baserunna_util::info!("shutting down: releasing leases");
    node.shutdown().await;
    Ok(())
}
