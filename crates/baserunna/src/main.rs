//! Server binary entry point.

use baserunna::cluster::{HttpTransport, Transport};
use baserunna::config::ServerConfig;
use baserunna::node::{Node, Services};
use baserunna::worker_process::{run_worker_main, store_from_url};
use baserunna_storage::engine::local::{DiskCache, LocalTier};
use baserunna_util::env::Env;
use std::net::SocketAddr;
use std::sync::Arc;

#[cfg(feature = "cloud")]
async fn verify_store_conditional_writes(url: &str) -> Result<(), String> {
    let nonce = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let ns = format!("{}/preflight/{nonce:x}-{}", url.trim_end_matches('/'), std::process::id());
    let store: baserunna_storage::store::DynStore = Arc::new(baserunna_storage::store::CloudStore::from_url(&ns)?);
    baserunna_storage::store::conformance::preflight(store)
        .await
        .map_err(|e| format!("object store at {url} failed conditional-write verification: {e}"))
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
    let mut cfg = ServerConfig::from_env()?;
    if let Some(dc) = &cfg.disk_cache {
        let tier = DiskCache::open(&dc.dir, dc.max_bytes)
            .map_err(|e| format!("cannot open disk cache {}: {e}", dc.dir.display()))?;
        cfg.node.worker.engine.local_tier = Some(LocalTier(Arc::new(tier)));
    }
    let store_url = cfg.store_url;
    let addr = cfg.addr;
    let shutdown = cfg.shutdown;
    let store = store_from_url(&store_url)?;
    #[cfg(feature = "cloud")]
    if store_url.starts_with("s3://") {
        verify_store_conditional_writes(&store_url).await?;
    }
    let oidc: Option<Arc<dyn baserunna::auth::OidcProvider>> = match cfg.google_oidc {
        #[cfg(feature = "cloud")]
        Some(g) => Some(Arc::new(baserunna::auth::GoogleOidc::new(g.client_id, g.client_secret))),
        #[cfg(not(feature = "cloud"))]
        Some(_) => None,
        None => None,
    };
    let mailer: Option<Arc<dyn baserunna::mail::Mailer>> = match cfg.mail_webhook {
        #[cfg(feature = "cloud")]
        Some(m) => Some(Arc::new(baserunna::mail::WebhookMailer::new(m.url, m.token, m.from))),
        #[cfg(not(feature = "cloud"))]
        Some(_) => return Err("BASERUNNA_MAIL_WEBHOOK_URL needs the `cloud` feature".into()),
        None => None,
    };
    let transport: Arc<dyn Transport> = Arc::new(HttpTransport::new());
    let env = Arc::new(Env::real());
    let services = Services { transport, oidc, mailer };
    let node = Node::start(cfg.node, env.clone(), store, services).await.map_err(|e| format!("startup failed: {e}"))?;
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
    let listener = tokio::net::TcpListener::bind(&addr).await.map_err(|e| format!("cannot listen on {addr}: {e}"))?;
    baserunna_util::info!("listening on {addr} (store {store_url})");
    if node.worker_pool.is_process_mode() {
        let idle_s = node.cfg.worker.db_idle_evict_ms / 1_000;
        if node.worker_pool.cgroups_active() {
            baserunna_util::info!(
                "process worker mode active (cgroups active): cache and database memory budgets apply per owner; idle workers stop after {idle_s}s"
            );
        } else {
            baserunna_util::warn!(
                "process worker mode active (cgroups inactive): cache and database memory budgets apply per owner; idle workers stop after {idle_s}s"
            );
        }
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
