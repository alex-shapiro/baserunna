//! Per-owner worker supervision, Unix-socket HTTP transport, and the `baserunna worker` entry point.

use crate::cgroup::{CgroupConfig, CgroupManager, OwnerCgroup};
use crate::cluster::TransportError;
use crate::meta::DbRecord;
use crate::node::Node;
use crate::worker::{HostTransport, Worker, WorkerConfig, WorkerHost};
use axum::body::Body;
use baserunna_storage::engine::Engine;
use baserunna_storage::engine::local::{DiskCache, LocalTier};
use baserunna_storage::queries::Queries;
use baserunna_storage::store::{DynStore, FsStore, MemStore};
use baserunna_storage::txns::OpenTxns;
use baserunna_util::env::Env;
use baserunna_util::error::{Error, Result};
use baserunna_util::{BoxFut, TtlCache};
use http::{Request, Response, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::Notify;
use tower::ServiceExt;

/// Sticky signal that wakes all current and future waiters once triggered.
pub(crate) struct OnceSignal {
    set: AtomicBool,
    notify: Notify,
}

impl OnceSignal {
    pub(crate) fn new() -> OnceSignal {
        OnceSignal { set: AtomicBool::new(false), notify: Notify::new() }
    }

    pub(crate) fn trigger(&self) {
        self.set.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_set(&self) -> bool {
        self.set.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        let mut notified = std::pin::pin!(self.notify.notified());
        notified.as_mut().enable();
        if self.set.load(Ordering::SeqCst) {
            return;
        }
        notified.await;
    }
}

/// Startup timeout for a child worker process to bind its Unix socket and signal readiness.
const WORKER_START_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum TTL for the server's cached per-database lease holder hint.
const LEASE_CACHE_TTL: Duration = Duration::from_secs(1);

/// Execution mode for per-owner workers on a [`Node`].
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
    pub disk_cache: Option<(PathBuf, u64)>,
    /// Tokio worker threads per owner process.
    pub worker_threads: usize,
    /// Linux cgroup v2 configuration for child worker processes.
    pub cgroups: CgroupConfig,
}

/// JSON configuration written as a single line to a child worker's stdin on startup.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct WorkerStartConfig {
    owner_id: String,
    worker_id: String,
    socket_path: PathBuf,
    store_url: String,
    disk_cache: Option<(PathBuf, u64)>,
    clock_seed: Option<(u64, u64)>,
    worker_threads: usize,
    draining: bool,
    waits_ended: bool,
    has_peers: bool,
    cfg: WorkerConfig,
}

/// Opens an object store from a `BASERUNNA_STORE` URL.
pub fn store_from_url(url: &str) -> std::result::Result<DynStore, String> {
    if let Some(dir) = url.strip_prefix("fs:") {
        return Ok(Arc::new(FsStore::new(dir).map_err(|e| format!("cannot open {dir}: {e}"))?));
    }
    if url == "mem:" || url == "mem" {
        return Ok(Arc::new(MemStore::with_system_clock()));
    }
    #[cfg(feature = "cloud")]
    {
        Ok(Arc::new(baserunna_storage::store::CloudStore::from_url(url)?))
    }
    #[cfg(not(feature = "cloud"))]
    {
        Err(format!("unsupported store {url:?}; build with the `cloud` feature"))
    }
}

/// Adapts [`UnixStream`] to hyper's [`Connection`] trait.
struct UnixStreamIo(TokioIo<UnixStream>);

impl hyper::rt::Read for UnixStreamIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl hyper::rt::Write for UnixStreamIo {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
    }
}

impl Connection for UnixStreamIo {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

/// Tower connector that maps `http://<stem>.local/...` to `<dir>/<stem>.sock`.
#[derive(Clone)]
struct UnixConnector {
    dir: PathBuf,
}

impl tower::Service<Uri> for UnixConnector {
    type Response = UnixStreamIo;
    type Error = std::io::Error;
    type Future = BoxFut<'static, std::io::Result<UnixStreamIo>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, dst: Uri) -> Self::Future {
        let host = dst.host().unwrap_or_default().strip_suffix(".local").unwrap_or_default().to_string();
        let path = self.dir.join(format!("{host}.sock"));
        Box::pin(async move {
            let stream = UnixStream::connect(&path).await?;
            Ok(UnixStreamIo(TokioIo::new(stream)))
        })
    }
}

/// Pooled HTTP/1.1 client over local Unix domain sockets in a runtime directory.
#[derive(Clone)]
pub(crate) struct UnixHttpClient {
    client: Client<UnixConnector, Body>,
}

impl UnixHttpClient {
    pub(crate) fn new(dir: PathBuf) -> UnixHttpClient {
        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(30))
            .build(UnixConnector { dir });
        UnixHttpClient { client }
    }

    pub(crate) async fn call(
        &self,
        authority: &http::uri::Authority,
        mut req: Request<Body>,
    ) -> std::result::Result<Response<Body>, TransportError> {
        let mut parts = req.uri().clone().into_parts();
        parts.scheme = Some(http::uri::Scheme::HTTP);
        parts.authority = Some(authority.clone());
        if parts.path_and_query.is_none() {
            parts.path_and_query = Some(http::uri::PathAndQuery::from_static("/"));
        }
        *req.uri_mut() =
            Uri::from_parts(parts).map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })?;
        *req.version_mut() = http::Version::HTTP_11;
        req.headers_mut().remove(http::header::HOST);
        match self.client.request(req).await {
            Ok(resp) => Ok(resp.map(Body::new)),
            Err(e) => Err(TransportError { maybe_delivered: !e.is_connect(), message: e.to_string() }),
        }
    }
}

pub(crate) async fn read_json_response(resp: Response<Body>) -> Result<(http::StatusCode, Json)> {
    let status = resp.status();
    let bytes = http_body_util::BodyExt::collect(resp.into_body())
        .await
        .map_err(|e| Error::internal(e.to_string()))?
        .to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Json::Null);
    Ok((status, json))
}

fn json_post(path: &str, body: &impl Serialize) -> std::result::Result<Request<Body>, TransportError> {
    let bytes =
        serde_json::to_vec(body).map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })?;
    Request::post(path)
        .header("content-type", "application/json")
        .body(Body::from(bytes))
        .map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })
}

enum WorkerHandle {
    InProcess { worker: Arc<Worker>, router: Mutex<Option<axum::Router>> },
    Process { authority: http::uri::Authority, pid: u32, stdin: Mutex<Option<ChildStdin>>, cgroup: Option<OwnerCgroup> },
}

struct RunningWorker {
    owner_id: String,
    /// Set as soon as routing to this worker is disabled.
    stopped: OnceSignal,
    /// Set once the underlying child process has been reaped by `child.wait()`.
    reaped: OnceSignal,
    handle: WorkerHandle,
}

impl RunningWorker {
    fn terminate(&self) {
        self.stopped.trigger();
        match &self.handle {
            WorkerHandle::InProcess { worker, router } => {
                worker.stop();
                router.lock().take();
                self.reaped.trigger();
            }
            WorkerHandle::Process { stdin, .. } => {
                stdin.lock().take();
            }
        }
    }

    async fn send(
        &self,
        backend: &WorkerBackend,
        mut req: Request<Body>,
    ) -> std::result::Result<Response<Body>, TransportError> {
        req.extensions_mut().clear();
        match (&self.handle, backend) {
            (WorkerHandle::InProcess { router, .. }, _) => {
                let Some(router) = router.lock().clone() else {
                    return Err(TransportError { message: "worker is stopped".into(), maybe_delivered: false });
                };
                match router.oneshot(req).await {
                    Ok(mut resp) => {
                        resp.extensions_mut().clear();
                        Ok(resp)
                    }
                    Err(e) => match e {},
                }
            }
            (WorkerHandle::Process { authority, .. }, WorkerBackend::Process(p)) => p.client.call(authority, req).await,
            (WorkerHandle::Process { .. }, WorkerBackend::InProcess { .. }) => {
                Err(TransportError { message: "worker backend mismatch".into(), maybe_delivered: false })
            }
        }
    }
}

struct ProcessBackend {
    cfg: ProcessWorkerConfig,
    runtime_dir: PathBuf,
    client: UnixHttpClient,
    host_shutdown: Arc<OnceSignal>,
    cgroups: Option<CgroupManager>,
}

impl Drop for ProcessBackend {
    fn drop(&mut self) {
        self.host_shutdown.trigger();
        let _ = std::fs::remove_dir_all(&self.runtime_dir);
    }
}

enum WorkerBackend {
    InProcess { host_router: Arc<Mutex<Option<axum::Router>>> },
    Process(ProcessBackend),
}

#[derive(Clone)]
struct LeaseCacheEntry {
    owner_id: String,
    open: bool,
    holder: Option<String>,
}

/// Supervises per-owner workers for a [`Node`].
pub struct WorkerPool {
    node: Weak<Node>,
    env: Arc<Env>,
    stopping: AtomicBool,
    running: Mutex<BTreeMap<String, Arc<RunningWorker>>>,
    start_locks: Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
    lease_cache: TtlCache<String, LeaseCacheEntry>,
    backend: WorkerBackend,
}

pub(crate) struct PreparedWorkerPool(WorkerBackend);

impl WorkerPool {
    /// Initializes OS resources before [`Node`] construction.
    pub(crate) fn prepare(env: &Env, mode: WorkerMode) -> Result<PreparedWorkerPool> {
        let backend = match mode {
            WorkerMode::InProcess => WorkerBackend::InProcess { host_router: Arc::new(Mutex::new(None)) },
            WorkerMode::Process(cfg) => {
                let cgroups = CgroupManager::init(&cfg.cgroups)?;
                let runtime_dir = create_runtime_dir(env)?;
                let client = UnixHttpClient::new(runtime_dir.clone());
                WorkerBackend::Process(ProcessBackend {
                    cfg,
                    runtime_dir,
                    client,
                    host_shutdown: Arc::new(OnceSignal::new()),
                    cgroups,
                })
            }
        };
        Ok(PreparedWorkerPool(backend))
    }

    /// Creates a worker pool from prepared resources. Call [`WorkerPool::start`] after bootstrap.
    pub(crate) fn new(node: Weak<Node>, env: Arc<Env>, lease_ms: u64, prepared: PreparedWorkerPool) -> Arc<WorkerPool> {
        let lease_ttl = Duration::from_millis(lease_ms / 4).min(LEASE_CACHE_TTL);
        Arc::new(WorkerPool {
            node,
            env,
            stopping: AtomicBool::new(false),
            running: Mutex::new(BTreeMap::new()),
            start_locks: Mutex::new(BTreeMap::new()),
            lease_cache: TtlCache::new(lease_ttl, 100_000),
            backend: prepared.0,
        })
    }

    /// Starts the host callback server for owner workers.
    pub(crate) fn start(&self, node: &Arc<Node>) -> Result<()> {
        let router = crate::api::host_router(node.clone());
        match &self.backend {
            WorkerBackend::InProcess { host_router } => {
                *host_router.lock() = Some(router);
                Ok(())
            }
            WorkerBackend::Process(p) => {
                let path = p.runtime_dir.join("host.sock");
                let listener = UnixListener::bind(&path)
                    .map_err(|e| Error::internal(format!("bind host socket {}: {e}", path.display())))?;
                let shutdown_rx = p.host_shutdown.clone();
                self.env.spawn(async move {
                    let _ = axum::serve(listener, router)
                        .with_graceful_shutdown(async move { shutdown_rx.wait().await })
                        .await;
                });
                Ok(())
            }
        }
    }

    /// Returns true if this pool spawns separate OS processes per owner.
    pub fn is_process_mode(&self) -> bool {
        matches!(self.backend, WorkerBackend::Process(_))
    }

    /// Returns true if Linux cgroup v2 enforcement is active for worker processes.
    pub fn cgroups_active(&self) -> bool {
        matches!(&self.backend, WorkerBackend::Process(p) if p.cgroups.is_some())
    }

    /// Returns the OS PID of the active worker process for `owner_id`.
    pub fn worker_pid(&self, owner_id: &str) -> Option<u32> {
        self.running.lock().get(owner_id).filter(|w| !w.stopped.is_set()).and_then(|w| match &w.handle {
            WorkerHandle::Process { pid, .. } => Some(*pid),
            WorkerHandle::InProcess { .. } => None,
        })
    }

    /// Returns the number of running workers.
    pub fn worker_count(&self) -> usize {
        self.running.lock().values().filter(|w| !w.stopped.is_set()).count()
    }

    /// Returns the OS PIDs of all running worker processes.
    pub fn worker_pids(&self) -> Vec<u32> {
        self.running
            .lock()
            .values()
            .filter(|w| !w.stopped.is_set())
            .filter_map(|w| match &w.handle {
                WorkerHandle::Process { pid, .. } => Some(*pid),
                WorkerHandle::InProcess { .. } => None,
            })
            .collect()
    }

    /// Returns the runtime directory holding Unix sockets in process mode.
    #[doc(hidden)]
    pub fn runtime_dir(&self) -> Option<&Path> {
        match &self.backend {
            WorkerBackend::Process(p) => Some(&p.runtime_dir),
            WorkerBackend::InProcess { .. } => None,
        }
    }

    fn ensure_in_process(&self, owner_id: &str) -> std::result::Result<Arc<RunningWorker>, TransportError> {
        let WorkerBackend::InProcess { host_router } = &self.backend else {
            return Err(TransportError { message: "worker backend mismatch".into(), maybe_delivered: false });
        };
        let mut g = self.running.lock();
        if let Some(w) = g.get(owner_id).filter(|w| !w.stopped.is_set()) {
            return Ok(w.clone());
        }
        if self.stopping.load(Ordering::SeqCst) {
            return Err(TransportError { message: "node is shutting down".into(), maybe_delivered: false });
        }
        let node = self
            .node
            .upgrade()
            .ok_or_else(|| TransportError { message: "node is stopped".into(), maybe_delivered: false })?;
        let worker = spawn_in_process(&node, owner_id, host_router.clone());
        g.insert(owner_id.to_string(), worker.clone());
        Ok(worker)
    }

    /// Returns the in-process [`Worker`] for `owner_id`, starting it if needed.
    pub(crate) fn in_process_worker(&self, owner_id: &str) -> Option<Arc<Worker>> {
        let rw = self.ensure_in_process(owner_id).ok()?;
        match &rw.handle {
            WorkerHandle::InProcess { worker, .. } => Some(worker.clone()),
            WorkerHandle::Process { .. } => None,
        }
    }

    /// Returns all active in-process [`Worker`] handles in deterministic owner-ID order.
    pub(crate) fn in_process_workers(&self) -> Vec<Arc<Worker>> {
        self.running
            .lock()
            .values()
            .filter(|w| !w.stopped.is_set())
            .filter_map(|w| match &w.handle {
                WorkerHandle::InProcess { worker, .. } => Some(worker.clone()),
                WorkerHandle::Process { .. } => None,
            })
            .collect()
    }

    fn mark_dead(&self, owner_id: &str, dead: &Arc<RunningWorker>) {
        dead.terminate();
        let mut g = self.running.lock();
        if g.get(owner_id).is_some_and(|cur| Arc::ptr_eq(cur, dead)) {
            g.remove(owner_id);
        }
        self.lease_cache.retain(|_, e| e.owner_id != owner_id);
    }

    /// Streams an HTTP request to the worker for `owner_id`.
    pub(crate) fn call(
        self: &Arc<Self>,
        owner_id: &str,
        req: Request<Body>,
    ) -> BoxFut<'static, std::result::Result<Response<Body>, TransportError>> {
        let target = match self.running.lock().get(owner_id).filter(|w| !w.stopped.is_set()).cloned() {
            Some(worker) => Ok(worker),
            None => Err(owner_id.to_string()),
        };
        let pool = self.clone();
        Box::pin(async move {
            let worker = match target {
                Ok(w) => w,
                Err(owner) => pool.ensure_worker(&owner).await?,
            };
            let resp = worker.send(&pool.backend, req).await;
            if let Err(te) = &resp
                && !te.maybe_delivered
            {
                pool.mark_dead(&worker.owner_id, &worker);
            }
            resp
        })
    }

    /// Streams an HTTP request to the worker for `owner_id` only if that worker is already running.
    pub(crate) async fn call_if_running(
        self: &Arc<Self>,
        owner_id: &str,
        req: Request<Body>,
    ) -> Option<std::result::Result<Response<Body>, TransportError>> {
        let worker = self.running.lock().get(owner_id).filter(|w| !w.stopped.is_set()).cloned()?;
        let resp = worker.send(&self.backend, req).await;
        if let Err(te) = &resp
            && !te.maybe_delivered
        {
            self.mark_dead(&worker.owner_id, &worker);
        }
        Some(resp)
    }

    async fn ensure_worker(
        self: &Arc<Self>,
        owner_id: &str,
    ) -> std::result::Result<Arc<RunningWorker>, TransportError> {
        if let Some(w) = self.running.lock().get(owner_id).cloned()
            && !w.stopped.is_set()
        {
            return Ok(w);
        }
        if self.stopping.load(Ordering::SeqCst) {
            return Err(TransportError { message: "node is shutting down".into(), maybe_delivered: false });
        }
        if matches!(self.backend, WorkerBackend::InProcess { .. }) {
            return self.ensure_in_process(owner_id);
        }

        let WorkerBackend::Process(p) = &self.backend else { unreachable!() };
        let lock = {
            let mut g = self.start_locks.lock();
            g.entry(owner_id.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
        };
        let _guard = lock.lock().await;
        if let Some(w) = self.running.lock().get(owner_id).cloned()
            && !w.stopped.is_set()
        {
            return Ok(w);
        }
        if self.stopping.load(Ordering::SeqCst) {
            return Err(TransportError { message: "node is shutting down".into(), maybe_delivered: false });
        }
        let node = self
            .node
            .upgrade()
            .ok_or_else(|| TransportError { message: "node is stopped".into(), maybe_delivered: false })?;
        let suffix = node.env.random_hex(6);
        let sock_stem = format!("w-{suffix}");
        let authority: http::uri::Authority = format!("{sock_stem}.local")
            .parse()
            .map_err(|e: http::uri::InvalidUri| TransportError { message: e.to_string(), maybe_delivered: false })?;
        let socket_path = p.runtime_dir.join(format!("{sock_stem}.sock"));
        let worker_id = format!("{}/{suffix}", node.id);
        let clock_seed =
            node.engine.shared.clock.snapshot(Duration::from_millis(node.cfg.worker.engine.clock_sync_max_age_ms));
        let start_draining = node.draining();
        let start_waits_ended = node.engine.shared.waits_ended();
        let start_cfg = WorkerStartConfig {
            owner_id: owner_id.to_string(),
            worker_id,
            socket_path: socket_path.clone(),
            store_url: p.cfg.store_url.clone(),
            disk_cache: p.cfg.disk_cache.clone(),
            clock_seed,
            worker_threads: p.cfg.worker_threads.max(1),
            draining: start_draining,
            waits_ended: start_waits_ended,
            has_peers: node.has_live_peers(),
            cfg: node.cfg.worker.clone(),
        };
        let cgroup = match &p.cgroups {
            Some(mgr) => Some(
                mgr.create_owner_cgroup(owner_id, &suffix)
                    .map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })?,
            ),
            None => None,
        };
        let (mut child, stdin) = self.spawn_child(p, &start_cfg, cgroup.as_ref()).await?;
        let pid = child.id().unwrap_or(0);
        let worker = Arc::new(RunningWorker {
            owner_id: owner_id.to_string(),
            stopped: OnceSignal::new(),
            reaped: OnceSignal::new(),
            handle: WorkerHandle::Process { authority, pid, stdin: Mutex::new(Some(stdin)), cgroup },
        });
        let registered = {
            let mut g = self.running.lock();
            if self.stopping.load(Ordering::SeqCst) {
                None
            } else {
                g.insert(owner_id.to_string(), worker.clone());
                Some((node.draining(), node.engine.shared.waits_ended()))
            }
        };
        let Some((post_draining, post_waits_ended)) = registered else {
            worker.terminate();
            let _ = child.kill().await;
            let _ = std::fs::remove_file(&socket_path);
            if let WorkerHandle::Process { cgroup: Some(cg), .. } = &worker.handle {
                cg.remove();
            }
            return Err(TransportError { message: "node is shutting down".into(), maybe_delivered: false });
        };
        let weak_pool = Arc::downgrade(self);
        let owner = owner_id.to_string();
        let tracked = worker.clone();
        self.env.spawn(async move {
            let status = child.wait().await;
            tracked.terminate();
            let _ = std::fs::remove_file(&socket_path);
            if let WorkerHandle::Process { cgroup: Some(cg), .. } = &tracked.handle {
                cg.remove();
            }
            tracked.reaped.trigger();
            if let Some(pool) = weak_pool.upgrade() {
                pool.mark_dead(&owner, &tracked);
            }
            if let Ok(s) = status
                && !s.success()
            {
                baserunna_util::warn!("worker {owner} (pid {pid}) exited with {s}");
            }
        });
        if ((post_draining && !start_draining) || (post_waits_ended && !start_waits_ended))
            && let Ok(req) = json_post(
                "/internal/v1/worker/control",
                &json!({"draining": post_draining, "end_waits": post_waits_ended}),
            )
        {
            let _ = tokio::time::timeout(Duration::from_secs(2), worker.send(&self.backend, req)).await;
        }
        Ok(worker)
    }

    async fn spawn_child(
        &self,
        p: &ProcessBackend,
        start_cfg: &WorkerStartConfig,
        cgroup: Option<&OwnerCgroup>,
    ) -> std::result::Result<(Child, ChildStdin), TransportError> {
        let mut cmd = Command::new(&p.cfg.worker_bin);
        cmd.arg("worker").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).kill_on_drop(true);
        for key in [
            "BASERUNNA_CLUSTER_SECRET",
            "BASERUNNA_ADMIN_EMAIL",
            "BASERUNNA_ADMIN_PASSWORD",
            "BASERUNNA_GOOGLE_CLIENT_ID",
            "BASERUNNA_GOOGLE_CLIENT_SECRET",
            "BASERUNNA_MAIL_WEBHOOK_URL",
            "BASERUNNA_MAIL_WEBHOOK_TOKEN",
        ] {
            cmd.env_remove(key);
        }
        let mut child = cmd.spawn().map_err(|e| TransportError {
            message: format!("spawn worker {}: {e}", p.cfg.worker_bin.display()),
            maybe_delivered: false,
        })?;
        let init = async {
            if let Some(cg) = cgroup {
                let pid = child.id().ok_or_else(|| "worker exited before cgroup attachment".to_string())?;
                cg.add_pid(pid).map_err(|e| format!("attach worker to cgroup: {e}"))?;
            }
            let mut stdin = child.stdin.take().ok_or_else(|| "worker stdin unavailable".to_string())?;
            let stdout = child.stdout.take().ok_or_else(|| "worker stdout unavailable".to_string())?;
            let mut line = serde_json::to_string(start_cfg).map_err(|e| e.to_string())?;
            line.push('\n');
            stdin.write_all(line.as_bytes()).await.map_err(|e| format!("write worker config: {e}"))?;
            stdin.flush().await.map_err(|e| format!("flush worker config: {e}"))?;
            let mut reader = BufReader::new(stdout);
            let mut ready = String::new();
            match tokio::time::timeout(WORKER_START_TIMEOUT, reader.read_line(&mut ready)).await {
                Ok(Ok(n)) if n > 0 && ready.trim() == "ready" => Ok(stdin),
                Ok(Ok(_)) => Err(format!("worker exited before ready; output: {:?}", ready.trim())),
                Ok(Err(e)) => Err(format!("read worker ready: {e}")),
                Err(_) => Err("worker startup timed out".into()),
            }
        }
        .await;
        match init {
            Ok(stdin) => Ok((child, stdin)),
            Err(message) => {
                let _ = child.kill().await;
                let _ = std::fs::remove_file(&start_cfg.socket_path);
                Err(TransportError { message, maybe_delivered: false })
            }
        }
    }

    /// Returns the active lease holder for `db_id` from the cache or the worker for `owner_id`.
    pub(crate) async fn lease_holder(
        self: &Arc<Self>,
        owner_id: &str,
        db_id: &str,
        open_if_cold: bool,
        allow_query: bool,
    ) -> Option<String> {
        if let Some(entry) = self.lease_cache.get(db_id)
            && (entry.open || !open_if_cold)
        {
            return entry.holder;
        }
        if !allow_query {
            return None;
        }
        let worker = if open_if_cold {
            self.ensure_worker(owner_id).await.ok()?
        } else {
            self.running.lock().get(owner_id).filter(|w| !w.stopped.is_set()).cloned()?
        };
        let path = if open_if_cold {
            format!("/internal/v1/worker/lease/{db_id}?open=1")
        } else {
            format!("/internal/v1/worker/lease/{db_id}")
        };
        let req = Request::get(&path).body(Body::empty()).ok()?;
        let resp = match worker.send(&self.backend, req).await {
            Ok(r) => r,
            Err(te) => {
                if !te.maybe_delivered {
                    self.mark_dead(owner_id, &worker);
                }
                return None;
            }
        };
        let (status, j) = read_json_response(resp).await.ok()?;
        if !status.is_success() {
            return None;
        }
        let open = j["open"].as_bool().unwrap_or(false);
        let holder = j["holder"].as_str().map(str::to_string);
        self.lease_cache.store(
            db_id.to_string(),
            Some(LeaseCacheEntry { owner_id: owner_id.to_string(), open, holder: holder.clone() }),
            tokio::time::Instant::now(),
        );
        holder
    }

    /// Records the latest lease holder reported by a worker response for `db_id`.
    pub(crate) fn record_lease(&self, owner_id: &str, db_id: &str, holder: Option<String>) {
        self.lease_cache.store(
            db_id.to_string(),
            Some(LeaseCacheEntry { owner_id: owner_id.to_string(), open: true, holder }),
            tokio::time::Instant::now(),
        );
    }

    /// Invalidates any cached lease holder entry for `db_id`.
    pub fn forget_lease(&self, db_id: &str) {
        self.lease_cache.remove(db_id);
    }

    /// Returns true if the manifest for `rec` is marked deleted.
    pub(crate) async fn is_db_manifest_deleted(self: &Arc<Self>, rec: &DbRecord) -> Result<bool> {
        let w = self.ensure_worker(&rec.owner_id).await.map_err(|e| Error::unavailable(e.message))?;
        let req = json_post("/internal/v1/worker/is-deleted", rec).map_err(|e| Error::internal(e.message))?;
        let resp = w.send(&self.backend, req).await.map_err(|e| {
            if !e.maybe_delivered {
                self.mark_dead(&rec.owner_id, &w);
            }
            Error::unavailable(e.message)
        })?;
        let (status, j) = read_json_response(resp).await?;
        if !status.is_success() {
            return Err(crate::api::error_from_json(status.as_u16(), &j));
        }
        Ok(j["deleted"].as_bool().unwrap_or(false))
    }

    /// Marks the manifest for `db_id` deleted and drops its handle in the worker for `owner_id`.
    pub(crate) async fn mark_db_deleted(self: &Arc<Self>, owner_id: &str, db_id: &str) -> Result<()> {
        let w = self.ensure_worker(owner_id).await.map_err(|e| Error::unavailable(e.message))?;
        let req = Request::post(format!("/internal/v1/worker/mark-deleted/{db_id}"))
            .body(Body::empty())
            .map_err(|e| Error::internal(e.to_string()))?;
        let resp = w.send(&self.backend, req).await.map_err(|e| {
            if !e.maybe_delivered {
                self.mark_dead(owner_id, &w);
            }
            Error::unavailable(e.message)
        })?;
        let (status, j) = read_json_response(resp).await?;
        if !status.is_success() {
            return Err(crate::api::error_from_json(status.as_u16(), &j));
        }
        self.lease_cache.remove(db_id);
        Ok(())
    }

    /// Blocks new worker spawns and signals running workers to drain and end waits.
    pub(crate) fn begin_stopping(self: &Arc<Self>) {
        self.stopping.store(true, Ordering::SeqCst);
        self.notify_drain(true, true);
    }

    /// Sends updated drain and `end_waits` flags to all running workers.
    pub(crate) fn notify_drain(self: &Arc<Self>, draining: bool, end_waits: bool) {
        let workers: Vec<Arc<RunningWorker>> = self.running.lock().values().cloned().collect();
        if workers.is_empty() {
            return;
        }
        let pool = self.clone();
        self.env.spawn(async move {
            let futs = workers.into_iter().map(|w| {
                let pool = pool.clone();
                async move {
                    if let Ok(req) =
                        json_post("/internal/v1/worker/control", &json!({"draining": draining, "end_waits": end_waits}))
                    {
                        let _ = tokio::time::timeout(Duration::from_secs(2), w.send(&pool.backend, req)).await;
                    }
                }
            });
            let _ = futures_util::future::join_all(futs).await;
        });
    }

    /// Blocks new worker spawns, releases leases in all running workers concurrently, and stops them.
    pub(crate) async fn shutdown(self: &Arc<Self>, per_db: Duration) -> Vec<String> {
        let workers: Vec<Arc<RunningWorker>> = {
            let g = self.running.lock();
            self.stopping.store(true, Ordering::SeqCst);
            g.values().cloned().collect()
        };
        let timeout = per_db.saturating_mul(4).max(Duration::from_secs(3));
        let futs = workers.iter().map(|w| {
            let pool = self.clone();
            let w = w.clone();
            async move {
                let mut released = Vec::new();
                if let Ok(req) = json_post(
                    "/internal/v1/worker/control",
                    &json!({"draining": true, "end_waits": true, "shutdown_per_db_ms": per_db.as_millis() as u64}),
                ) && let Ok(Some(arr)) = tokio::time::timeout(timeout, async {
                    let resp = w.send(&pool.backend, req).await.ok()?;
                    let (status, j) = read_json_response(resp).await.ok()?;
                    status.is_success().then(|| j["released"].as_array().cloned()).flatten()
                })
                .await
                {
                    released.extend(arr.into_iter().filter_map(|v| v.as_str().map(str::to_string)));
                }
                w.terminate();
                if matches!(w.handle, WorkerHandle::Process { .. }) {
                    let _ = tokio::time::timeout(Duration::from_secs(2), w.reaped.wait()).await;
                }
                released
            }
        });
        let released: Vec<String> = futures_util::future::join_all(futs).await.into_iter().flatten().collect();
        self.stop();
        released
    }

    /// Stops the running worker for `owner_id`, if any.
    pub(crate) fn stop_worker(&self, owner_id: &str) {
        let worker = self.running.lock().remove(owner_id);
        if let Some(w) = worker {
            self.mark_dead(owner_id, &w);
        }
    }

    /// Stops all workers and the host callback server, and removes the runtime directory.
    pub(crate) fn stop(&self) {
        let workers: Vec<Arc<RunningWorker>> = {
            let mut g = self.running.lock();
            self.stopping.store(true, Ordering::SeqCst);
            std::mem::take(&mut *g).into_values().collect()
        };
        for w in workers {
            w.terminate();
            if let WorkerHandle::Process { cgroup: Some(cg), .. } = &w.handle {
                cg.kill_and_remove();
            }
        }
        match &self.backend {
            WorkerBackend::InProcess { host_router } => {
                host_router.lock().take();
            }
            WorkerBackend::Process(p) => {
                p.host_shutdown.trigger();
                let _ = std::fs::remove_dir_all(&p.runtime_dir);
            }
        }
    }

    pub(crate) fn prune_cache(&self) {
        self.lease_cache.prune();
        self.start_locks.lock().retain(|_, l| Arc::strong_count(l) > 1);
    }
}

fn spawn_in_process(
    node: &Arc<Node>,
    owner_id: &str,
    host_router: Arc<Mutex<Option<axum::Router>>>,
) -> Arc<RunningWorker> {
    let env = node.env.child();
    let id = format!("{}/{}", node.id, env.random_hex(6));
    let engine = node.engine.fork_shared(env.clone(), node.cfg.worker.engine.clone(), id.clone());
    if node.engine.shared.waits_ended() {
        engine.end_waits();
    }
    let cfg = node.cfg.worker.clone();
    let txns = OpenTxns::new(engine.clone(), cfg.txn_limits(), node.queries.clone());
    let host_weak = Arc::downgrade(node);
    txns.set_peers(Arc::new(move || {
        host_weak.upgrade().map(|n| n.workers().into_iter().map(|w| w.txns.clone()).collect()).unwrap_or_default()
    }));
    let host = Arc::new(WorkerHost::new(HostTransport::InProcess(host_router), node.has_live_peers()));
    let worker = Worker::start(id, owner_id.to_string(), cfg, env, engine, txns, host, node.draining(), false);
    let router = crate::api::worker_router(worker.clone(), Arc::new(OnceSignal::new()));
    Arc::new(RunningWorker {
        owner_id: owner_id.to_string(),
        stopped: OnceSignal::new(),
        reaped: OnceSignal::new(),
        handle: WorkerHandle::InProcess { worker, router: Mutex::new(Some(router)) },
    })
}

fn create_runtime_dir(env: &Env) -> Result<PathBuf> {
    let base = std::env::temp_dir();
    let base = if base.as_os_str().len() > 64 { PathBuf::from("/tmp") } else { base };
    let dir = base.join(format!("br-{}-{}", std::process::id(), env.random_hex(4)));
    std::fs::create_dir_all(&dir).map_err(|e| Error::internal(format!("create runtime dir {}: {e}", dir.display())))?;
    let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
    Ok(dir)
}

/// Entry point for the `baserunna worker` subcommand.
///
/// This function reads a JSON [`WorkerStartConfig`] line from stdin, binds the worker Unix
/// socket, and writes `"ready\n"` to stdout. It serves requests until shutdown or until the
/// parent closes stdin.
pub fn run_worker_main() -> std::result::Result<(), String> {
    let stdin = std::io::stdin();
    let mut reader = std::io::BufReader::new(stdin);
    let mut line = String::new();
    reader.read_line(&mut line).map_err(|e| format!("read worker start config: {e}"))?;
    let start: WorkerStartConfig =
        serde_json::from_str(line.trim()).map_err(|e| format!("parse worker start config: {e}"))?;
    let shutdown = Arc::new(OnceSignal::new());
    let eof_notify = shutdown.clone();
    // Monitor stdin on a dedicated OS thread so parent death forces exit even under Tokio saturation.
    std::thread::Builder::new()
        .name("parent-watch".into())
        .spawn(move || {
            let mut buf = [0u8; 64];
            loop {
                match reader.read(&mut buf) {
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Ok(0) | Err(_) => {
                        eof_notify.trigger();
                        std::thread::sleep(Duration::from_secs(2));
                        std::process::exit(0);
                    }
                    Ok(_) => {}
                }
            }
        })
        .map_err(|e| format!("spawn parent watcher: {e}"))?;

    let rt = if start.worker_threads <= 1 {
        tokio::runtime::Builder::new_current_thread().enable_all().build()
    } else {
        tokio::runtime::Builder::new_multi_thread().worker_threads(start.worker_threads).enable_all().build()
    }
    .map_err(|e| format!("build worker runtime: {e}"))?;
    rt.block_on(run_worker_async(start, shutdown))
}

async fn run_worker_async(mut start: WorkerStartConfig, shutdown: Arc<OnceSignal>) -> std::result::Result<(), String> {
    baserunna_util::log::set_process_node(&start.worker_id);
    // Ignore default SIGTERM and SIGINT termination so the parent server can drain and release leases.
    #[cfg(unix)]
    let _signals = (
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok(),
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).ok(),
    );
    let store = store_from_url(&start.store_url)?;
    if let Some((dir, budget)) = &start.disk_cache {
        let owner_dir = dir.join("owners").join(&start.owner_id);
        let tier = DiskCache::open(&owner_dir, *budget)
            .map_err(|e| format!("open worker disk cache {}: {e}", owner_dir.display()))?;
        start.cfg.engine.local_tier = Some(LocalTier(Arc::new(tier)));
    }
    let env = Arc::new(Env::real());
    let engine = Engine::new(store, env.clone(), start.cfg.engine.clone(), start.worker_id.clone());
    if start.waits_ended {
        engine.end_waits();
    }
    if let Some((now_ms, err_ms)) = start.clock_seed {
        engine.shared.clock.seed(now_ms, err_ms);
    }
    let runtime_dir = start
        .socket_path
        .parent()
        .ok_or_else(|| "worker socket path must include a parent directory".to_string())?
        .to_path_buf();
    let queries = Queries::new(start.cfg.query_concurrency, engine.shared.memory.clone());
    let txns = OpenTxns::new(engine.clone(), start.cfg.txn_limits(), queries);
    let host = Arc::new(WorkerHost::new(HostTransport::Unix(UnixHttpClient::new(runtime_dir)), start.has_peers));
    let worker = Worker::start(
        start.worker_id.clone(),
        start.owner_id.clone(),
        start.cfg,
        env,
        engine,
        txns,
        host,
        start.draining,
        true,
    );
    let app = crate::api::worker_router(worker.clone(), shutdown.clone());
    let _ = std::fs::remove_file(&start.socket_path);
    let listener = UnixListener::bind(&start.socket_path)
        .map_err(|e| format!("bind worker socket {}: {e}", start.socket_path.display()))?;
    {
        let mut out = std::io::stdout().lock();
        out.write_all(b"ready\n").and_then(|_| out.flush()).map_err(|e| format!("signal ready: {e}"))?;
    }
    let shutdown_rx = shutdown.clone();
    let drain_worker = worker.clone();
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_rx.wait().await;
            drain_worker.drain();
            drain_worker.engine.end_waits();
        })
        .await;
    worker.stop();
    let _ = std::fs::remove_file(&start.socket_path);
    served.map_err(|e| e.to_string())
}
