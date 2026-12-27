//! Per-owner worker supervision and the `baserunna worker` entry point.

use crate::cgroup::{CgroupManager, OwnerCgroup};
use crate::cluster::TransportError;
use crate::config::{DiskCacheConfig, ProcessWorkerConfig, WorkerConfig, WorkerMode};
use crate::meta::DbRecord;
use crate::node::Node;
use crate::unix_http::UnixHttpClient;
use crate::worker::{HostTransport, Worker, WorkerHost};
use axum::body::Body;
use baserunna_storage::engine::Engine;
use baserunna_storage::engine::local::{DiskCache, LocalTier};
use baserunna_storage::queries::Queries;
use baserunna_storage::store::{DynStore, FsStore, MemStore};
use baserunna_storage::txns::OpenTxns;
use baserunna_util::env::Env;
use baserunna_util::error::{Error, Result};
use baserunna_util::{BoxFut, TtlCache};
use http::{Request, Response};
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::collections::BTreeMap;
use std::io::{BufRead, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::Notify;
use tokio::time::Instant;
use tower::ServiceExt;

const WORKER_START_TIMEOUT: Duration = Duration::from_secs(10);
const WORKER_CONTROL_TIMEOUT: Duration = Duration::from_secs(2);
const WORKER_EXIT_WAIT: Duration = Duration::from_secs(2);
const EVICT_PER_DB_TIMEOUT: Duration = Duration::from_secs(2);
const SHUTDOWN_MIN_TIMEOUT: Duration = Duration::from_secs(3);
const SHUTDOWN_TIMEOUT_FACTOR: u32 = 4;
const PARENT_WATCH_EXIT_GRACE: Duration = Duration::from_secs(2);
const PARENT_WATCH_BUF_BYTES: usize = 64;

const LEASE_CACHE_MAX_TTL: Duration = Duration::from_secs(1);
const LEASE_CACHE_TTL_DIVISOR: u64 = 4;
const LEASE_CACHE_MAX_ENTRIES: usize = 100_000;

const MAX_TEMP_DIR_LEN: usize = 64;
const RUNTIME_DIR_MODE: u32 = 0o700;
const WORKER_SUFFIX_BYTES: usize = 6;
const RUNTIME_DIR_SUFFIX_BYTES: usize = 4;
const HOST_SOCKET_NAME: &str = "host.sock";
const READY_LINE: &str = "ready";

pub(crate) const ROUTE_WORKER_LEASE: &str = "/internal/v1/worker/lease/{db}";
pub(crate) const ROUTE_WORKER_IS_DELETED: &str = "/internal/v1/worker/is-deleted";
pub(crate) const ROUTE_WORKER_MARK_DELETED: &str = "/internal/v1/worker/mark-deleted/{db}";
pub(crate) const ROUTE_WORKER_CONTROL: &str = "/internal/v1/worker/control";
pub(crate) const ROUTE_HOST_DB_EXISTS: &str = "/internal/v1/host/db-exists/{db}";
pub(crate) const ROUTE_HOST_NOTICE: &str = "/internal/v1/host/notice";
pub(crate) const ROUTE_HOST_EVENTS_BIND: &str = "/internal/v1/host/events/bind/{holder}";

#[derive(Serialize, Deserialize)]
pub(crate) struct LeaseReply {
    pub(crate) open: bool,
    pub(crate) holder: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct DeletedReply {
    pub(crate) deleted: bool,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct DbExistsReply {
    pub(crate) exists: bool,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct WorkerControlRequest {
    #[serde(default)]
    pub(crate) draining: bool,
    #[serde(default)]
    pub(crate) end_waits: bool,
    #[serde(default)]
    pub(crate) only_if_idle: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) shutdown_per_db_ms: Option<u64>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ShutdownReply {
    pub(crate) released: Vec<String>,
    #[serde(default)]
    pub(crate) busy: bool,
}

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

/// JSON configuration written as a single line to a child worker's stdin on startup.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct WorkerStartConfig {
    owner_id: String,
    worker_id: String,
    socket_path: PathBuf,
    store_url: String,
    disk_cache: Option<DiskCacheConfig>,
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

pub(crate) async fn read_json_body<T: DeserializeOwned>(resp: Response<Body>) -> Result<(http::StatusCode, Result<T>)> {
    let status = resp.status();
    let bytes = http_body_util::BodyExt::collect(resp.into_body())
        .await
        .map_err(|e| Error::internal(e.to_string()))?
        .to_bytes();
    if status.is_success() {
        let parsed = serde_json::from_slice(&bytes).map_err(|e| Error::internal(e.to_string()));
        Ok((status, parsed))
    } else {
        let j: Json = serde_json::from_slice(&bytes).unwrap_or(Json::Null);
        Ok((status, Err(crate::api::error_from_json(status.as_u16(), &j))))
    }
}

fn json_post(path: &str, body: &impl Serialize) -> std::result::Result<Request<Body>, TransportError> {
    let bytes =
        serde_json::to_vec(body).map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })?;
    Request::post(path)
        .header("content-type", "application/json")
        .body(Body::from(bytes))
        .map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })
}

fn undelivered(message: impl Into<String>) -> TransportError {
    TransportError { message: message.into(), maybe_delivered: false }
}

enum WorkerHandle {
    InProcess { worker: Arc<Worker>, router: Mutex<Option<axum::Router>> },
    Process { authority: http::uri::Authority, pid: u32, stdin: Mutex<Option<ChildStdin>>, cgroup: Option<OwnerCgroup> },
}

struct RunningWorker {
    owner_id: String,
    stopped: OnceSignal,
    reaped: OnceSignal,
    evicting: AtomicBool,
    active_requests: AtomicUsize,
    last_active: Mutex<Instant>,
    handle: WorkerHandle,
}

impl RunningWorker {
    fn new(owner_id: String, handle: WorkerHandle) -> RunningWorker {
        RunningWorker {
            owner_id,
            stopped: OnceSignal::new(),
            reaped: OnceSignal::new(),
            evicting: AtomicBool::new(false),
            active_requests: AtomicUsize::new(0),
            last_active: Mutex::new(Instant::now()),
            handle,
        }
    }

    fn is_available(&self) -> bool {
        !self.stopped.is_set() && !self.evicting.load(Ordering::SeqCst)
    }

    fn touch(&self) {
        *self.last_active.lock() = Instant::now();
    }

    fn idle_for(&self, timeout: Duration) -> bool {
        Instant::now().saturating_duration_since(*self.last_active.lock()) >= timeout
    }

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

    fn pid(&self) -> Option<u32> {
        match &self.handle {
            WorkerHandle::Process { pid, .. } => Some(*pid),
            WorkerHandle::InProcess { .. } => None,
        }
    }

    fn in_process(&self) -> Option<Arc<Worker>> {
        match &self.handle {
            WorkerHandle::InProcess { worker, .. } => Some(worker.clone()),
            WorkerHandle::Process { .. } => None,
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
                let router = router.lock().clone().ok_or_else(|| undelivered("worker is stopped"))?;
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
                Err(undelivered("worker backend mismatch"))
            }
        }
    }
}

/// Counts an in-flight request or open response stream against a [`RunningWorker`].
struct ActiveWorker {
    worker: Arc<RunningWorker>,
}

impl ActiveWorker {
    fn acquire(worker: Arc<RunningWorker>) -> ActiveWorker {
        worker.active_requests.fetch_add(1, Ordering::SeqCst);
        worker.touch();
        ActiveWorker { worker }
    }
}

impl Drop for ActiveWorker {
    fn drop(&mut self) {
        self.worker.touch();
        self.worker.active_requests.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Keeps an [`ActiveWorker`] guard alive until a streaming response body finishes or drops.
struct TrackedBody {
    inner: Body,
    _active: ActiveWorker,
}

impl http_body::Body for TrackedBody {
    type Data = bytes::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

struct ProcessBackend {
    worker_bin: PathBuf,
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
                let worker_bin = match &cfg.worker_bin {
                    Some(path) => path.clone(),
                    None => std::env::current_exe()
                        .map_err(|e| Error::internal(format!("cannot locate baserunna binary: {e}")))?,
                };
                let cgroups = CgroupManager::init(&cfg.cgroups)?;
                let runtime_dir = create_runtime_dir(env)?;
                let client = UnixHttpClient::new(runtime_dir.clone());
                WorkerBackend::Process(ProcessBackend {
                    worker_bin,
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
        let lease_ttl = Duration::from_millis(lease_ms / LEASE_CACHE_TTL_DIVISOR).min(LEASE_CACHE_MAX_TTL);
        Arc::new(WorkerPool {
            node,
            env,
            stopping: AtomicBool::new(false),
            running: Mutex::new(BTreeMap::new()),
            start_locks: Mutex::new(BTreeMap::new()),
            lease_cache: TtlCache::new(lease_ttl, LEASE_CACHE_MAX_ENTRIES),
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
                let path = p.runtime_dir.join(HOST_SOCKET_NAME);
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
        self.active_worker(owner_id).and_then(|w| w.pid())
    }

    /// Returns the number of running workers.
    pub fn worker_count(&self) -> usize {
        self.running.lock().values().filter(|w| !w.stopped.is_set()).count()
    }

    /// Returns the OS PIDs of all running worker processes.
    pub fn worker_pids(&self) -> Vec<u32> {
        self.running.lock().values().filter(|w| !w.stopped.is_set()).filter_map(|w| w.pid()).collect()
    }

    /// Returns the runtime directory holding Unix sockets in process mode.
    #[doc(hidden)]
    pub fn runtime_dir(&self) -> Option<&Path> {
        match &self.backend {
            WorkerBackend::Process(p) => Some(&p.runtime_dir),
            WorkerBackend::InProcess { .. } => None,
        }
    }

    /// Returns the in-process [`Worker`] for `owner_id`, starting it if needed.
    pub(crate) fn in_process_worker(&self, owner_id: &str) -> Option<Arc<Worker>> {
        self.ensure_in_process(owner_id).ok()?.in_process()
    }

    /// Returns all active in-process [`Worker`] handles in deterministic owner-ID order.
    pub(crate) fn in_process_workers(&self) -> Vec<Arc<Worker>> {
        self.running.lock().values().filter(|w| !w.stopped.is_set()).filter_map(|w| w.in_process()).collect()
    }

    fn active_worker(&self, owner_id: &str) -> Option<Arc<RunningWorker>> {
        self.running.lock().get(owner_id).filter(|w| w.is_available()).cloned()
    }

    fn acquire_active(&self, owner_id: &str) -> Option<ActiveWorker> {
        let g = self.running.lock();
        let worker = g.get(owner_id).filter(|w| w.is_available())?;
        Some(ActiveWorker::acquire(worker.clone()))
    }

    fn start_lock(&self, owner_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.start_locks
            .lock()
            .entry(owner_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    fn mark_dead(&self, owner_id: &str, dead: &Arc<RunningWorker>) {
        dead.terminate();
        let mut g = self.running.lock();
        if g.get(owner_id).is_some_and(|cur| Arc::ptr_eq(cur, dead)) {
            g.remove(owner_id);
        }
        self.lease_cache.retain(|_, e| e.owner_id != owner_id);
    }

    async fn send_to(
        &self,
        active: ActiveWorker,
        req: Request<Body>,
    ) -> std::result::Result<Response<Body>, TransportError> {
        match active.worker.send(&self.backend, req).await {
            Ok(resp) => Ok(resp.map(|inner| Body::new(TrackedBody { inner, _active: active }))),
            Err(te) => {
                if !te.maybe_delivered {
                    self.mark_dead(&active.worker.owner_id, &active.worker);
                }
                Err(te)
            }
        }
    }

    async fn rpc_json<T: DeserializeOwned>(self: &Arc<Self>, owner_id: &str, req: Request<Body>) -> Result<T> {
        let active = self.ensure_active(owner_id).await.map_err(|e| Error::unavailable(e.message))?;
        let resp = self.send_to(active, req).await.map_err(|e| Error::unavailable(e.message))?;
        read_json_body::<T>(resp).await?.1
    }

    /// Streams an HTTP request to the worker for `owner_id`.
    pub(crate) fn call(
        self: &Arc<Self>,
        owner_id: &str,
        req: Request<Body>,
    ) -> BoxFut<'static, std::result::Result<Response<Body>, TransportError>> {
        let target = self.acquire_active(owner_id).ok_or_else(|| owner_id.to_string());
        let pool = self.clone();
        Box::pin(async move {
            let active = match target {
                Ok(a) => a,
                Err(owner) => pool.ensure_active(&owner).await?,
            };
            pool.send_to(active, req).await
        })
    }

    /// Streams an HTTP request to the worker for `owner_id` only if that worker is already running.
    pub(crate) async fn call_if_running(
        self: &Arc<Self>,
        owner_id: &str,
        req: Request<Body>,
    ) -> Option<std::result::Result<Response<Body>, TransportError>> {
        let active = self.acquire_active(owner_id)?;
        Some(self.send_to(active, req).await)
    }

    fn ensure_in_process(&self, owner_id: &str) -> std::result::Result<Arc<RunningWorker>, TransportError> {
        let WorkerBackend::InProcess { host_router } = &self.backend else {
            return Err(undelivered("worker backend mismatch"));
        };
        let mut g = self.running.lock();
        if let Some(w) = g.get(owner_id).filter(|w| w.is_available()) {
            w.touch();
            return Ok(w.clone());
        }
        if self.stopping.load(Ordering::SeqCst) {
            return Err(undelivered("node is shutting down"));
        }
        let node = self.node.upgrade().ok_or_else(|| undelivered("node is stopped"))?;
        let worker = spawn_in_process(&node, owner_id, host_router.clone());
        g.insert(owner_id.to_string(), worker.clone());
        Ok(worker)
    }

    async fn ensure_active(self: &Arc<Self>, owner_id: &str) -> std::result::Result<ActiveWorker, TransportError> {
        if let Some(a) = self.acquire_active(owner_id) {
            return Ok(a);
        }
        if self.stopping.load(Ordering::SeqCst) {
            return Err(undelivered("node is shutting down"));
        }
        let lock = self.start_lock(owner_id);
        let _guard = lock.lock().await;
        if let Some(a) = self.acquire_active(owner_id) {
            return Ok(a);
        }
        if self.stopping.load(Ordering::SeqCst) {
            return Err(undelivered("node is shutting down"));
        }
        match &self.backend {
            WorkerBackend::InProcess { host_router } => {
                let node = self.node.upgrade().ok_or_else(|| undelivered("node is stopped"))?;
                let worker = spawn_in_process(&node, owner_id, host_router.clone());
                let mut g = self.running.lock();
                if self.stopping.load(Ordering::SeqCst) {
                    worker.terminate();
                    return Err(undelivered("node is shutting down"));
                }
                g.insert(owner_id.to_string(), worker.clone());
                Ok(ActiveWorker::acquire(worker))
            }
            WorkerBackend::Process(p) => self.spawn_process_worker_locked(p, owner_id).await,
        }
    }

    async fn spawn_process_worker_locked(
        self: &Arc<Self>,
        p: &ProcessBackend,
        owner_id: &str,
    ) -> std::result::Result<ActiveWorker, TransportError> {
        let node = self.node.upgrade().ok_or_else(|| undelivered("node is stopped"))?;
        let suffix = node.env.random_hex(WORKER_SUFFIX_BYTES);
        let sock_stem = format!("w-{suffix}");
        let authority = UnixHttpClient::authority(&sock_stem)?;
        let socket_path = p.runtime_dir.join(format!("{sock_stem}.sock"));
        let start_cfg = build_start_config(&node, p, owner_id, &suffix, socket_path.clone());
        let cgroup = p
            .cgroups
            .as_ref()
            .map(|mgr| mgr.create_owner_cgroup(owner_id, &suffix).map_err(|e| undelivered(e.to_string())))
            .transpose()?;
        let (mut child, stdin) = spawn_child(p, &start_cfg, cgroup.as_ref()).await?;
        let pid = child.id().unwrap_or(0);
        let worker = Arc::new(RunningWorker::new(
            owner_id.to_string(),
            WorkerHandle::Process { authority, pid, stdin: Mutex::new(Some(stdin)), cgroup },
        ));
        let registered = {
            let mut g = self.running.lock();
            (!self.stopping.load(Ordering::SeqCst)).then(|| {
                g.insert(owner_id.to_string(), worker.clone());
                (ActiveWorker::acquire(worker.clone()), node.draining(), node.engine.shared.waits_ended())
            })
        };
        let Some((active, post_draining, post_waits_ended)) = registered else {
            worker.terminate();
            let _ = child.kill().await;
            let _ = std::fs::remove_file(&socket_path);
            if let WorkerHandle::Process { cgroup: Some(cg), .. } = &worker.handle {
                cg.remove();
            }
            return Err(undelivered("node is shutting down"));
        };
        self.spawn_reaper(child, worker.clone(), socket_path, pid);
        if (post_draining && !start_cfg.draining) || (post_waits_ended && !start_cfg.waits_ended) {
            let ctrl = WorkerControlRequest {
                draining: post_draining,
                end_waits: post_waits_ended,
                only_if_idle: false,
                shutdown_per_db_ms: None,
            };
            if let Ok(req) = json_post(ROUTE_WORKER_CONTROL, &ctrl) {
                let _ = tokio::time::timeout(WORKER_CONTROL_TIMEOUT, worker.send(&self.backend, req)).await;
            }
        }
        Ok(active)
    }

    fn spawn_reaper(self: &Arc<Self>, mut child: Child, tracked: Arc<RunningWorker>, socket_path: PathBuf, pid: u32) {
        let weak_pool = Arc::downgrade(self);
        self.env.spawn(async move {
            let status = child.wait().await;
            tracked.terminate();
            let _ = std::fs::remove_file(&socket_path);
            if let WorkerHandle::Process { cgroup: Some(cg), .. } = &tracked.handle {
                cg.remove();
            }
            tracked.reaped.trigger();
            if let Some(pool) = weak_pool.upgrade() {
                pool.mark_dead(&tracked.owner_id, &tracked);
            }
            if let Ok(s) = status
                && !s.success()
            {
                baserunna_util::warn!("worker {} (pid {pid}) exited with {s}", tracked.owner_id);
            }
        });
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
        let active =
            if open_if_cold { self.ensure_active(owner_id).await.ok()? } else { self.acquire_active(owner_id)? };
        let path = match open_if_cold {
            true => format!("/internal/v1/worker/lease/{db_id}?open=1"),
            false => format!("/internal/v1/worker/lease/{db_id}"),
        };
        let req = Request::get(&path).body(Body::empty()).ok()?;
        let resp = self.send_to(active, req).await.ok()?;
        let reply = read_json_body::<LeaseReply>(resp).await.ok()?.1.ok()?;
        self.lease_cache.store(
            db_id.to_string(),
            Some(LeaseCacheEntry { owner_id: owner_id.to_string(), open: reply.open, holder: reply.holder.clone() }),
            Instant::now(),
        );
        reply.holder
    }

    /// Records the latest lease holder reported by a worker response for `db_id`.
    pub(crate) fn record_lease(&self, owner_id: &str, db_id: &str, holder: Option<String>) {
        self.lease_cache.store(
            db_id.to_string(),
            Some(LeaseCacheEntry { owner_id: owner_id.to_string(), open: true, holder }),
            Instant::now(),
        );
    }

    /// Invalidates any cached lease holder entry for `db_id`.
    pub fn forget_lease(&self, db_id: &str) {
        self.lease_cache.remove(db_id);
    }

    /// Returns true if the manifest for `rec` is marked deleted.
    pub(crate) async fn is_db_manifest_deleted(self: &Arc<Self>, rec: &DbRecord) -> Result<bool> {
        let req = json_post(ROUTE_WORKER_IS_DELETED, rec).map_err(|e| Error::internal(e.message))?;
        Ok(self.rpc_json::<DeletedReply>(&rec.owner_id, req).await?.deleted)
    }

    /// Marks the manifest for `db_id` deleted and drops its handle in the worker for `owner_id`.
    pub(crate) async fn mark_db_deleted(self: &Arc<Self>, owner_id: &str, db_id: &str) -> Result<()> {
        let active = self.ensure_active(owner_id).await.map_err(|e| Error::unavailable(e.message))?;
        let req = Request::post(format!("/internal/v1/worker/mark-deleted/{db_id}"))
            .body(Body::empty())
            .map_err(|e| Error::internal(e.to_string()))?;
        let resp = self.send_to(active, req).await.map_err(|e| Error::unavailable(e.message))?;
        if !resp.status().is_success() {
            let _ = read_json_body::<Json>(resp).await?.1?;
        }
        self.lease_cache.remove(db_id);
        Ok(())
    }

    /// Stops workers that have been idle for at least `idle_ms`, releasing their leases first.
    pub(crate) fn evict_idle(self: &Arc<Self>, idle_ms: u64) {
        if self.stopping.load(Ordering::SeqCst) {
            return;
        }
        let effective_ms = if baserunna_util::buggify::buggify() { 0 } else { idle_ms };
        let timeout = Duration::from_millis(effective_ms);
        let candidates: Vec<(String, Arc<RunningWorker>)> = {
            let g = self.running.lock();
            g.iter()
                .filter(|(_, w)| {
                    w.is_available() && w.active_requests.load(Ordering::SeqCst) == 0 && w.idle_for(timeout)
                })
                .map(|(owner, w)| (owner.clone(), w.clone()))
                .collect()
        };
        for (owner_id, worker) in candidates {
            let pool = self.clone();
            self.env.spawn(async move {
                pool.evict_worker(owner_id, worker, timeout).await;
            });
        }
    }

    async fn evict_worker(self: Arc<Self>, owner_id: String, worker: Arc<RunningWorker>, timeout: Duration) {
        let lock = self.start_lock(&owner_id);
        let _guard = lock.lock().await;
        {
            let g = self.running.lock();
            if self.stopping.load(Ordering::SeqCst) {
                return;
            }
            let still_idle = g.get(&owner_id).is_some_and(|cur| Arc::ptr_eq(cur, &worker))
                && worker.is_available()
                && worker.active_requests.load(Ordering::SeqCst) == 0
                && worker.idle_for(timeout);
            if !still_idle {
                return;
            }
            worker.evicting.store(true, Ordering::SeqCst);
        }

        let rpc_timeout = EVICT_PER_DB_TIMEOUT.saturating_mul(SHUTDOWN_TIMEOUT_FACTOR).max(SHUTDOWN_MIN_TIMEOUT);
        let ctrl = WorkerControlRequest {
            draining: false,
            end_waits: false,
            only_if_idle: true,
            shutdown_per_db_ms: Some(EVICT_PER_DB_TIMEOUT.as_millis() as u64),
        };
        let reply = match json_post(ROUTE_WORKER_CONTROL, &ctrl) {
            Ok(req) => tokio::time::timeout(rpc_timeout, async {
                let resp = worker.send(&self.backend, req).await.ok()?;
                read_json_body::<ShutdownReply>(resp).await.ok()?.1.ok()
            })
            .await
            .ok()
            .flatten(),
            Err(_) => None,
        };
        if reply.is_some_and(|r| r.busy) {
            let _g = self.running.lock();
            worker.touch();
            worker.evicting.store(false, Ordering::SeqCst);
            return;
        }
        self.mark_dead(&owner_id, &worker);
        if matches!(worker.handle, WorkerHandle::Process { .. }) {
            let _ = tokio::time::timeout(WORKER_EXIT_WAIT, worker.reaped.wait()).await;
            if !worker.reaped.is_set()
                && let WorkerHandle::Process { cgroup: Some(cg), .. } = &worker.handle
            {
                cg.kill_and_remove();
            }
        }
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
            let ctrl = WorkerControlRequest { draining, end_waits, only_if_idle: false, shutdown_per_db_ms: None };
            let futs = workers.into_iter().map(|w| {
                let pool = pool.clone();
                let req = json_post(ROUTE_WORKER_CONTROL, &ctrl);
                async move {
                    if let Ok(req) = req {
                        let _ = tokio::time::timeout(WORKER_CONTROL_TIMEOUT, w.send(&pool.backend, req)).await;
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
        let timeout = per_db.saturating_mul(SHUTDOWN_TIMEOUT_FACTOR).max(SHUTDOWN_MIN_TIMEOUT);
        let ctrl = WorkerControlRequest {
            draining: true,
            end_waits: true,
            only_if_idle: false,
            shutdown_per_db_ms: Some(per_db.as_millis() as u64),
        };
        let futs = workers.iter().map(|w| {
            let pool = self.clone();
            let w = w.clone();
            let req = json_post(ROUTE_WORKER_CONTROL, &ctrl);
            async move {
                let released = match req {
                    Ok(req) => tokio::time::timeout(timeout, async {
                        let resp = w.send(&pool.backend, req).await.ok()?;
                        read_json_body::<ShutdownReply>(resp).await.ok()?.1.ok().map(|r| r.released)
                    })
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default(),
                    Err(_) => Vec::new(),
                };
                w.terminate();
                if matches!(w.handle, WorkerHandle::Process { .. }) {
                    let _ = tokio::time::timeout(WORKER_EXIT_WAIT, w.reaped.wait()).await;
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

fn build_start_config(
    node: &Node,
    p: &ProcessBackend,
    owner_id: &str,
    suffix: &str,
    socket_path: PathBuf,
) -> WorkerStartConfig {
    let clock_seed =
        node.engine.shared.clock.snapshot(Duration::from_millis(node.cfg.worker.engine.clock_sync_max_age_ms));
    WorkerStartConfig {
        owner_id: owner_id.to_string(),
        worker_id: format!("{}/{suffix}", node.id),
        socket_path,
        store_url: p.cfg.store_url.clone(),
        disk_cache: p.cfg.disk_cache.clone(),
        clock_seed,
        worker_threads: p.cfg.worker_threads.max(1),
        draining: node.draining(),
        waits_ended: node.engine.shared.waits_ended(),
        has_peers: node.has_live_peers(),
        cfg: node.cfg.worker.clone(),
    }
}

async fn spawn_child(
    p: &ProcessBackend,
    start_cfg: &WorkerStartConfig,
    cgroup: Option<&OwnerCgroup>,
) -> std::result::Result<(Child, ChildStdin), TransportError> {
    let mut cmd = Command::new(&p.worker_bin);
    cmd.arg("worker").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).kill_on_drop(true);
    for (key, _) in std::env::vars_os() {
        if key.to_str().is_some_and(should_strip_worker_env) {
            cmd.env_remove(key);
        }
    }
    let mut child = cmd.spawn().map_err(|e| undelivered(format!("spawn worker {}: {e}", p.worker_bin.display())))?;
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
        let mut ready = String::new();
        match tokio::time::timeout(WORKER_START_TIMEOUT, BufReader::new(stdout).read_line(&mut ready)).await {
            Ok(Ok(n)) if n > 0 && ready.trim() == READY_LINE => Ok(stdin),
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
            Err(undelivered(message))
        }
    }
}

fn spawn_in_process(
    node: &Arc<Node>,
    owner_id: &str,
    host_router: Arc<Mutex<Option<axum::Router>>>,
) -> Arc<RunningWorker> {
    let env = node.env.child();
    let id = format!("{}/{}", node.id, env.random_hex(WORKER_SUFFIX_BYTES));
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
    Arc::new(RunningWorker::new(
        owner_id.to_string(),
        WorkerHandle::InProcess { worker, router: Mutex::new(Some(router)) },
    ))
}

fn create_runtime_dir(env: &Env) -> Result<PathBuf> {
    let base = std::env::temp_dir();
    let base = if base.as_os_str().len() > MAX_TEMP_DIR_LEN { PathBuf::from("/tmp") } else { base };
    let dir = base.join(format!("br-{}-{}", std::process::id(), env.random_hex(RUNTIME_DIR_SUFFIX_BYTES)));
    std::fs::create_dir_all(&dir).map_err(|e| Error::internal(format!("create runtime dir {}: {e}", dir.display())))?;
    let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(RUNTIME_DIR_MODE));
    Ok(dir)
}

/// Entry point for the `baserunna worker` subcommand.
///
/// This function reads a JSON [`WorkerStartConfig`] line from stdin, binds the worker Unix
/// socket, and writes `"ready\n"` to stdout. It serves requests until shutdown or until the
/// parent closes stdin.
pub fn run_worker_main() -> std::result::Result<(), String> {
    let mut reader = std::io::BufReader::new(std::io::stdin());
    let mut line = String::new();
    reader.read_line(&mut line).map_err(|e| format!("read worker start config: {e}"))?;
    let start: WorkerStartConfig =
        serde_json::from_str(line.trim()).map_err(|e| format!("parse worker start config: {e}"))?;
    let shutdown = Arc::new(OnceSignal::new());
    spawn_parent_watcher(reader, shutdown.clone())?;
    let rt = if start.worker_threads <= 1 {
        tokio::runtime::Builder::new_current_thread().enable_all().build()
    } else {
        tokio::runtime::Builder::new_multi_thread().worker_threads(start.worker_threads).enable_all().build()
    }
    .map_err(|e| format!("build worker runtime: {e}"))?;
    rt.block_on(run_worker_async(start, shutdown))
}

fn spawn_parent_watcher(
    mut reader: std::io::BufReader<std::io::Stdin>,
    shutdown: Arc<OnceSignal>,
) -> std::result::Result<(), String> {
    // Monitor stdin on a dedicated OS thread so parent death forces exit even under Tokio saturation.
    std::thread::Builder::new()
        .name("parent-watch".into())
        .spawn(move || {
            let mut buf = [0u8; PARENT_WATCH_BUF_BYTES];
            loop {
                match reader.read(&mut buf) {
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Ok(0) | Err(_) => {
                        shutdown.trigger();
                        std::thread::sleep(PARENT_WATCH_EXIT_GRACE);
                        std::process::exit(0);
                    }
                    Ok(_) => {}
                }
            }
        })
        .map(|_| ())
        .map_err(|e| format!("spawn parent watcher: {e}"))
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
    if let Some(dc) = &start.disk_cache {
        let owner_dir = dc.dir.join("owners").join(&start.owner_id);
        let tier = DiskCache::open(&owner_dir, dc.max_bytes)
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
        writeln!(out, "{READY_LINE}").and_then(|_| out.flush()).map_err(|e| format!("signal ready: {e}"))?;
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

fn should_strip_worker_env(name: &str) -> bool {
    name.starts_with("BASERUNNA_")
        && name != baserunna_util::log::LOG_LEVEL_ENV
        && name != baserunna_util::log::LOG_FORMAT_ENV
}
