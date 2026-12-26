//! Out-of-process owner workers communicating over local Unix domain sockets.

use crate::api::ForwardedBind;
use crate::cluster::TransportError;
use crate::meta::DbRecord;
use crate::node::Node;
use crate::worker::{NOTICE_TIMEOUT, Worker, WorkerConfig, WorkerHost};
use axum::body::Body;
use baserunna_storage::engine::Engine;
use baserunna_storage::engine::local::{DiskCache, LocalTier};
use baserunna_storage::store::{DynStore, FsStore, MemStore};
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

/// Sticky one-shot signal backed by an atomic flag and a [`Notify`].
pub(crate) struct Latch {
    set: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn new() -> Latch {
        Latch { set: AtomicBool::new(false), notify: Notify::new() }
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

/// Default TTL for the server's cached per-database lease holder hint in process mode.
const LEASE_CACHE_TTL: Duration = Duration::from_secs(1);

/// Configuration for running owner workers in separate OS processes.
#[derive(Clone, Debug)]
pub struct ProcessWorkersConfig {
    /// Executable path invoked as `<worker_bin> worker`.
    pub worker_bin: PathBuf,
    /// Object store URL opened by each worker (`fs:...`, `s3://...`, `gs://...`).
    pub store_url: String,
    /// Optional local disk cache root directory and per-owner budget in bytes.
    pub disk_cache: Option<(PathBuf, u64)>,
    /// Tokio worker threads per owner process.
    pub worker_threads: usize,
}

/// JSON configuration written as one line to a child worker's stdin on startup.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct WorkerStartConfig {
    owner_id: String,
    worker_id: String,
    socket_path: PathBuf,
    host_socket_path: PathBuf,
    store_url: String,
    disk_cache: Option<(PathBuf, u64)>,
    clock_seed: Option<(u64, u64)>,
    worker_threads: usize,
    draining: bool,
    waits_ended: bool,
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
        Err(format!("unsupported store {url:?} (build with the `cloud` feature)"))
    }
}

/// Wrapper around [`TokioIo<UnixStream>`] implementing hyper's [`Connection`] trait.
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

/// Pooled HTTP/1.1 client over local Unix domain sockets inside one runtime directory.
#[derive(Clone)]
struct UnixHttpClient {
    client: Client<UnixConnector, Body>,
}

impl UnixHttpClient {
    fn new(dir: PathBuf) -> UnixHttpClient {
        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(30))
            .build(UnixConnector { dir });
        UnixHttpClient { client }
    }

    async fn call(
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

    async fn post_json<T: Serialize>(
        &self,
        authority: &http::uri::Authority,
        path: &str,
        body: &T,
    ) -> std::result::Result<Response<Body>, TransportError> {
        let bytes =
            serde_json::to_vec(body).map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })?;
        let req = Request::post(path)
            .header("content-type", "application/json")
            .body(Body::from(bytes))
            .map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })?;
        self.call(authority, req).await
    }
}

async fn read_json_response(resp: Response<Body>) -> Result<(http::StatusCode, Json)> {
    let status = resp.status();
    let bytes = http_body_util::BodyExt::collect(resp.into_body())
        .await
        .map_err(|e| Error::internal(e.to_string()))?
        .to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Json::Null);
    Ok((status, json))
}

struct RunningWorker {
    owner_id: String,
    authority: http::uri::Authority,
    pid: u32,
    stdin: Mutex<Option<ChildStdin>>,
    exited: Latch,
}

impl RunningWorker {
    fn close_stdin(&self) {
        self.stdin.lock().take();
    }
}

#[derive(Clone)]
struct LeaseCacheEntry {
    owner_id: String,
    open: bool,
    holder: String,
}

/// Manages per-owner child worker processes for a [`Node`].
pub struct ProcessWorkers {
    cfg: ProcessWorkersConfig,
    runtime_dir: PathBuf,
    host_socket_path: PathBuf,
    client: UnixHttpClient,
    node: Weak<Node>,
    env: Arc<Env>,
    stopping: AtomicBool,
    running: Mutex<BTreeMap<String, Arc<RunningWorker>>>,
    start_locks: Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
    lease_cache: TtlCache<String, LeaseCacheEntry>,
    host_shutdown: Arc<Latch>,
}

impl ProcessWorkers {
    /// Creates a runtime directory, starts the host callback Unix socket server, and returns the pool.
    pub(crate) fn start(node: &Arc<Node>, cfg: ProcessWorkersConfig) -> Result<Arc<ProcessWorkers>> {
        let runtime_dir = create_runtime_dir(&node.env)?;
        let host_socket_path = runtime_dir.join("host.sock");
        let listener = UnixListener::bind(&host_socket_path)
            .map_err(|e| Error::internal(format!("bind host socket {}: {e}", host_socket_path.display())))?;
        let host_shutdown = Arc::new(Latch::new());
        let shutdown_rx = host_shutdown.clone();
        let router = crate::api::host_router(node.clone());
        node.env.spawn(async move {
            let _ = axum::serve(listener, router).with_graceful_shutdown(async move { shutdown_rx.wait().await }).await;
        });
        let client = UnixHttpClient::new(runtime_dir.clone());
        let lease_ttl = Duration::from_millis(node.cfg.engine.lease_ms / 4).min(LEASE_CACHE_TTL);
        Ok(Arc::new(ProcessWorkers {
            cfg,
            runtime_dir,
            host_socket_path,
            client,
            node: Arc::downgrade(node),
            env: node.env.clone(),
            stopping: AtomicBool::new(false),
            running: Mutex::new(BTreeMap::new()),
            start_locks: Mutex::new(BTreeMap::new()),
            lease_cache: TtlCache::new(lease_ttl, 100_000),
            host_shutdown,
        }))
    }

    /// Returns true if a worker process for `owner_id` is currently running.
    pub(crate) fn is_running(&self, owner_id: &str) -> bool {
        self.running.lock().get(owner_id).is_some_and(|w| !w.exited.is_set())
    }

    /// Returns the OS PID of the running worker for `owner_id`, if any.
    pub fn worker_pid(&self, owner_id: &str) -> Option<u32> {
        self.running.lock().get(owner_id).filter(|w| !w.exited.is_set()).map(|w| w.pid)
    }

    /// Returns the number of currently running worker processes.
    pub fn worker_count(&self) -> usize {
        self.running.lock().values().filter(|w| !w.exited.is_set()).count()
    }

    /// Returns the OS PIDs of all currently running worker processes.
    pub fn running_pids(&self) -> Vec<u32> {
        self.running.lock().values().filter(|w| !w.exited.is_set()).map(|w| w.pid).collect()
    }

    /// Returns the runtime directory holding Unix sockets for this node.
    pub fn runtime_dir(&self) -> &Path {
        &self.runtime_dir
    }

    fn mark_dead(&self, owner_id: &str, dead: &Arc<RunningWorker>) {
        dead.exited.trigger();
        dead.close_stdin();
        let mut g = self.running.lock();
        if g.get(owner_id).is_some_and(|cur| Arc::ptr_eq(cur, dead)) {
            g.remove(owner_id);
        }
        self.lease_cache.retain(|_, e| e.owner_id != owner_id);
    }

    /// Streams an HTTP request to `owner_id`'s child worker process over its Unix socket.
    pub(crate) fn call(
        self: &Arc<Self>,
        owner_id: &str,
        mut req: Request<Body>,
    ) -> BoxFut<'static, std::result::Result<Response<Body>, TransportError>> {
        req.extensions_mut().clear();
        let target = match self.running.lock().get(owner_id).filter(|w| !w.exited.is_set()).cloned() {
            Some(worker) => Ok(worker),
            None => Err(owner_id.to_string()),
        };
        let pool = self.clone();
        Box::pin(async move {
            let worker = match target {
                Ok(w) => w,
                Err(owner) => pool.ensure_worker(&owner).await?,
            };
            let resp = pool.client.call(&worker.authority, req).await;
            if let Err(te) = &resp
                && !te.maybe_delivered
            {
                pool.mark_dead(&worker.owner_id, &worker);
            }
            resp
        })
    }

    async fn ensure_worker(&self, owner_id: &str) -> std::result::Result<Arc<RunningWorker>, TransportError> {
        if let Some(w) = self.running.lock().get(owner_id).cloned()
            && !w.exited.is_set()
        {
            return Ok(w);
        }
        if self.stopping.load(Ordering::SeqCst) {
            return Err(TransportError { message: "node is shutting down".into(), maybe_delivered: false });
        }
        let lock = {
            let mut g = self.start_locks.lock();
            g.entry(owner_id.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
        };
        struct LockCleanup<'a> {
            locks: &'a Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
            owner_id: &'a str,
            lock: &'a Arc<tokio::sync::Mutex<()>>,
        }
        impl Drop for LockCleanup<'_> {
            fn drop(&mut self) {
                let mut g = self.locks.lock();
                if g.get(self.owner_id).is_some_and(|cur| Arc::ptr_eq(cur, self.lock) && Arc::strong_count(cur) == 2) {
                    g.remove(self.owner_id);
                }
            }
        }
        let _cleanup = LockCleanup { locks: &self.start_locks, owner_id, lock: &lock };
        let _guard = lock.lock().await;
        if let Some(w) = self.running.lock().get(owner_id).cloned()
            && !w.exited.is_set()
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
        let socket_path = self.runtime_dir.join(format!("{sock_stem}.sock"));
        let worker_id = format!("{}/{suffix}", node.id);
        let clock_seed =
            node.engine.shared.clock.snapshot(Duration::from_millis(node.cfg.engine.clock_sync_max_age_ms));
        let start_draining = node.draining();
        let start_waits_ended = node.engine.shared.waits_ended();
        let start_cfg = WorkerStartConfig {
            owner_id: owner_id.to_string(),
            worker_id,
            socket_path: socket_path.clone(),
            host_socket_path: self.host_socket_path.clone(),
            store_url: self.cfg.store_url.clone(),
            disk_cache: self.cfg.disk_cache.clone(),
            clock_seed,
            worker_threads: self.cfg.worker_threads.max(1),
            draining: start_draining,
            waits_ended: start_waits_ended,
            cfg: WorkerConfig::from_node(&node.cfg),
        };
        let (mut child, stdin) = self.spawn_child(&start_cfg).await?;
        let pid = child.id().unwrap_or(0);
        let worker = Arc::new(RunningWorker {
            owner_id: owner_id.to_string(),
            authority,
            pid,
            stdin: Mutex::new(Some(stdin)),
            exited: Latch::new(),
        });
        let (post_draining, post_waits_ended) = {
            let mut g = self.running.lock();
            if self.stopping.load(Ordering::SeqCst) {
                worker.close_stdin();
                let _ = child.start_kill();
                let _ = std::fs::remove_file(&socket_path);
                return Err(TransportError { message: "node is shutting down".into(), maybe_delivered: false });
            }
            g.insert(owner_id.to_string(), worker.clone());
            (node.draining(), node.engine.shared.waits_ended())
        };
        let weak_node = Arc::downgrade(&node);
        let owner = owner_id.to_string();
        let tracked = worker.clone();
        self.env.spawn(async move {
            let status = child.wait().await;
            tracked.exited.trigger();
            tracked.close_stdin();
            let _ = std::fs::remove_file(&socket_path);
            if let Some(n) = weak_node.upgrade()
                && let Some(pool) = n.process_workers()
            {
                pool.mark_dead(&owner, &tracked);
            }
            if let Ok(s) = status
                && !s.success()
            {
                baserunna_util::warn!("worker {owner} (pid {pid}) exited with {s}");
            }
        });
        if (post_draining && !start_draining) || (post_waits_ended && !start_waits_ended) {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                self.client.post_json(
                    &worker.authority,
                    "/internal/v1/worker/drain",
                    &json!({"draining": post_draining, "end_waits": post_waits_ended}),
                ),
            )
            .await;
        }
        Ok(worker)
    }

    async fn spawn_child(
        &self,
        start_cfg: &WorkerStartConfig,
    ) -> std::result::Result<(Child, ChildStdin), TransportError> {
        let mut cmd = Command::new(&self.cfg.worker_bin);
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
            message: format!("spawn worker {}: {e}", self.cfg.worker_bin.display()),
            maybe_delivered: false,
        })?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| TransportError { message: "worker stdin unavailable".into(), maybe_delivered: false })?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| TransportError { message: "worker stdout unavailable".into(), maybe_delivered: false })?;
        let mut line = serde_json::to_string(start_cfg)
            .map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })?;
        line.push('\n');
        if let Err(e) = stdin.write_all(line.as_bytes()).await.and_then(|_| Ok(())) {
            let _ = child.start_kill();
            return Err(TransportError { message: format!("write worker config: {e}"), maybe_delivered: false });
        }
        if let Err(e) = stdin.flush().await {
            let _ = child.start_kill();
            return Err(TransportError { message: format!("flush worker config: {e}"), maybe_delivered: false });
        }
        let mut reader = BufReader::new(stdout);
        let mut ready = String::new();
        let read = tokio::time::timeout(WORKER_START_TIMEOUT, reader.read_line(&mut ready)).await;
        match read {
            Ok(Ok(n)) if n > 0 && ready.trim() == "ready" => Ok((child, stdin)),
            Ok(Ok(_)) => {
                let _ = child.start_kill();
                let _ = std::fs::remove_file(&start_cfg.socket_path);
                Err(TransportError {
                    message: format!("worker exited before ready (output: {:?})", ready.trim()),
                    maybe_delivered: false,
                })
            }
            Ok(Err(e)) => {
                let _ = child.start_kill();
                let _ = std::fs::remove_file(&start_cfg.socket_path);
                Err(TransportError { message: format!("read worker ready: {e}"), maybe_delivered: false })
            }
            Err(_) => {
                let _ = child.start_kill();
                let _ = std::fs::remove_file(&start_cfg.socket_path);
                Err(TransportError { message: "worker startup timed out".into(), maybe_delivered: false })
            }
        }
    }

    /// Queries whether `db_id` is open and its active lease holder on `owner_id`'s worker.
    pub(crate) async fn lease_holder(&self, owner_id: &str, db_id: &str, open_if_cold: bool) -> (bool, Option<String>) {
        if let Some(entry) = self.lease_cache.get(db_id)
            && (entry.open || !open_if_cold)
        {
            return (entry.open, (!entry.holder.is_empty()).then_some(entry.holder));
        }
        let worker = if open_if_cold {
            let Ok(w) = self.ensure_worker(owner_id).await else { return (false, None) };
            w
        } else {
            let Some(w) = self.running.lock().get(owner_id).filter(|w| !w.exited.is_set()).cloned() else {
                return (false, None);
            };
            w
        };
        let path = if open_if_cold {
            format!("/internal/v1/worker/lease/{db_id}?open=1")
        } else {
            format!("/internal/v1/worker/lease/{db_id}")
        };
        let Ok(req) = Request::get(&path).body(Body::empty()) else { return (false, None) };
        let resp = match self.client.call(&worker.authority, req).await {
            Ok(r) => r,
            Err(te) => {
                if !te.maybe_delivered {
                    self.mark_dead(owner_id, &worker);
                }
                return (false, None);
            }
        };
        let Ok((status, j)) = read_json_response(resp).await else { return (false, None) };
        if !status.is_success() {
            return (false, None);
        }
        let open = j["open"].as_bool().unwrap_or(false);
        let holder = j["holder"].as_str().map(str::to_string);
        self.lease_cache.store(
            db_id.to_string(),
            Some(LeaseCacheEntry { owner_id: owner_id.to_string(), open, holder: holder.clone().unwrap_or_default() }),
            tokio::time::Instant::now(),
        );
        (open, holder)
    }

    /// Returns the cached lease holder for `db_id` without issuing any IPC.
    pub(crate) fn cached_lease_holder(&self, db_id: &str) -> Option<String> {
        self.lease_cache.get(db_id).filter(|e| e.open && !e.holder.is_empty()).map(|e| e.holder)
    }

    /// Records the latest lease holder reported by a worker response for `db_id`.
    pub(crate) fn record_lease(&self, owner_id: &str, db_id: &str, holder: String) {
        self.lease_cache.store(
            db_id.to_string(),
            Some(LeaseCacheEntry { owner_id: owner_id.to_string(), open: true, holder }),
            tokio::time::Instant::now(),
        );
    }

    /// Invalidates any cached lease holder entry for `db_id`.
    pub(crate) fn forget_lease(&self, db_id: &str) {
        self.lease_cache.remove(db_id);
    }

    /// Checks whether `rec`'s manifest is marked deleted via the owner's worker process.
    pub(crate) async fn is_db_manifest_deleted(&self, rec: &DbRecord) -> Result<bool> {
        let w = self.ensure_worker(&rec.owner_id).await.map_err(|e| Error::unavailable(e.message))?;
        let resp = self.client.post_json(&w.authority, "/internal/v1/worker/is-deleted", rec).await.map_err(|e| {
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

    /// Marks `db_id`'s manifest deleted and forgets its handle in `owner_id`'s worker process.
    pub(crate) async fn mark_db_deleted(&self, owner_id: &str, db_id: &str) -> Result<()> {
        let w = self.ensure_worker(owner_id).await.map_err(|e| Error::unavailable(e.message))?;
        let resp = self
            .client
            .post_json(&w.authority, "/internal/v1/worker/mark-deleted", &json!({"db": db_id}))
            .await
            .map_err(|e| {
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

    /// Notifies all running worker processes of drain and wait-end state changes.
    pub(crate) fn notify_drain(&self, draining: bool, end_waits: bool) {
        let workers: Vec<Arc<RunningWorker>> = self.running.lock().values().cloned().collect();
        let client = self.client.clone();
        self.env.spawn(async move {
            let futs = workers.into_iter().map(|w| {
                let client = client.clone();
                async move {
                    let _ = tokio::time::timeout(
                        Duration::from_secs(2),
                        client.post_json(
                            &w.authority,
                            "/internal/v1/worker/drain",
                            &json!({"draining": draining, "end_waits": end_waits}),
                        ),
                    )
                    .await;
                }
            });
            let _ = futures_util::future::join_all(futs).await;
        });
    }

    /// Seals new worker creation, releases leases in all running workers concurrently, and exits them.
    pub(crate) async fn shutdown(&self, per_db: Duration) -> Vec<String> {
        let workers: Vec<Arc<RunningWorker>> = {
            let g = self.running.lock();
            self.stopping.store(true, Ordering::SeqCst);
            g.values().cloned().collect()
        };
        let timeout = per_db.saturating_mul(4).max(Duration::from_secs(3));
        let futs = workers.iter().map(|w| {
            let client = self.client.clone();
            let w = w.clone();
            async move {
                let mut released = Vec::new();
                if let Ok(Ok(resp)) = tokio::time::timeout(
                    timeout,
                    client.post_json(
                        &w.authority,
                        "/internal/v1/worker/shutdown",
                        &json!({"per_db_ms": per_db.as_millis() as u64}),
                    ),
                )
                .await
                    && let Ok((status, j)) = read_json_response(resp).await
                    && status.is_success()
                    && let Some(arr) = j["released"].as_array()
                {
                    released.extend(arr.iter().filter_map(|v| v.as_str().map(str::to_string)));
                }
                w.close_stdin();
                let _ = tokio::time::timeout(Duration::from_secs(2), w.exited.wait()).await;
                released
            }
        });
        let released: Vec<String> = futures_util::future::join_all(futs).await.into_iter().flatten().collect();
        self.stop();
        released
    }

    /// Stops the running worker process for `owner_id`, if any.
    pub(crate) fn stop_worker(&self, owner_id: &str) {
        let worker = self.running.lock().remove(owner_id);
        if let Some(w) = worker {
            self.mark_dead(owner_id, &w);
        }
    }

    /// Stops all worker processes and removes the runtime socket directory immediately.
    pub(crate) fn stop(&self) {
        let workers: Vec<Arc<RunningWorker>> = {
            let mut g = self.running.lock();
            self.stopping.store(true, Ordering::SeqCst);
            std::mem::take(&mut *g).into_values().collect()
        };
        for w in workers {
            w.close_stdin();
        }
        self.host_shutdown.trigger();
        let _ = std::fs::remove_dir_all(&self.runtime_dir);
    }

    pub(crate) fn prune_cache(&self) {
        self.lease_cache.prune();
    }
}

impl Drop for ProcessWorkers {
    fn drop(&mut self) {
        self.host_shutdown.trigger();
        let _ = std::fs::remove_dir_all(&self.runtime_dir);
    }
}

/// [`WorkerHost`] implementation used inside a child worker process to call back to its parent server.
struct HttpWorkerHost {
    client: UnixHttpClient,
    host_authority: http::uri::Authority,
    has_peers: AtomicBool,
}

impl HttpWorkerHost {
    fn new(host_socket_path: &Path) -> Result<HttpWorkerHost> {
        let dir = host_socket_path
            .parent()
            .ok_or_else(|| Error::internal("host socket path has no parent directory"))?
            .to_path_buf();
        let stem = host_socket_path
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or_else(|| Error::internal("invalid host socket filename"))?;
        let host_authority: http::uri::Authority = format!("{stem}.local")
            .parse()
            .map_err(|e: http::uri::InvalidUri| Error::internal(format!("invalid host authority: {e}")))?;
        Ok(HttpWorkerHost { client: UnixHttpClient::new(dir), host_authority, has_peers: AtomicBool::new(false) })
    }
}

impl WorkerHost for HttpWorkerHost {
    fn db_exists(&self, db_id: String) -> BoxFut<'static, Result<bool>> {
        let (client, authority) = (self.client.clone(), self.host_authority.clone());
        Box::pin(async move {
            let resp = client
                .post_json(&authority, "/internal/v1/host/db-exists", &json!({"db": db_id}))
                .await
                .map_err(|e| Error::unavailable(format!("host db-exists failed: {}", e.message)))?;
            let (status, j) = read_json_response(resp).await?;
            if !status.is_success() {
                return Err(crate::api::error_from_json(status.as_u16(), &j));
            }
            Ok(j["exists"].as_bool().unwrap_or(false))
        })
    }

    fn set_has_peers(&self, has_peers: bool) {
        self.has_peers.store(has_peers, Ordering::Relaxed);
    }

    fn may_have_remote_home(&self, _db: &str) -> bool {
        self.has_peers.load(Ordering::Relaxed)
    }

    fn notify_home(&self, owner_id: String, db: String, version: u64) -> BoxFut<'static, ()> {
        let (client, authority) = (self.client.clone(), self.host_authority.clone());
        Box::pin(async move {
            let _ = tokio::time::timeout(
                NOTICE_TIMEOUT,
                client.post_json(
                    &authority,
                    "/internal/v1/host/notice",
                    &json!({"owner_id": owner_id, "db": db, "version": version}),
                ),
            )
            .await;
        })
    }

    fn forward_bind(
        &self,
        holder: String,
        body: ForwardedBind,
    ) -> BoxFut<'static, std::result::Result<Option<Json>, std::result::Result<Error, TransportError>>> {
        let (client, authority) = (self.client.clone(), self.host_authority.clone());
        Box::pin(async move {
            let payload = json!({
                "holder": holder,
                "owner_id": body.owner_id,
                "db": body.db,
                "bind": body.bind,
            });
            let resp = client.post_json(&authority, "/internal/v1/host/events/bind", &payload).await.map_err(Err)?;
            let status = resp.status();
            if status == http::StatusCode::NO_CONTENT {
                return Ok(None);
            }
            let (_, j) = read_json_response(resp).await.map_err(Ok)?;
            if status.is_success() {
                return Ok(Some(j));
            }
            Err(Ok(crate::api::error_from_json(status.as_u16(), &j)))
        })
    }
}

fn create_runtime_dir(env: &Env) -> Result<PathBuf> {
    let base = std::env::temp_dir();
    let base = if base.as_os_str().len() > 64 { PathBuf::from("/tmp") } else { base };
    let dir = base.join(format!("br-{}-{}", std::process::id(), env.random_hex(4)));
    std::fs::create_dir_all(&dir).map_err(|e| Error::internal(format!("create runtime dir {}: {e}", dir.display())))?;
    let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
    Ok(dir)
}

/// Runs the standalone worker process loop for `baserunna worker`.
///
/// Reads one JSON [`WorkerStartConfig`] line from stdin, binds the worker Unix socket, writes
/// `"ready\n"` to stdout, and serves requests until shutdown or parent stdin EOF.
pub fn run_worker_main() -> std::result::Result<(), String> {
    let stdin = std::io::stdin();
    let mut reader = std::io::BufReader::new(stdin);
    let mut line = String::new();
    reader.read_line(&mut line).map_err(|e| format!("read worker start config: {e}"))?;
    let start: WorkerStartConfig =
        serde_json::from_str(line.trim()).map_err(|e| format!("parse worker start config: {e}"))?;
    let shutdown = Arc::new(Latch::new());
    let eof_notify = shutdown.clone();
    // Monitor stdin on a dedicated OS thread so parent death forces exit even under Tokio saturation.
    std::thread::Builder::new()
        .name("parent-watch".into())
        .spawn(move || {
            let mut buf = [0u8; 64];
            loop {
                match reader.read(&mut buf) {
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

async fn run_worker_async(mut start: WorkerStartConfig, shutdown: Arc<Latch>) -> std::result::Result<(), String> {
    baserunna_util::log::set_process_node(&start.worker_id);
    // Catch SIGTERM and SIGINT so process-group signals let the parent server drain and release leases.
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
    let host: Arc<dyn WorkerHost> = Arc::new(HttpWorkerHost::new(&start.host_socket_path).map_err(|e| e.to_string())?);
    let worker = Worker::start_standalone(
        start.worker_id.clone(),
        start.owner_id.clone(),
        start.cfg,
        env,
        engine,
        host,
        start.draining,
    );
    let app = crate::api::standalone_worker_router(worker.clone(), shutdown.clone());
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
