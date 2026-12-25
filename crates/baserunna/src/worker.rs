//! Per-owner in-process database worker and its in-process HTTP transport.

use crate::cluster::{self, Transport, TransportError};
use crate::meta::DbRecord;
use crate::node::{Node, NodeConfig, Principal};
use axum::body::Body;
use baserunna_storage::engine::{Committed, Db, Engine};
use baserunna_storage::events::bulk::{BindFn, BufferConfig, Buffers};
use baserunna_storage::events::maint::Maintainer;
use baserunna_storage::queries::Queries;
use baserunna_storage::txns::OpenTxns;
use baserunna_util::access::Access;
use baserunna_util::env::Env;
use baserunna_util::error::{Error, Result};
use baserunna_util::{BoxFut, DetHashMap};
use http::{HeaderMap, HeaderValue, Request, Response};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;
use tokio::time::Instant;
use tower::ServiceExt;

/// Internal request header carrying base64-encoded JSON [`WorkerContext`] from server to worker.
pub const WORKER_CONTEXT_HEADER: &str = "x-baserunna-worker-context";

/// Internal response header carrying the matched route template from worker to server.
pub const WORKER_ROUTE_HEADER: &str = "x-baserunna-route";

/// Internal response header carrying the peer node ID when a worker forwarded a request.
pub const WORKER_FORWARDED_TO_HEADER: &str = "x-baserunna-forwarded-to";

/// Internal response header set when the worker found a missing or deleted database manifest.
pub const WORKER_DB_GONE_HEADER: &str = "x-baserunna-db-gone";

/// Timeout for a `/internal/v1/notice` request to a peer node.
pub(crate) const NOTICE_TIMEOUT: Duration = Duration::from_secs(2);

/// Authenticated principal fields passed from the node server to an owner worker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerPrincipal {
    pub user_id: String,
    pub is_admin: bool,
    pub read_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scoped_db: Option<String>,
    pub is_session: bool,
}

impl From<&Principal> for WorkerPrincipal {
    fn from(p: &Principal) -> WorkerPrincipal {
        WorkerPrincipal {
            user_id: p.user.id.clone(),
            is_admin: p.user.is_admin,
            read_only: p.read_only(),
            scoped_db: p.scoped_db().map(str::to_string),
            is_session: p.is_session(),
        }
    }
}

/// Authenticated caller and resolved database forwarded from the node server to an owner worker.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerContext {
    pub principal: WorkerPrincipal,
    pub rec: DbRecord,
    pub access: Access,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_name: Option<String>,
}

impl WorkerContext {
    /// Encodes this context into a header value for [`WORKER_CONTEXT_HEADER`].
    pub fn encode_header(&self) -> Result<HeaderValue> {
        let json = serde_json::to_vec(self).map_err(|e| Error::internal(e.to_string()))?;
        HeaderValue::from_str(&baserunna_api::b64::encode(&json)).map_err(|e| Error::internal(e.to_string()))
    }

    /// Decodes [`WORKER_CONTEXT_HEADER`] from `headers`.
    pub fn decode_header(headers: &HeaderMap) -> Result<WorkerContext> {
        let raw = headers
            .get(WORKER_CONTEXT_HEADER)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| Error::internal("missing worker context header"))?;
        let bytes = baserunna_api::b64::decode(raw).ok_or_else(|| Error::internal("invalid worker context encoding"))?;
        serde_json::from_slice(&bytes).map_err(|e| Error::internal(format!("invalid worker context: {e}")))
    }
}

/// In-process worker that serves all databases of a single owner on one node.
pub struct Worker {
    /// Unique lease identity `{node_id}/{suffix}` for this worker.
    pub id: String,
    pub owner_id: String,
    pub cfg: NodeConfig,
    pub env: Arc<Env>,
    pub engine: Arc<Engine>,
    pub txns: Arc<OpenTxns>,
    pub queries: Arc<Queries>,
    pub maintainer: Arc<Maintainer>,
    event_buffers: OnceLock<Arc<Buffers>>,
    pending_notices: Mutex<DetHashMap<String, u64>>,
    host: Weak<Node>,
    /// Worker HTTP router. [`Worker::stop`] clears this field to break the reference cycle.
    router: Mutex<Option<axum::Router>>,
}

impl Worker {
    /// Starts an in-process worker for `owner_id` on `node`.
    pub(crate) fn start(node: &Arc<Node>, owner_id: String) -> Arc<Worker> {
        let env = node.env.child();
        let id = format!("{}/{}", node.id, env.random_hex(6));
        let engine = Engine::new(node.engine.shared.store.clone(), env.clone(), node.cfg.engine.clone(), id.clone());
        if node.waits_ended() {
            engine.end_waits();
        }
        let queries = Queries::new(node.cfg.query_concurrency, engine.shared.memory.clone());
        let txns = OpenTxns::new(engine.clone(), node.cfg.txn_limits(), queries.clone());
        let worker = Arc::new(Worker {
            id,
            owner_id,
            cfg: node.cfg.clone(),
            env,
            engine,
            txns,
            queries,
            maintainer: Arc::default(),
            event_buffers: OnceLock::new(),
            pending_notices: Mutex::new(DetHashMap::default()),
            host: Arc::downgrade(node),
            router: Mutex::new(None),
        });
        let weak = Arc::downgrade(&worker);
        let bind: BindFn = Arc::new(move |db, b| {
            let weak = weak.clone();
            Box::pin(async move {
                match weak.upgrade() {
                    Some(w) => w.bind_events(db, b).await,
                    None => Err(Error::unavailable("this worker is shutting down")),
                }
            })
        });
        let buffer_cfg = BufferConfig {
            wait_ms: worker.cfg.event_insert_buffer_ms,
            max_bytes: worker.cfg.event_insert_buffer_bytes,
        };
        let _ = worker.event_buffers.set(Buffers::new(buffer_cfg, bind));
        let maintainer = worker.maintainer.clone();
        worker.engine.set_event_hook(Box::new(move |db, tables| {
            maintainer.schedule(db, tables);
        }));
        let weak = Arc::downgrade(&worker);
        worker.engine.set_commit_hook(Box::new(move |db: &str, version: u64| {
            if let Some(w) = weak.upgrade() {
                w.notify_home(db, version);
            }
        }));
        *worker.router.lock() = Some(crate::api::worker_router(worker.clone()));
        worker.engine.shared.refresh_clock();
        worker.spawn_background();
        worker
    }

    fn spawn_background(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        self.env.spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(5_000)).await;
                let Some(w) = weak.upgrade() else { return };
                w.housekeeping();
            }
        });
    }

    /// Runs periodic worker housekeeping: idle database eviction, clock refresh, and transaction expiry.
    pub(crate) fn housekeeping(&self) {
        self.engine.evict_idle(self.cfg.db_idle_evict_ms);
        self.engine.shared.refresh_clock();
        self.txns.expire();
    }

    /// Returns the worker's HTTP router, or `None` after [`Worker::stop`].
    pub fn router(&self) -> Option<axum::Router> {
        self.router.lock().clone()
    }

    /// Aborts worker background tasks and drops the worker router immediately.
    pub fn stop(&self) {
        self.env.shutdown();
        self.router.lock().take();
    }

    /// Returns the host node if it is still alive.
    pub(crate) fn host(&self) -> Option<Arc<Node>> {
        self.host.upgrade()
    }

    /// Returns true if the host node is draining or stopped.
    pub fn draining(&self) -> bool {
        self.host.upgrade().is_none_or(|n| n.draining())
    }

    /// Returns cluster time in milliseconds derived from the worker's object store clock.
    pub fn now_ms(&self) -> u64 {
        self.engine.shared.time_ms()
    }

    pub fn event_buffers(&self) -> &Arc<Buffers> {
        self.event_buffers.get().expect("event buffers are set at start")
    }

    /// Opens the engine handle for `rec`, creating its manifest only after a strong existence check.
    pub async fn open_db(&self, rec: &DbRecord) -> Result<Arc<Db>> {
        let db = self.engine.db(&rec.id);
        match db.open(false).await {
            Ok(_) => Ok(db),
            Err(Error::NotFound(_)) => {
                let host = self.host.upgrade().ok_or_else(|| Error::unavailable("this node is shutting down"))?;
                if !host.db_exists(&rec.id).await? {
                    return Err(Error::not_found("database not found"));
                }
                db.open(true).await?;
                Ok(db)
            }
            Err(e) => Err(e),
        }
    }

    /// Returns the `(node_id, addr)` of the peer that should handle a request for `db_id`, or
    /// `None` if this worker should handle the request locally.
    pub async fn route(&self, db_id: &str, is_long_poll: bool) -> Option<(String, String)> {
        if baserunna_util::buggify::fault(0.02) {
            return None;
        }
        let host = self.host.upgrade()?;
        let db = self.engine.db(db_id);
        let _ = db.open(false).await;
        let holder = db.lease_holder().filter(|_| !is_long_poll);
        host.peer_target(db_id, holder.as_deref()).await
    }

    /// Sends a best-effort `/internal/v1/notice` request with `version` to the database's
    /// rendezvous home node so long-polling readers on the home node wake immediately.
    fn notify_home(self: &Arc<Self>, db: &str, version: u64) {
        let Some(host) = self.host.upgrade() else { return };
        {
            let mut pending = self.pending_notices.lock();
            if let Some(v) = pending.get_mut(db) {
                *v = (*v).max(version);
                return;
            }
            if host.peer_home_addr(db).is_none() {
                return;
            }
            pending.insert(db.to_string(), version);
        }
        let (worker, db) = (Arc::downgrade(self), db.to_string());
        self.env.spawn(async move {
            let mut sent = 0;
            while let Some(w) = worker.upgrade() {
                let version = {
                    let mut pending = w.pending_notices.lock();
                    match pending.get(&db) {
                        Some(&v) if v > sent => v,
                        _ => {
                            pending.remove(&db);
                            return;
                        }
                    }
                };
                let call = w.host.upgrade().and_then(|host| {
                    let addr = host.peer_home_addr(&db)?;
                    let req =
                        host.internal_request("/internal/v1/notice", &json!({"db": db, "version": version})).ok()?;
                    Some(host.services.transport.call(&addr, req))
                });
                drop(w);
                if let Some(call) = call {
                    let _ = tokio::time::timeout(NOTICE_TIMEOUT, call).await;
                }
                sent = version;
            }
        });
    }

    /// Binds staged event parts on the lease holder, forwarding if another node holds the lease.
    pub async fn bind_events(
        self: &Arc<Self>,
        db: Arc<Db>,
        bind: baserunna_storage::engine::events::Bind,
    ) -> Result<Vec<Result<Committed>>> {
        let n = bind.slots.len();
        let mut last = Error::unavailable("the database's lease holder is unavailable");
        for attempt in 0..6u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(20 * (1 << attempt) + self.env.random_below(20))).await;
            }
            let host = self.host.upgrade().ok_or_else(|| Error::unavailable("this node is shutting down"))?;
            let forward_to = match db.lease_holder() {
                Some(h) => {
                    let peer = cluster::node_id_of(&h);
                    if peer != host.id {
                        host.addr_of_or_refresh(peer)
                            .await
                            .filter(|a| *a != host.cfg.addr)
                            .map(|a| (a, peer.to_string()))
                    } else {
                        None
                    }
                }
                None => None,
            };
            let rs = match forward_to {
                Some((addr, holder)) => {
                    baserunna_util::probe::hit(baserunna_util::probe::Probe::BindForwarded);
                    let body = crate::api::ForwardedBind {
                        db: db.id.clone(),
                        bind: baserunna_api::b64::encode(&bind.encode()),
                    };
                    match host.forward_internal(&holder, &addr, "/internal/v1/events/bind", &body).await {
                        Ok(j) => crate::api::bind_results_from_json(&j, n)?,
                        Err(Ok(e @ Error::Unavailable { outcome_unknown: false, .. }))
                        | Err(Ok(e @ Error::NotOwner { .. })) => {
                            last = e;
                            let _ = db.refresh(Instant::now(), false).await;
                            continue;
                        }
                        Err(Ok(e)) => return Err(e),
                        Err(Err(te)) if te.maybe_delivered => {
                            return Err(Error::Unavailable {
                                message: format!("bind outcome unknown: {}", te.message),
                                retry_after_ms: Some(500),
                                outcome_unknown: true,
                            });
                        }
                        Err(Err(_)) => {
                            host.mark_suspect(&holder);
                            continue;
                        }
                    }
                }
                None => db.bind(bind.clone()).await?,
            };
            // Retry if all slots failed with NotOwner after the peer lost the lease.
            if attempt < 5 && rs.iter().all(|r| matches!(r, Err(Error::NotOwner { .. }))) {
                last = Error::unavailable("another node took the lease");
                let _ = db.refresh(Instant::now(), false).await;
                continue;
            }
            return Ok(rs);
        }
        Err(last)
    }
}

/// In-process [`Transport`] that forwards requests to an owner's [`Worker`] router
/// while streaming request and response bodies without buffering.
pub struct WorkerTransport {
    node: Weak<Node>,
}

impl WorkerTransport {
    pub fn new(node: &Arc<Node>) -> WorkerTransport {
        WorkerTransport { node: Arc::downgrade(node) }
    }
}

impl Transport for WorkerTransport {
    fn call(&self, owner_id: &str, mut req: Request<Body>) -> BoxFut<'static, Result<Response<Body>, TransportError>> {
        let router = self.node.upgrade().and_then(|node| node.worker(owner_id)).and_then(|w| w.router());
        req.extensions_mut().clear();
        Box::pin(async move {
            let Some(router) = router else {
                return Err(TransportError { message: "worker is stopped".into(), maybe_delivered: false });
            };
            match router.oneshot(req).await {
                Ok(mut resp) => {
                    resp.extensions_mut().clear();
                    Ok(resp)
                }
                Err(e) => match e {},
            }
        })
    }
}
