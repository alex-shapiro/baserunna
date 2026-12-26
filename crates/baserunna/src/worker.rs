//! Per-owner in-process database worker and its in-process HTTP transport.

use crate::cluster::{self, Transport, TransportError};
use crate::meta::DbRecord;
use crate::node::{Node, NodeConfig};
use axum::body::Body;
use baserunna_storage::engine::{Committed, Db, Engine, EngineConfig};
use baserunna_storage::events::bulk::{BindFn, BufferConfig, Buffers};
use baserunna_storage::events::maint::Maintainer;
use baserunna_storage::queries::Queries;
use baserunna_storage::txns::{OpenTxns, TxnLimits};
use baserunna_util::access::Access;
use baserunna_util::env::Env;
use baserunna_util::error::{Error, Result};
use baserunna_util::{BoxFut, DetHashMap};
use http::{HeaderMap, HeaderValue, Request, Response};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::time::Instant;
use tower::ServiceExt;

/// Internal request header with a base64-encoded JSON [`WorkerContext`].
pub const WORKER_CONTEXT_HEADER: &str = "x-baserunna-worker-context";

/// Internal response header set if the worker finds a missing or deleted database manifest.
pub const WORKER_DB_GONE_HEADER: &str = "x-baserunna-db-gone";

/// Internal response header with the active lease holder identity for the database, if any.
pub(crate) const WORKER_LEASE_HOLDER_HEADER: &str = "x-baserunna-lease-holder";

/// Timeout for a `/internal/v1/notice` request to a peer node.
pub(crate) const NOTICE_TIMEOUT: Duration = Duration::from_secs(2);

/// Worker-relevant subset of [`NodeConfig`], excluding server secrets.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct WorkerConfig {
    pub(crate) index_backfill_batch_rows: usize,
    pub(crate) json_value_max: u64,
    pub(crate) max_json_body: usize,
    pub(crate) txn_idle_ms: u64,
    pub(crate) txn_max_ms: u64,
    pub(crate) txns_per_user: usize,
    pub(crate) db_idle_evict_ms: u64,
    pub(crate) txn_retries: u32,
    pub(crate) watch_poll_ms: u64,
    pub(crate) engine: EngineConfig,
    pub(crate) event_insert_buffer_ms: u64,
    pub(crate) event_insert_buffer_bytes: usize,
    pub(crate) query_limits: baserunna_storage::events::exec::Limits,
    pub(crate) query_concurrency: usize,
}

impl WorkerConfig {
    pub(crate) fn from_node(cfg: &NodeConfig) -> WorkerConfig {
        WorkerConfig {
            index_backfill_batch_rows: cfg.index_backfill_batch_rows,
            json_value_max: cfg.json_value_max,
            max_json_body: cfg.max_json_body,
            txn_idle_ms: cfg.txn_idle_ms,
            txn_max_ms: cfg.txn_max_ms,
            txns_per_user: cfg.txns_per_user,
            db_idle_evict_ms: cfg.db_idle_evict_ms,
            txn_retries: cfg.txn_retries,
            watch_poll_ms: cfg.watch_poll_ms,
            engine: cfg.engine.clone(),
            event_insert_buffer_ms: cfg.event_insert_buffer_ms,
            event_insert_buffer_bytes: cfg.event_insert_buffer_bytes,
            query_limits: cfg.query_limits,
            query_concurrency: cfg.query_concurrency,
        }
    }

    fn txn_limits(&self) -> TxnLimits {
        TxnLimits {
            per_user: self.txns_per_user,
            idle: Duration::from_millis(self.txn_idle_ms),
            lifetime: Duration::from_millis(self.txn_max_ms),
        }
    }
}

/// Host operations that a [`Worker`] calls on its parent node server.
pub(crate) trait WorkerHost: Send + Sync + 'static {
    /// Returns true if `db_id` exists in the system database using a strong read.
    fn db_exists(&self, db_id: String) -> BoxFut<'static, Result<bool>>;

    /// Updates whether the parent node has live peer nodes in the cluster.
    fn set_has_peers(&self, _has_peers: bool) {}

    /// Returns true if commits on `db` may need a notice sent to a remote home peer.
    fn may_have_remote_home(&self, db: &str) -> bool;

    /// Sends a best-effort commit notice to the rendezvous home peer if another node owns `db`.
    fn notify_home(&self, owner_id: String, db: String, version: u64) -> BoxFut<'static, ()>;

    /// Forwards a staged event bind to peer `holder`.
    ///
    /// Returns `Ok(None)` if `holder` resolves to this node or has no known address.
    fn forward_bind(
        &self,
        holder: String,
        body: crate::api::ForwardedBind,
    ) -> BoxFut<'static, std::result::Result<Option<Json>, std::result::Result<Error, TransportError>>>;
}

struct InProcessHost(Weak<Node>);

impl WorkerHost for InProcessHost {
    fn db_exists(&self, db_id: String) -> BoxFut<'static, Result<bool>> {
        let host = self.0.clone();
        Box::pin(async move {
            let node = host.upgrade().ok_or_else(|| Error::unavailable("this node is shutting down"))?;
            Ok(node.db_owner(&db_id).await?.is_some())
        })
    }

    fn may_have_remote_home(&self, db: &str) -> bool {
        self.0.upgrade().is_some_and(|n| n.peer_home_addr(db).is_some())
    }

    fn notify_home(&self, owner_id: String, db: String, version: u64) -> BoxFut<'static, ()> {
        let host = self.0.clone();
        Box::pin(async move {
            let call = host.upgrade().and_then(|node| {
                let addr = node.peer_home_addr(&db)?;
                let req = node
                    .internal_request(
                        "/internal/v1/notice",
                        &json!({"owner_id": owner_id, "db": db, "version": version}),
                    )
                    .ok()?;
                Some(node.services.transport.call(&addr, req))
            });
            if let Some(call) = call {
                let _ = tokio::time::timeout(NOTICE_TIMEOUT, call).await;
            }
        })
    }

    fn forward_bind(
        &self,
        holder: String,
        body: crate::api::ForwardedBind,
    ) -> BoxFut<'static, std::result::Result<Option<Json>, std::result::Result<Error, TransportError>>> {
        let host = self.0.clone();
        Box::pin(async move {
            let node = host.upgrade().ok_or_else(|| Ok(Error::unavailable("this node is shutting down")))?;
            let Some(addr) = node.addr_of_or_refresh(&holder).await.filter(|a| *a != node.cfg.addr) else {
                return Ok(None);
            };
            baserunna_util::probe::hit(baserunna_util::probe::Probe::BindForwarded);
            match node.forward_internal(&holder, &addr, "/internal/v1/events/bind", &body).await {
                Ok(j) => Ok(Some(j)),
                Err(Err(te)) if !te.maybe_delivered => {
                    node.mark_suspect(&holder);
                    Err(Err(te))
                }
                Err(e) => Err(e),
            }
        })
    }
}

/// Authenticated caller and database record forwarded from the node server to an owner worker.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerContext {
    pub user_id: String,
    pub rec: DbRecord,
    pub access: Access,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_name: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_peers: bool,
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
        let bytes =
            baserunna_api::b64::decode(raw).ok_or_else(|| Error::internal("invalid worker context encoding"))?;
        serde_json::from_slice(&bytes).map_err(|e| Error::internal(format!("invalid worker context: {e}")))
    }
}

/// Per-owner worker that serves all databases of an owner on a node.
pub struct Worker {
    /// Unique lease identity `{node_id}/{suffix}` for this worker.
    pub id: String,
    pub owner_id: String,
    pub(crate) cfg: WorkerConfig,
    pub env: Arc<Env>,
    pub engine: Arc<Engine>,
    pub txns: Arc<OpenTxns>,
    pub maintainer: Arc<Maintainer>,
    pub event_buffers: Arc<Buffers>,
    pending_notices: Mutex<DetHashMap<String, u64>>,
    host: Arc<dyn WorkerHost>,
    draining: AtomicBool,
    refresh_clock: bool,
    /// Worker HTTP router. [`Worker::stop`] clears this field to break the reference cycle.
    router: Mutex<Option<axum::Router>>,
}

impl Worker {
    /// Starts an in-process worker for `owner_id` on `node`.
    pub(crate) fn start(node: &Arc<Node>, owner_id: String) -> Arc<Worker> {
        let env = node.env.child();
        let id = format!("{}/{}", node.id, env.random_hex(6));
        let engine = node.engine.fork_shared(env.clone(), node.cfg.engine.clone(), id.clone());
        if node.engine.shared.waits_ended() {
            engine.end_waits();
        }
        let cfg = WorkerConfig::from_node(&node.cfg);
        let txns = OpenTxns::new(engine.clone(), cfg.txn_limits(), node.queries.clone());
        let host_weak = Arc::downgrade(node);
        txns.set_peers(Arc::new(move || {
            host_weak.upgrade().map(|n| n.workers().into_iter().map(|w| w.txns.clone()).collect()).unwrap_or_default()
        }));
        let host: Arc<dyn WorkerHost> = Arc::new(InProcessHost(Arc::downgrade(node)));
        let worker = Worker::init(id, owner_id, cfg, env, engine, txns, host, node.draining(), false);
        *worker.router.lock() = Some(crate::api::worker_router(worker.clone()));
        worker.spawn_background();
        worker
    }

    /// Starts a standalone worker for an out-of-process worker executable.
    pub(crate) fn start_standalone(
        id: String,
        owner_id: String,
        cfg: WorkerConfig,
        env: Arc<Env>,
        engine: Arc<Engine>,
        host: Arc<dyn WorkerHost>,
        draining: bool,
    ) -> Arc<Worker> {
        let queries = Queries::new(cfg.query_concurrency, engine.shared.memory.clone());
        let txns = OpenTxns::new(engine.clone(), cfg.txn_limits(), queries);
        let worker = Worker::init(id, owner_id, cfg, env, engine, txns, host, draining, true);
        worker.spawn_background();
        worker
    }

    #[allow(clippy::too_many_arguments)]
    fn init(
        id: String,
        owner_id: String,
        cfg: WorkerConfig,
        env: Arc<Env>,
        engine: Arc<Engine>,
        txns: Arc<OpenTxns>,
        host: Arc<dyn WorkerHost>,
        draining: bool,
        refresh_clock: bool,
    ) -> Arc<Worker> {
        let buffer_cfg = BufferConfig { wait_ms: cfg.event_insert_buffer_ms, max_bytes: cfg.event_insert_buffer_bytes };
        let worker = Arc::new_cyclic(|weak: &Weak<Worker>| {
            let weak = weak.clone();
            let bind: BindFn = Arc::new(move |db, b| {
                let weak = weak.clone();
                Box::pin(async move {
                    match weak.upgrade() {
                        Some(w) => w.bind_events(db, b).await,
                        None => Err(Error::unavailable("this worker is shutting down")),
                    }
                })
            });
            Worker {
                id,
                owner_id,
                cfg,
                env,
                engine,
                txns,
                maintainer: Arc::default(),
                event_buffers: Buffers::new(buffer_cfg, bind),
                pending_notices: Mutex::new(DetHashMap::default()),
                host,
                draining: AtomicBool::new(draining),
                refresh_clock,
                router: Mutex::new(None),
            }
        });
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

    fn housekeeping(&self) {
        self.engine.evict_idle(self.cfg.db_idle_evict_ms);
        if self.refresh_clock {
            self.engine.shared.refresh_clock();
        }
        self.txns.expire();
    }

    fn router(&self) -> Option<axum::Router> {
        self.router.lock().clone()
    }

    /// Marks this worker as draining so long-lived streams exit cleanly.
    pub(crate) fn drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    /// Aborts worker background tasks and drops the worker router immediately.
    pub(crate) fn stop(&self) {
        self.draining.store(true, Ordering::SeqCst);
        self.env.shutdown();
        self.router.lock().take();
    }

    /// Returns true if this worker is draining or stopped.
    pub(crate) fn draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Returns cluster time in milliseconds from the worker's object store clock.
    pub(crate) fn now_ms(&self) -> u64 {
        self.engine.shared.time_ms()
    }

    /// Updates whether the parent node has live peer nodes in the cluster.
    pub(crate) fn set_has_peers(&self, has_peers: bool) {
        self.host.set_has_peers(has_peers);
    }

    /// Opens the engine handle for `rec`, creating its manifest only after a strong existence check.
    pub(crate) async fn open_db(&self, rec: &DbRecord) -> Result<Arc<Db>> {
        let db = self.engine.db(&rec.id);
        match db.open(false).await {
            Ok(_) => Ok(db),
            Err(Error::NotFound(_)) => {
                if !self.host.db_exists(rec.id.clone()).await? {
                    return Err(Error::not_found("database not found"));
                }
                db.open(true).await?;
                Ok(db)
            }
            Err(e) => Err(e),
        }
    }

    /// Returns true if `rec`'s manifest is marked deleted on storage.
    pub(crate) async fn is_db_manifest_deleted(&self, rec: &DbRecord) -> Result<bool> {
        let db = self.open_db(rec).await?;
        let deleted = db.read_version(baserunna_storage::engine::Consistency::Strong).await.is_err()
            && db.current().is_some_and(|v| v.m.is_deleted());
        Ok(deleted)
    }

    /// Marks `db_id`'s manifest deleted if present and forgets its cached handle.
    pub(crate) async fn mark_db_deleted(&self, db_id: &str) {
        let db = self.engine.db(db_id);
        if db.open(false).await.is_ok()
            && let Err(e) = db.mark_deleted().await
        {
            baserunna_util::warn!("flagging database {db_id} of a deleted account: {e}");
        }
        self.engine.forget(db_id);
    }

    /// Sends a best-effort `/internal/v1/notice` request with `version` to the database's
    /// rendezvous home node so long-polling readers on the home node wake immediately.
    fn notify_home(self: &Arc<Self>, db: &str, version: u64) {
        {
            let mut pending = self.pending_notices.lock();
            if let Some(v) = pending.get_mut(db) {
                *v = (*v).max(version);
                return;
            }
            if !self.host.may_have_remote_home(db) {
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
                let (host, owner_id) = (w.host.clone(), w.owner_id.clone());
                drop(w);
                host.notify_home(owner_id, db.clone(), version).await;
                sent = version;
            }
        });
    }

    /// Binds staged event parts on the lease holder, forwarding if another node holds the lease.
    async fn bind_events(
        self: &Arc<Self>,
        db: Arc<Db>,
        bind: baserunna_storage::engine::events::Bind,
    ) -> Result<Vec<Result<Committed>>> {
        let n = bind.slots.len();
        let my_node = cluster::node_id_of(&self.id);
        let mut last = Error::unavailable("the database's lease holder is unavailable");
        for attempt in 0..6u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(20 * (1 << attempt) + self.env.random_below(20))).await;
            }
            let peer = db.lease_holder().and_then(|h| {
                let p = cluster::node_id_of(&h);
                (p != my_node).then(|| p.to_string())
            });
            let rs = match peer {
                Some(holder) => {
                    let body = crate::api::ForwardedBind {
                        owner_id: self.owner_id.clone(),
                        db: db.id.clone(),
                        bind: baserunna_api::b64::encode(&bind.encode()),
                    };
                    match self.host.forward_bind(holder, body).await {
                        Ok(Some(j)) => crate::api::bind_results_from_json(&j, n)?,
                        Ok(None) => db.bind(bind.clone()).await?,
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
                        Err(Err(_)) => continue,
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

/// In-process [`Transport`] that streams requests and responses to an owner's [`Worker`].
pub struct WorkerTransport {
    pub(crate) node: Weak<Node>,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::cost::World;
    use baserunna_util::access::Access;
    use baserunna_util::run_paused;
    use bytes::Bytes;
    use http_body::Body as _;
    use http_body_util::BodyExt;
    use serde_json::json;

    struct ChannelBody(tokio::sync::mpsc::Receiver<Bytes>);

    impl http_body::Body for ChannelBody {
        type Data = Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<std::result::Result<http_body::Frame<Bytes>, Self::Error>>> {
            self.0.poll_recv(cx).map(|b| b.map(|b| Ok(http_body::Frame::data(b))))
        }
    }

    #[test]
    fn owners_use_isolated_workers_and_lease_identities() {
        run_paused(async {
            let world = World::new(1, 1).await;
            let node = world.node(0).clone();
            let alice = world.signup(0, "alice@workers.test").await;
            let bob = world.signup(0, "bob@workers.test").await;
            let alice_db1 = world.create_db(0, &alice, "a1").await;
            let alice_db2 = world.create_db(0, &alice, "a2").await;
            let bob_db = world.create_db(0, &bob, "b1").await;
            let org = world.json(0, "POST", "/v1/orgs", &alice, json!({"name": "acme"})).await;
            let org_id = org["id"].as_str().unwrap().to_string();
            let org_db = world.json(0, "POST", "/v1/dbs", &alice, json!({"name": "o1", "org": "acme"})).await;
            let org_db_id = org_db["id"].as_str().unwrap().to_string();

            for (path, token) in [
                ("/v1/dbs/a1/kv/k", &alice),
                ("/v1/dbs/a2/kv/k", &alice),
                ("/v1/dbs/b1/kv/k", &bob),
                ("/v1/dbs/acme.o1/kv/k", &alice),
            ] {
                let r = world.call(0, "PUT", path, token, Bytes::from_static(b"v")).await;
                assert_eq!(r.status, 200, "{path}: {}", String::from_utf8_lossy(&r.body));
            }

            let alice_owner = node.db_owner(&alice_db1).await.unwrap().unwrap();
            let bob_owner = node.db_owner(&bob_db).await.unwrap().unwrap();
            assert_eq!(node.db_owner(&alice_db2).await.unwrap().unwrap(), alice_owner);
            assert_eq!(node.db_owner(&org_db_id).await.unwrap().unwrap(), org_id);

            let w_alice = node.worker(&alice_owner).unwrap();
            let w_bob = node.worker(&bob_owner).unwrap();
            let w_org = node.worker(&org_id).unwrap();
            assert!(Arc::ptr_eq(&w_alice, &node.worker(&alice_owner).unwrap()));
            assert!(!Arc::ptr_eq(&w_alice.engine, &w_bob.engine));
            assert!(!Arc::ptr_eq(&w_alice.engine, &w_org.engine));
            assert!(!Arc::ptr_eq(&w_bob.engine, &w_org.engine));
            // The server Engine holds only the system database.
            assert_eq!(node.engine.open_count(), 1);

            let lease_prefix = format!("{}/", node.id);
            let h_a1 =
                world.json(0, "GET", "/v1/dbs/a1", &alice, serde_json::Value::Null).await["stats"]["lease_holder"]
                    .as_str()
                    .unwrap()
                    .to_string();
            let h_a2 =
                world.json(0, "GET", "/v1/dbs/a2", &alice, serde_json::Value::Null).await["stats"]["lease_holder"]
                    .as_str()
                    .unwrap()
                    .to_string();
            let h_bob =
                world.json(0, "GET", "/v1/dbs/b1", &bob, serde_json::Value::Null).await["stats"]["lease_holder"]
                    .as_str()
                    .unwrap()
                    .to_string();
            let h_org =
                world.json(0, "GET", "/v1/dbs/acme.o1", &alice, serde_json::Value::Null).await["stats"]["lease_holder"]
                    .as_str()
                    .unwrap()
                    .to_string();
            assert_eq!(h_a1, h_a2);
            assert_ne!(h_a1, h_bob);
            assert_ne!(h_a1, h_org);
            assert_ne!(h_bob, h_org);
            for holder in [&h_a1, &h_bob, &h_org] {
                assert!(holder.starts_with(&lease_prefix), "{holder}");
                assert_eq!(cluster::node_id_of(holder), node.id);
            }

            let weak_alice = Arc::downgrade(&w_alice);
            let weak_bob = Arc::downgrade(&w_bob);
            let weak_org = Arc::downgrade(&w_org);
            drop((w_alice, w_bob, w_org));
            node.stop();
            assert!(node.worker(&alice_owner).is_none());
            for _ in 0..50 {
                tokio::task::yield_now().await;
            }
            assert!(weak_alice.upgrade().is_none(), "stopped worker for alice is still referenced");
            assert!(weak_bob.upgrade().is_none(), "stopped worker for bob is still referenced");
            assert!(weak_org.upgrade().is_none(), "stopped worker for org is still referenced");
        });
    }

    #[test]
    fn forged_worker_context_header_is_ignored() {
        run_paused(async {
            let world = World::new(1, 1).await;
            let node = world.node(0).clone();
            let token = world.signup(0, "alice@forge.test").await;
            let db_id = world.create_db(0, &token, "d").await;
            let key = world
                .json(0, "POST", "/v1/api-keys", &token, json!({"name": "ro", "db": "d", "read_only": true}))
                .await;
            let ro_token = key["key"].as_str().unwrap().to_string();
            let owner = node.db_owner(&db_id).await.unwrap().unwrap();
            let forged = WorkerContext {
                user_id: owner.clone(),
                rec: DbRecord { id: db_id, owner_id: owner, name: "d".into(), created_at: 0 },
                access: Access { role: baserunna_util::access::Role::Owner, read_only_key: false },
                org_name: None,
                has_peers: false,
            }
            .encode_header()
            .unwrap();

            // A read-only token cannot escalate to write by injecting a worker context header.
            let req = Request::builder()
                .method("PUT")
                .uri("/v1/dbs/d/kv/k")
                .header("authorization", format!("Bearer {ro_token}"))
                .header(WORKER_CONTEXT_HEADER, forged.clone())
                .body(Body::from("v"))
                .unwrap();
            let resp = node.router().unwrap().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), http::StatusCode::FORBIDDEN);

            // An unauthenticated request cannot bypass authentication with a worker context header.
            let req = Request::builder()
                .method("GET")
                .uri("/v1/dbs/d/kv/k")
                .header(WORKER_CONTEXT_HEADER, forged)
                .body(Body::empty())
                .unwrap();
            let resp = node.router().unwrap().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), http::StatusCode::UNAUTHORIZED);
        });
    }

    #[test]
    fn worker_transport_streams_request_and_response_bodies() {
        run_paused(async {
            let world = World::with_config(1, 1, |c| {
                c.engine.value_inline_max = 1024;
                c.engine.blob_chunk_size = 4096;
            })
            .await;
            let node = world.node(0).clone();
            let token = world.signup(0, "stream@workers.test").await;
            let db_id = world.create_db(0, &token, "d").await;

            // Request streaming: the worker flushes blob chunks to object storage before the client finishes sending.
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let router = node.router().unwrap();
            let (done_tx, done_rx) = tokio::sync::oneshot::channel();
            let upload_token = token.clone();
            node.env.spawn(async move {
                let req = Request::builder()
                    .method("PUT")
                    .uri("/v1/dbs/d/kv/big")
                    .header("authorization", format!("Bearer {upload_token}"))
                    .body(Body::new(ChannelBody(rx)))
                    .unwrap();
                let resp = router.oneshot(req).await.unwrap();
                let status = resp.status();
                let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
                let _ = done_tx.send((status, body));
            });

            let chunk = Bytes::from(vec![b'a'; 4096]);
            tx.send(chunk.clone()).await.unwrap();
            tx.send(chunk.clone()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let blob_prefix = format!("dbs/{db_id}/blob/");
            let staged_early = world.mem.keys().into_iter().any(|k| k.starts_with(&blob_prefix));
            assert!(staged_early, "worker did not stream request body before upload finished");

            let tail = Bytes::from_static(b"tail");
            tx.send(tail.clone()).await.unwrap();
            drop(tx);
            let (status, body) = done_rx.await.unwrap();
            assert_eq!(status, http::StatusCode::OK, "{}", String::from_utf8_lossy(&body));
            let got = world.call(0, "GET", "/v1/dbs/d/kv/big", &token, Bytes::new()).await;
            assert_eq!(got.status, 200);
            assert_eq!(got.body.len(), 4096 * 2 + tail.len());
            assert!(got.body.ends_with(b"tail"));

            // Response streaming: an SSE stream returns headers before the worker closes the body.
            let created = world.call(0, "POST", "/v1/dbs/d/streams", &token, Bytes::from(r#"{"name":"s"}"#)).await;
            assert_eq!(created.status, 201, "{}", String::from_utf8_lossy(&created.body));
            let req = Request::builder()
                .method("GET")
                .uri("/v1/dbs/d/streams/s/records?format=sse&wait_ms=10000")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap();
            let started = tokio::time::Instant::now();
            let resp = node.router().unwrap().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), http::StatusCode::OK);
            assert!(started.elapsed() < Duration::from_secs(1), "SSE response buffered before returning");
            assert!(!resp.body().is_end_stream());

            let appended = world
                .call(
                    0,
                    "POST",
                    "/v1/dbs/d/streams/s/records",
                    &token,
                    Bytes::from(r#"{"records":[{"json":{"x":1}}]}"#),
                )
                .await;
            assert_eq!(appended.status, 200, "{}", String::from_utf8_lossy(&appended.body));
            let mut body = resp.into_body();
            let mut saw_record = false;
            while let Some(frame) = tokio::time::timeout(Duration::from_secs(2), body.frame()).await.unwrap() {
                let data = frame.unwrap().into_data().unwrap();
                if std::str::from_utf8(&data).unwrap_or("").contains("\"x\":1") {
                    saw_record = true;
                    break;
                }
            }
            assert!(saw_record, "SSE frame did not stream live through worker transport");
        });
    }

    #[test]
    fn fresh_worker_uses_synchronized_store_clock_and_exact_metrics() {
        run_paused(async {
            let world = World::new(1, 50).await;
            let node = world.node(0).clone();
            // Skew local wall clock 30 minutes behind object storage after bootstrap synced the clock.
            node.env.step_clock(-1_800_000);
            let token = world.signup(0, "clock@workers.test").await;
            world.create_db(0, &token, "d").await;

            // Create an event table with 10-minute retention and insert an event without an explicit timestamp.
            let table = world
                .call(
                    0,
                    "POST",
                    "/v1/dbs/d/events",
                    &token,
                    Bytes::from(
                        r#"{"name":"clicks","retention_ms":600000,"columns":[{"name":"time","type":"time","default":"now"}],"time_column":"time","order_by":["time"]}"#,
                    ),
                )
                .await;
            assert_eq!(table.status, 201, "{}", String::from_utf8_lossy(&table.body));
            let ins =
                world.call(0, "POST", "/v1/dbs/d/events/clicks/rows", &token, Bytes::from(r#"{"rows":[{}]}"#)).await;
            assert_eq!(ins.status, 201, "{}", String::from_utf8_lossy(&ins.body));
            // Wait for maintenance to run. The event must remain because the worker stamped it with store time.
            tokio::time::sleep(Duration::from_secs(2)).await;
            let q = world
                .call(
                    0,
                    "POST",
                    "/v1/dbs/d/events/clicks/rows/query",
                    &token,
                    Bytes::from(r#"{"from":0,"to":"2100-01-01","consistency":"strong"}"#),
                )
                .await;
            assert_eq!(q.status, 200, "{}", String::from_utf8_lossy(&q.body));
            assert_eq!(q.json()["rows"].as_array().map(Vec::len), Some(1), "{}", q.json());

            // Verify store metrics and Server-Timing count each tenant object-store call once.
            let reset = world.call(0, "DELETE", "/v1/admin/metrics", &token, Bytes::new()).await;
            assert_eq!(reset.status, 200, "{}", String::from_utf8_lossy(&reset.body));
            let before = world.store.total();
            let put = world.call(0, "PUT", "/v1/dbs/d/kv/k", &token, Bytes::from_static(b"v")).await;
            assert_eq!(put.status, 200, "{}", String::from_utf8_lossy(&put.body));
            let delta = world.store.total().minus(&before);
            let actual_puts = delta.puts as u64;
            assert!(actual_puts >= 1);

            let metrics = world.json(0, "GET", "/v1/admin/metrics", &token, serde_json::Value::Null).await;
            let reported_puts = metrics["store"]["manifest.put"]["count"].as_u64().unwrap_or(0)
                + metrics["store"]["segment.put"]["count"].as_u64().unwrap_or(0);
            assert_eq!(reported_puts, actual_puts, "metrics={metrics}");

            let timing_get = {
                tokio::time::sleep(Duration::from_millis(node.cfg.engine.read_lease_ms + 1_000)).await;
                let before_get = world.store.total();
                let get = world.call(0, "GET", "/v1/dbs/d/kv/k", &token, Bytes::new()).await;
                assert_eq!(get.status, 200, "{}", String::from_utf8_lossy(&get.body));
                let delta_get = world.store.total().minus(&before_get);
                assert_eq!(delta_get.gets as u64, 1);
                get.headers.get("server-timing").and_then(|v| v.to_str().ok()).unwrap_or("").to_string()
            };
            assert!(timing_get.contains("store;dur=50.0;desc=1"), "Server-Timing: {timing_get}");
        });
    }

    #[test]
    fn shutdown_prevents_new_worker_unreleased_leases() {
        run_paused(async {
            let world = World::new(2, 200).await;
            for i in 0..2 {
                world.node(i).refresh_members().await.unwrap();
            }
            let alice = world.signup(0, "alice@shutdown.test").await;
            let bob = world.signup(0, "bob@shutdown.test").await;
            let a1_id = world.create_db(0, &alice, "a1").await;
            world.create_db(0, &bob, "b1").await;
            let live = world.node(0).live_members();
            let home_id = cluster::rendezvous(&a1_id, &live).unwrap().id.clone();
            let home = (0..2).find(|&i| world.node(i).id == home_id).unwrap();
            let other = 1 - home;
            // The non-home node forwards the write to `home` without starting a worker on `other`.
            let r = world.call(other, "PUT", "/v1/dbs/a1/kv/k", &alice, Bytes::from_static(b"1")).await;
            assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
            assert!(world.node(other).workers().is_empty(), "non-home node spawned a worker while forwarding");

            // Start shutting down `home` while an in-flight write for Bob arrives on `home`.
            let departing = world.node(home).clone();
            let departing_router = departing.router().unwrap();
            let bob_token = bob.clone();
            let (sd_tx, sd_rx) = tokio::sync::oneshot::channel();
            let departing_sd = departing.clone();
            world.node(other).env.spawn(async move {
                let _ = sd_tx.send(departing_sd.shutdown().await);
            });
            // Let shutdown enter Leave/release_leases, then send Bob's write directly to `home` without forwarding.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let req = Request::builder()
                .method("PUT")
                .uri("/v1/dbs/b1/kv/k")
                .header("authorization", format!("Bearer {bob_token}"))
                .header("x-baserunna-hops", "2")
                .body(Body::from("2"))
                .unwrap();
            let inflight = departing_router.oneshot(req).await.unwrap();
            assert_eq!(inflight.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            let _ = sd_rx.await.unwrap();
            world.node(other).refresh_members().await.unwrap();

            // Bob's write on the remaining node must succeed immediately without a stale lease.
            let r = world.call(other, "PUT", "/v1/dbs/b1/kv/k", &bob, Bytes::from_static(b"3")).await;
            assert_eq!(r.status, 200, "remaining node saw stale lease: {}", String::from_utf8_lossy(&r.body));
        });
    }

    #[test]
    fn cold_home_forwards_to_peer_lease_holder() {
        run_paused(async {
            let world = World::with_config(2, 1, |c| {
                c.engine.value_inline_max = 1024;
                c.engine.blob_chunk_size = 4096;
            })
            .await;
            for i in 0..2 {
                world.node(i).refresh_members().await.unwrap();
            }
            let token = world.signup(0, "cold@workers.test").await;
            let db_id = world.create_db(0, &token, "d").await;
            let live = world.node(0).live_members();
            let home_id = cluster::rendezvous(&db_id, &live).unwrap().id.clone();
            let home = (0..2).find(|&i| world.node(i).id == home_id).unwrap();
            let other = 1 - home;

            // Pin the initial write on `other` so `other` holds the lease while `home` is cold.
            let init = Request::builder()
                .method("PUT")
                .uri("/v1/dbs/d/kv/init")
                .header("authorization", format!("Bearer {token}"))
                .header("x-baserunna-hops", "2")
                .body(Body::from("1"))
                .unwrap();
            assert_eq!(world.node(other).router().unwrap().oneshot(init).await.unwrap().status(), http::StatusCode::OK);
            assert!(world.node(home).workers().is_empty());

            // Cold `home` forwards `BeginTxn` to `other`, so follow-up ops and commit succeed.
            let begun = world.call(home, "POST", "/v1/dbs/d/transactions", &token, Bytes::from("{}")).await;
            assert_eq!(begun.status, 201, "{}", String::from_utf8_lossy(&begun.body));
            let txn_id = begun.json()["txn_id"].as_str().unwrap().to_string();
            let op = world
                .call(
                    home,
                    "POST",
                    &format!("/v1/dbs/d/transactions/{txn_id}/ops"),
                    &token,
                    Bytes::from(r#"{"ops":[{"put":{"key":"k","value":"v"}}]}"#),
                )
                .await;
            assert_eq!(op.status, 200, "{}", String::from_utf8_lossy(&op.body));
            let committed = world
                .call(home, "POST", &format!("/v1/dbs/d/transactions/{txn_id}/commit"), &token, Bytes::from("{}"))
                .await;
            assert_eq!(committed.status, 200, "{}", String::from_utf8_lossy(&committed.body));
            let got = world.call(home, "GET", "/v1/dbs/d/kv/k", &token, Bytes::new()).await;
            assert_eq!((got.status, got.body.as_ref()), (200, b"v".as_slice()));

            // Evict `d` on `home` so `home` is cold again; a streamed upload forwards to `other` directly.
            let owner = world.node(0).db_owner(&db_id).await.unwrap().unwrap();
            world.node(home).worker(&owner).unwrap().engine.forget(&db_id);
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tx.send(Bytes::from(vec![b'z'; 8192])).await.unwrap();
            drop(tx);
            let req = Request::builder()
                .method("PUT")
                .uri("/v1/dbs/d/kv/big")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::new(ChannelBody(rx)))
                .unwrap();
            assert_eq!(world.node(home).router().unwrap().oneshot(req).await.unwrap().status(), http::StatusCode::OK);
            let got = world.call(home, "GET", "/v1/dbs/d/kv/big", &token, Bytes::new()).await;
            assert_eq!((got.status, got.body.len()), (200, 8192));
        });
    }
}
