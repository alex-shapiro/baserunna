//! Integration tests for out-of-process owner workers over Unix domain sockets.

use axum::body::Body;
use baserunna::cluster::{self, HttpTransport, Transport};
use baserunna::config::{CgroupConfig, NodeConfig, ProcessWorkerConfig, WorkerMode};
use baserunna::node::{Node, Services};
use baserunna::sim::cost::{Resp, call_router, node_config};
use baserunna_storage::store::{DynStore, FsStore};
use baserunna_util::env::Env;
use bytes::Bytes;
use http::Request;
use http_body_util::BodyExt;
use serde_json::{Value as Json, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tower::ServiceExt;

const SHORT_LEASE_MS: u64 = 600;
const CLUSTER_LEASE_MS: u64 = 5_000;
const LONG_LEASE_MS: u64 = 30_000;
const POLL_STEP: Duration = Duration::from_millis(25);
const WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const START_TIMEOUT: Duration = Duration::from_secs(10);
const FAST_TIMEOUT: Duration = Duration::from_secs(3);
const BLOB_PART_BYTES: usize = 64 * 1024;
const PASSWORD: &str = "password-123";

fn worker_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_baserunna"))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> TempDir {
        let dir =
            std::env::temp_dir().join(format!("br-test-{prefix}-{}-{}", std::process::id(), Env::real().random_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn process_cfg(name: &str, addr: &str, store_dir: &Path, lease_ms: u64) -> NodeConfig {
    let mut cfg = node_config(name, addr);
    cfg.heartbeat_ms = 10_000;
    cfg.members_refresh_ms = 500;
    cfg.worker.watch_poll_ms = 5_000;
    cfg.worker.event_insert_buffer_ms = 25;
    cfg.worker.engine.lease_ms = lease_ms;
    cfg.worker.engine.read_lease_ms = cfg.worker.engine.read_lease_ms.max(lease_ms);
    cfg.worker.engine.commit_timeout_ms = 5_000;
    cfg.worker_mode = WorkerMode::Process(ProcessWorkerConfig {
        worker_bin: Some(worker_bin()),
        store_url: format!("fs:{}", store_dir.display()),
        disk_cache: None,
        worker_threads: 1,
        cgroups: CgroupConfig::default(),
    });
    cfg
}

async fn start_local(name: &str, store_dir: &Path, lease_ms: u64) -> (Arc<Node>, axum::Router) {
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Warn));
    let store: DynStore = Arc::new(FsStore::new(store_dir).unwrap());
    let cfg = process_cfg(name, "http://127.0.0.1:0", store_dir, lease_ms);
    let node = Node::start(cfg, Arc::new(Env::real()), store, Services::local()).await.unwrap();
    let app = baserunna::api::router(node.clone());
    (node, app)
}

struct LiveServer {
    node: Arc<Node>,
    task: tokio::task::JoinHandle<()>,
}

impl LiveServer {
    async fn start(name: &str, store_dir: &Path, lease_ms: u64) -> LiveServer {
        baserunna_util::log::set_level(Some(baserunna_util::log::Level::Warn));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let store: DynStore = Arc::new(FsStore::new(store_dir).unwrap());
        let services = Services { transport: Arc::new(HttpTransport::new()), oidc: None, mailer: None };
        let node = Node::start(process_cfg(name, &addr, store_dir, lease_ms), Arc::new(Env::real()), store, services)
            .await
            .unwrap();
        let router = baserunna::api::router(node.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        LiveServer { node, task }
    }

    async fn shutdown(self) {
        self.node.shutdown().await;
        self.task.abort();
    }
}

async fn post_json(app: &axum::Router, uri: &str, token: &str, body: Json) -> Resp {
    call_router(app, "POST", uri, token, Bytes::from(body.to_string())).await
}

async fn signup(app: &axum::Router, email: &str) -> (String, String) {
    let r = post_json(app, "/v1/auth/signup", "", json!({"email": email, "password": PASSWORD})).await;
    assert_eq!(r.status, 201, "signup {email}: {}", r.json());
    let j = r.json();
    (j["token"].as_str().unwrap().into(), j["user"]["id"].as_str().unwrap().into())
}

async fn create_db(app: &axum::Router, token: &str, name: &str) -> String {
    let r = post_json(app, "/v1/dbs", token, json!({"name": name})).await;
    assert_eq!(r.status, 201, "create db {name}: {}", r.json());
    r.json()["id"].as_str().unwrap().into()
}

fn authed_req(method: &str, uri: &str, token: &str) -> http::request::Builder {
    let mut b = Request::builder().method(method).uri(uri);
    if !token.is_empty() {
        b = b.header("authorization", format!("Bearer {token}"));
    }
    b
}

/// Returns the parent PID of `pid` if the process exists and is not a zombie.
fn proc_ppid_if_alive(pid: u32) -> Option<u32> {
    if pid == 0 {
        return None;
    }
    let out = Command::new("ps").args(["-o", "ppid=,stat=", "-p", &pid.to_string()]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut fields = text.split_whitespace();
    let ppid = fields.next()?.parse().ok()?;
    let stat = fields.next()?;
    (!stat.starts_with('Z')).then_some(ppid)
}

fn child_pids_of(ppid: u32) -> Vec<u32> {
    let Ok(out) = Command::new("ps").args(["-e", "-o", "pid=,ppid=,stat="]).output() else {
        return Vec::new();
    };
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let pid: u32 = fields.next()?.parse().ok()?;
            let parent: u32 = fields.next()?.parse().ok()?;
            let stat = fields.next()?;
            (parent == ppid && !stat.starts_with('Z')).then_some(pid)
        })
        .collect()
}

async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(POLL_STEP).await;
    }
    pred()
}

#[tokio::test]
async fn distinct_owner_processes_isolate_and_recover_from_crash() {
    let dir = TempDir::new("iso");
    let (node, app) = start_local("n1", &dir.0, SHORT_LEASE_MS).await;

    let (alice, alice_id) = signup(&app, "alice@iso.test").await;
    let (bob, bob_id) = signup(&app, "bob@iso.test").await;
    create_db(&app, &alice, "app").await;
    create_db(&app, &bob, "app").await;

    // Exercise HTTP/1.1 PUT, Server-Timing propagation, and HTTP/2 GET over the Unix socket transport.
    let r = call_router(&app, "PUT", "/v1/dbs/app/kv/hello", &alice, Bytes::from("world")).await;
    assert_eq!(r.status, 200);
    assert!(r.headers.contains_key("server-timing"));
    let h2 =
        authed_req("GET", "/v1/dbs/app/kv/hello", &alice).version(http::Version::HTTP_2).body(Body::empty()).unwrap();
    assert_eq!(app.clone().oneshot(h2).await.unwrap().status(), 200);
    assert_eq!(call_router(&app, "PUT", "/v1/dbs/app/kv/k", &bob, Bytes::from("bob-v1")).await.status, 200);

    let alice_pid = node.worker_pool.worker_pid(&alice_id).unwrap();
    let bob_pid = node.worker_pool.worker_pid(&bob_id).unwrap();
    assert_ne!(alice_pid, std::process::id());
    assert_ne!(bob_pid, std::process::id());
    assert_ne!(alice_pid, bob_pid);
    assert_eq!(node.engine.open_count(), 1);

    // Crash Alice's worker abruptly.
    assert!(Command::new("kill").args(["-9", &alice_pid.to_string()]).status().unwrap().success());
    assert!(wait_until(FAST_TIMEOUT, || node.worker_pool.worker_pid(&alice_id).is_none()).await);

    // Bob keeps the same worker PID and serves reads and writes without interruption.
    assert_eq!(node.worker_pool.worker_pid(&bob_id), Some(bob_pid));
    assert_eq!(call_router(&app, "PUT", "/v1/dbs/app/kv/k", &bob, Bytes::from("bob-v2")).await.status, 200);
    let r = call_router(&app, "GET", "/v1/dbs/app/kv/k", &bob, Bytes::new()).await;
    assert_eq!((r.status, r.body.as_ref()), (200, b"bob-v2".as_slice()));

    // Alice's next read starts a new worker and returns her committed data.
    let r = call_router(&app, "GET", "/v1/dbs/app/kv/hello", &alice, Bytes::new()).await;
    assert_eq!((r.status, r.body.as_ref()), (200, b"world".as_slice()));
    assert_ne!(node.worker_pool.worker_pid(&alice_id), Some(alice_pid));

    // Alice's next write succeeds after the dead worker's lease expires.
    let deadline = Instant::now() + WAIT_TIMEOUT;
    while call_router(&app, "PUT", "/v1/dbs/app/kv/hello", &alice, Bytes::from("after-crash")).await.status != 200 {
        assert!(Instant::now() < deadline, "write after crash did not recover");
        tokio::time::sleep(POLL_STEP).await;
    }

    // Deleting an account marks its personal database manifests as deleted in the worker.
    let r = call_router(&app, "DELETE", "/v1/me", &bob, Bytes::from(json!({"password": PASSWORD}).to_string())).await;
    assert_eq!(r.status, 200);

    node.shutdown().await;
}

#[tokio::test]
async fn streaming_blob_upload_and_live_sse_over_unix_sockets() {
    let dir = TempDir::new("stream");
    let (node, app) = start_local("n1", &dir.0, CLUSTER_LEASE_MS).await;

    let (alice, _) = signup(&app, "alice@stream.test").await;
    create_db(&app, &alice, "app").await;
    assert_eq!(post_json(&app, "/v1/dbs/app/streams", &alice, json!({"name": "events"})).await.status, 201);

    // 1. Live SSE stream delivers a frame on append over the Unix socket.
    let sse_req = authed_req("GET", "/v1/dbs/app/streams/events/records?format=sse&wait_ms=10000", &alice)
        .body(Body::empty())
        .unwrap();
    let mut sse_resp = app.clone().oneshot(sse_req).await.unwrap();
    assert_eq!(sse_resp.status(), 200);
    assert!(sse_resp.headers()["content-type"].to_str().unwrap().contains("text/event-stream"));

    let r = post_json(&app, "/v1/dbs/app/streams/events/records", &alice, json!({"records": [{"value": "live-ping"}]}))
        .await;
    assert!(matches!(r.status, 200 | 201));
    let frame = tokio::time::timeout(FAST_TIMEOUT, async {
        let mut text = String::new();
        while let Some(Ok(f)) = sse_resp.body_mut().frame().await {
            if let Ok(data) = f.into_data() {
                text.push_str(&String::from_utf8_lossy(&data));
                if text.contains("live-ping") {
                    return text;
                }
            }
        }
        text
    })
    .await
    .expect("SSE frame timed out");
    assert!(frame.contains("live-ping"));
    drop(sse_resp);

    // 2. Stream a chunked blob upload over the Unix socket and read it back.
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<Bytes, std::io::Error>>(4);
    let stream = futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
    let upload_req = authed_req("POST", "/v1/dbs/app/blobs", &alice)
        .header("content-type", "application/octet-stream")
        .body(Body::from_stream(stream))
        .unwrap();
    let app_clone = app.clone();
    let upload = tokio::spawn(async move {
        let resp = app_clone.oneshot(upload_req).await.unwrap();
        (resp.status().as_u16(), resp.into_body().collect().await.unwrap().to_bytes())
    });

    let part1 = vec![0xABu8; BLOB_PART_BYTES];
    let part2 = vec![0xCDu8; BLOB_PART_BYTES];
    tx.send(Ok(Bytes::from(part1.clone()))).await.unwrap();
    tokio::time::sleep(POLL_STEP).await;
    tx.send(Ok(Bytes::from(part2.clone()))).await.unwrap();
    drop(tx);

    let (status, body) = upload.await.unwrap();
    assert_eq!(status, 201);
    let blob_id = serde_json::from_slice::<Json>(&body).unwrap()["blob_id"].as_str().unwrap().to_string();
    assert_eq!(
        post_json(&app, "/v1/dbs/app/txn", &alice, json!({"ops": [{"put": {"key": "b", "blob_id": blob_id}}]}))
            .await
            .status,
        200
    );
    let r = call_router(&app, "GET", &format!("/v1/dbs/app/blobs/{blob_id}"), &alice, Bytes::new()).await;
    assert_eq!(r.status, 200);
    assert_eq!(r.body.as_ref(), [part1, part2].concat().as_slice());

    node.shutdown().await;
}

#[tokio::test]
async fn graceful_shutdown_releases_leases_and_cleans_runtime_dir() {
    let dir = TempDir::new("shutdown");
    let (n1, app1) = start_local("n1", &dir.0, LONG_LEASE_MS).await;

    let (alice, alice_id) = signup(&app1, "alice@shut.test").await;
    let db_id = create_db(&app1, &alice, "app").await;
    let (bob, bob_id) = signup(&app1, "bob@shut.test").await;
    create_db(&app1, &bob, "app").await;

    assert_eq!(call_router(&app1, "PUT", "/v1/dbs/app/kv/k", &alice, Bytes::from("v1")).await.status, 200);
    let worker_pid = n1.worker_pool.worker_pid(&alice_id).unwrap();
    assert_eq!(n1.worker_pool.worker_pid(&bob_id), None);
    let runtime_dir = n1.worker_pool.runtime_dir().unwrap().to_path_buf();
    assert!(runtime_dir.exists());

    // A cold worker spawned after drain and end_waits must return from long polls immediately.
    n1.drain();
    n1.end_waits();
    let t_wait = Instant::now();
    assert_eq!(
        call_router(&app1, "GET", "/v1/dbs/app/changes?after=0&wait_ms=30000", &bob, Bytes::new()).await.status,
        200
    );
    assert!(t_wait.elapsed() < FAST_TIMEOUT);

    let released = n1.shutdown().await;
    assert!(released.contains(&db_id));
    assert!(wait_until(FAST_TIMEOUT, || proc_ppid_if_alive(worker_pid).is_none()).await);
    assert!(!runtime_dir.exists());

    // Node 2 writes immediately without waiting for the 30s lease TTL.
    let (n2, app2) = start_local("n2", &dir.0, LONG_LEASE_MS).await;
    let t0 = Instant::now();
    assert_eq!(call_router(&app2, "PUT", "/v1/dbs/app/kv/k", &alice, Bytes::from("v2")).await.status, 200);
    assert!(t0.elapsed() < WAIT_TIMEOUT);
    n2.shutdown().await;
}

#[tokio::test]
async fn cluster_forwarding_cold_home_notices_and_event_bind() {
    let dir = TempDir::new("cluster");
    let s1 = LiveServer::start("n1", &dir.0, CLUSTER_LEASE_MS).await;
    let s2 = LiveServer::start("n2", &dir.0, CLUSTER_LEASE_MS).await;
    s1.node.refresh_members().await.unwrap();
    s2.node.refresh_members().await.unwrap();

    let app1 = s1.node.router().unwrap();
    let (alice, _) = signup(&app1, "alice@cluster.test").await;
    let db_id = create_db(&app1, &alice, "app").await;
    let live = s1.node.live_members();
    let home_id = cluster::rendezvous(&db_id, &live).unwrap().id.clone();
    let (home, non_home) = if home_id == s1.node.id { (&s1, &s2) } else { (&s2, &s1) };
    let (home_app, non_home_app) = (home.node.router().unwrap(), non_home.node.router().unwrap());

    // 1. Forward a write from non_home to home without starting a worker on non_home.
    assert_eq!(call_router(&non_home_app, "PUT", "/v1/dbs/app/kv/k1", &alice, Bytes::from("v1")).await.status, 200);
    assert_eq!((non_home.node.worker_pool.worker_count(), home.node.worker_pool.worker_count()), (0, 1));

    // 2. Forward an event bulk bind from the non_home worker to the home lease holder over host.sock.
    let schema = json!({
        "name": "clicks",
        "columns": [{"name": "ts", "type": "time"}, {"name": "uid", "type": "string"}],
        "time_column": "ts",
        "order_by": ["ts"]
    });
    assert_eq!(post_json(&home_app, "/v1/dbs/app/events", &alice, schema).await.status, 201);
    let rows = json!({"rows": [{"ts": 1000, "uid": "u1"}, {"ts": 2000, "uid": "u2"}]});
    assert!(matches!(post_json(&non_home_app, "/v1/dbs/app/events/clicks/rows", &alice, rows).await.status, 200 | 201));
    let q =
        post_json(&home_app, "/v1/dbs/app/events/clicks/rows/query", &alice, json!({"from": 0, "to": "2100-01-01"}))
            .await;
    assert_eq!((q.status, q.json()["rows"].as_array().map(Vec::len)), (200, Some(2)));

    // 3. Cold-home lease discovery and commit notice wakeup using Bob, whose home has not started a worker yet.
    let (bob, bob_id) = signup(&app1, "bob@cluster.test").await;
    let bob_db = create_db(&app1, &bob, "cold").await;
    let bob_home_id = cluster::rendezvous(&bob_db, &live).unwrap().id.clone();
    let (bob_home, bob_other) = if bob_home_id == s1.node.id { (&s1, &s2) } else { (&s2, &s1) };
    let (bob_home_app, bob_other_app) = (bob_home.node.router().unwrap(), bob_other.node.router().unwrap());

    for (method, uri, body) in [("GET", "/v1/dbs/cold/kv", ""), ("PUT", "/v1/dbs/cold/kv/seed", "1")] {
        let req = authed_req(method, uri, &bob).header("x-baserunna-hops", "2").body(Body::from(body)).unwrap();
        assert_eq!(bob_other_app.clone().oneshot(req).await.unwrap().status(), 200);
    }
    assert_eq!(bob_home.node.worker_pool.worker_pid(&bob_id), None);

    // 3a. Cold bob_home discovers the lease on bob_other and forwards the write.
    assert_eq!(call_router(&bob_home_app, "PUT", "/v1/dbs/cold/kv/fwd", &bob, Bytes::from("ok")).await.status, 200);

    // 3b. A commit on bob_other wakes a long poll on bob_home via commit notice.
    let cur_v =
        call_router(&bob_home_app, "GET", "/v1/dbs/cold/changes?after=0", &bob, Bytes::new()).await.json()["version"]
            .as_u64()
            .unwrap();
    let (lp_app, lp_tok, lp_uri) =
        (bob_home_app.clone(), bob.clone(), format!("/v1/dbs/cold/changes?after={cur_v}&wait_ms=10000"));
    let lp = tokio::spawn(async move {
        let t0 = Instant::now();
        (call_router(&lp_app, "GET", &lp_uri, &lp_tok, Bytes::new()).await, t0.elapsed())
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(call_router(&bob_other_app, "PUT", "/v1/dbs/cold/kv/wake", &bob, Bytes::from("now")).await.status, 200);
    let (r, elapsed) = lp.await.unwrap();
    assert_eq!(r.status, 200);
    assert!(r.json()["version"].as_u64().unwrap() > cur_v);
    assert!(elapsed < FAST_TIMEOUT);

    s1.shutdown().await;
    s2.shutdown().await;
}

#[tokio::test]
async fn child_workers_exit_after_parent_sigkill() {
    let dir = TempDir::new("orphan");
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let addr = format!("127.0.0.1:{port}");
    let url = format!("http://{addr}");

    let mut server = Command::new(worker_bin())
        .envs([
            ("BASERUNNA_ADDR", addr.as_str()),
            ("BASERUNNA_PEER_URL", url.as_str()),
            ("BASERUNNA_STORE", &format!("fs:{}", dir.0.display())),
            ("BASERUNNA_WORKER_THREADS", "1"),
            ("BASERUNNA_SIGNUP_POLICY", "open"),
            ("BASERUNNA_LOG_LEVEL", "error"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let server_pid = server.id();

    let http = HttpTransport::new();
    let deadline = Instant::now() + START_TIMEOUT;
    while !matches!(
        http.call(&url, Request::get("/healthz").body(Body::empty()).unwrap()).await,
        Ok(r) if r.status().is_success()
    ) {
        assert!(Instant::now() < deadline, "server did not become healthy");
        tokio::time::sleep(POLL_STEP).await;
    }

    let req = authed_req("POST", "/v1/auth/signup", "")
        .header("content-type", "application/json")
        .body(Body::from(json!({"email": "alice@orphan.test", "password": PASSWORD}).to_string()))
        .unwrap();
    let resp = http.call(&url, req).await.unwrap();
    assert_eq!(resp.status(), 201);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let token = serde_json::from_slice::<Json>(&body).unwrap()["token"].as_str().unwrap().to_string();

    let create = authed_req("POST", "/v1/dbs", &token)
        .header("content-type", "application/json")
        .body(Body::from(json!({"name": "app"}).to_string()))
        .unwrap();
    assert_eq!(http.call(&url, create).await.unwrap().status(), 201);
    let put = authed_req("PUT", "/v1/dbs/app/kv/k", &token).body(Body::from("v")).unwrap();
    assert_eq!(http.call(&url, put).await.unwrap().status(), 200);

    let children = child_pids_of(server_pid);
    assert_eq!(children.len(), 1);
    let worker_pid = children[0];

    server.kill().unwrap();
    let _ = server.wait();
    assert!(wait_until(WAIT_TIMEOUT, || proc_ppid_if_alive(worker_pid).is_none()).await);
}

#[tokio::test]
async fn idle_workers_evict_after_timeout_and_respect_active_work() {
    const IDLE_EVICT_MS: u64 = 400;

    let dir = TempDir::new("idle-evict");
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Warn));
    let store: DynStore = Arc::new(FsStore::new(&dir.0).unwrap());
    let mut cfg = process_cfg("n1", "http://127.0.0.1:0", &dir.0, LONG_LEASE_MS);
    cfg.worker.db_idle_evict_ms = IDLE_EVICT_MS;
    let n1 = Node::start(cfg, Arc::new(Env::real()), store, Services::local()).await.unwrap();
    let app1 = baserunna::api::router(n1.clone());

    let (alice, alice_id) = signup(&app1, "alice@idle.test").await;
    let (bob, bob_id) = signup(&app1, "bob@idle.test").await;
    create_db(&app1, &alice, "app").await;
    create_db(&app1, &bob, "app").await;
    assert_eq!(post_json(&app1, "/v1/dbs/app/streams", &alice, json!({"name": "events"})).await.status, 201);
    assert_eq!(call_router(&app1, "PUT", "/v1/dbs/app/kv/seed", &alice, Bytes::from("ok")).await.status, 200);

    // Keep Alice busy with an open SSE response and Bob busy with an open interactive transaction.
    let sse_req = authed_req("GET", "/v1/dbs/app/streams/events/records?format=sse&wait_ms=10000", &alice)
        .body(Body::empty())
        .unwrap();
    let sse_resp = app1.clone().oneshot(sse_req).await.unwrap();
    assert_eq!(sse_resp.status(), 200);

    let begun = post_json(&app1, "/v1/dbs/app/transactions", &bob, json!({})).await;
    assert_eq!(begun.status, 201);
    let txn_id = begun.json()["txn_id"].as_str().unwrap().to_string();

    let alice_pid = n1.worker_pool.worker_pid(&alice_id).unwrap();
    let bob_pid = n1.worker_pool.worker_pid(&bob_id).unwrap();
    assert_eq!(call_router(&app1, "GET", "/healthz", "", Bytes::new()).await.json()["node"]["workers"], 2);

    // Neither worker stops while its SSE stream or interactive transaction stays open.
    tokio::time::sleep(Duration::from_millis(IDLE_EVICT_MS * 2 + 100)).await;
    assert_eq!(n1.worker_pool.worker_pid(&alice_id), Some(alice_pid));
    assert_eq!(n1.worker_pool.worker_pid(&bob_id), Some(bob_pid));

    let commit = post_json(
        &app1,
        &format!("/v1/dbs/app/transactions/{txn_id}/commit"),
        &bob,
        json!({"ops": [{"put": {"key": "k", "value": "v1"}}]}),
    )
    .await;
    assert_eq!(commit.status, 200);
    drop(sse_resp);

    // Once idle, both workers exit, release leases, and remove their Unix sockets.
    assert!(wait_until(WAIT_TIMEOUT, || n1.worker_pool.worker_count() == 0).await);
    assert_eq!(call_router(&app1, "GET", "/healthz", "", Bytes::new()).await.json()["node"]["workers"], 0);
    assert!(wait_until(FAST_TIMEOUT, || proc_ppid_if_alive(alice_pid).is_none()).await);
    assert!(wait_until(FAST_TIMEOUT, || proc_ppid_if_alive(bob_pid).is_none()).await);
    let runtime_dir = n1.worker_pool.runtime_dir().unwrap();
    let mut entries: Vec<String> = std::fs::read_dir(runtime_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    entries.sort();
    assert_eq!(entries, vec!["host.sock".to_string()]);

    // Node 2 writes immediately without waiting for the 30s lease TTL, proving Bob's worker released its lease.
    let (n2, app2) = start_local("n2", &dir.0, LONG_LEASE_MS).await;
    let t0 = Instant::now();
    assert_eq!(call_router(&app2, "PUT", "/v1/dbs/app/kv/k", &bob, Bytes::from("v2")).await.status, 200);
    assert!(t0.elapsed() < FAST_TIMEOUT);
    n2.shutdown().await;

    // A later request to Node 1 spawns a fresh worker for Alice and serves committed data.
    let r = call_router(&app1, "GET", "/v1/dbs/app/kv/seed", &alice, Bytes::new()).await;
    assert_eq!((r.status, r.body.as_ref()), (200, b"ok".as_slice()));
    let new_alice_pid = n1.worker_pool.worker_pid(&alice_id).unwrap();
    assert_ne!(new_alice_pid, alice_pid);

    n1.shutdown().await;
}
