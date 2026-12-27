//! Integration tests for out-of-process owner workers over Unix domain sockets.

use axum::body::Body;
use baserunna::cgroup::CgroupConfig;
use baserunna::cluster::{self, HttpTransport, Transport};
use baserunna::node::{Node, NodeConfig, Services};
use baserunna::sim::cost::{call_router, node_config};
use baserunna::worker_process::{ProcessWorkerConfig, WorkerMode};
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

fn worker_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_baserunna"))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!(
            "baserunna-test-{prefix}-{}-{}",
            std::process::id(),
            Env::real().random_hex(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn process_node_config(name: &str, addr: &str, store_dir: &Path, lease_ms: u64) -> NodeConfig {
    let mut cfg = node_config(name, addr);
    cfg.heartbeat_ms = 10_000;
    cfg.members_refresh_ms = 500;
    cfg.worker.watch_poll_ms = 5_000;
    cfg.worker.event_insert_buffer_ms = 25;
    cfg.worker.engine.lease_ms = lease_ms;
    cfg.worker.engine.read_lease_ms = cfg.worker.engine.read_lease_ms.max(lease_ms);
    cfg.worker.engine.commit_timeout_ms = 5_000;
    cfg.worker_mode = WorkerMode::Process(ProcessWorkerConfig {
        worker_bin: worker_bin(),
        store_url: format!("fs:{}", store_dir.display()),
        disk_cache: None,
        worker_threads: 1,
        cgroups: CgroupConfig::default(),
    });
    cfg
}

async fn call_json(app: &axum::Router, method: &str, uri: &str, token: &str, body: Json) -> (u16, Json) {
    let r = call_router(app, method, uri, token, Bytes::from(body.to_string())).await;
    (r.status, r.json())
}

async fn signup(app: &axum::Router, email: &str) -> (String, String) {
    let (s, j) =
        call_json(app, "POST", "/v1/auth/signup", "", json!({"email": email, "password": "password-123"})).await;
    assert_eq!(s, 201, "signup {email}: {j}");
    (j["token"].as_str().unwrap().to_string(), j["user"]["id"].as_str().unwrap().to_string())
}

async fn create_db(app: &axum::Router, token: &str, name: &str) -> String {
    let (s, j) = call_json(app, "POST", "/v1/dbs", token, json!({"name": name})).await;
    assert_eq!(s, 201, "create db {name}: {j}");
    j["id"].as_str().unwrap().to_string()
}

/// Returns the parent PID of `pid` if the process exists and is not a zombie.
fn proc_ppid_if_alive(pid: u32) -> Option<u32> {
    if pid == 0 {
        return None;
    }
    let text = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, rest) = text.rsplit_once(')')?;
    let mut fields = rest.split_whitespace();
    if fields.next() == Some("Z") {
        return None;
    }
    fields.next()?.parse().ok()
}

fn kill_pid(pid: u32) {
    let status = Command::new("kill").args(["-9", &pid.to_string()]).status().expect("kill");
    assert!(status.success(), "kill -9 {pid} failed");
}

fn child_pids_of(ppid: u32) -> Vec<u32> {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| e.file_name().to_string_lossy().parse::<u32>().ok())
        .filter(|&pid| proc_ppid_if_alive(pid) == Some(ppid))
        .collect()
}

async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    pred()
}

struct LiveServer {
    node: Arc<Node>,
    task: tokio::task::JoinHandle<()>,
}

impl LiveServer {
    async fn start(name: &str, store_dir: &Path, lease_ms: u64) -> LiveServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let cfg = process_node_config(name, &addr, store_dir, lease_ms);
        let store: DynStore = Arc::new(FsStore::new(store_dir).unwrap());
        let services = Services { transport: Arc::new(HttpTransport::new()), oidc: None, mailer: None };
        let node = Node::start(cfg, Arc::new(Env::real()), store, services).await.unwrap();
        let router = baserunna::api::router(node.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        LiveServer { node, task }
    }

    async fn shutdown(self) -> Vec<String> {
        let released = self.node.shutdown().await;
        self.task.abort();
        released
    }
}

#[tokio::test]
async fn distinct_owner_processes_isolate_and_recover_from_crash() {
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Warn));
    let dir = TempDir::new("iso");
    let store: DynStore = Arc::new(FsStore::new(dir.path()).unwrap());
    let cfg = process_node_config("n1", "http://127.0.0.1:0", dir.path(), 600);
    let node = Node::start(cfg, Arc::new(Env::real()), store, Services::local()).await.unwrap();
    let app = baserunna::api::router(node.clone());

    let (alice, alice_id) = signup(&app, "alice@iso.test").await;
    let (bob, bob_id) = signup(&app, "bob@iso.test").await;
    create_db(&app, &alice, "app").await;
    create_db(&app, &bob, "app").await;

    // Exercise HTTP/1.1 PUT, Server-Timing propagation, and HTTP/2 GET over the Unix socket transport.
    let r = call_router(&app, "PUT", "/v1/dbs/app/kv/hello", &alice, Bytes::from("world")).await;
    assert_eq!(r.status, 200);
    assert!(r.headers.contains_key("server-timing"), "expected Server-Timing header from worker");
    let h2_req = Request::builder()
        .method("GET")
        .uri("/v1/dbs/app/kv/hello")
        .version(http::Version::HTTP_2)
        .header("authorization", format!("Bearer {alice}"))
        .body(Body::empty())
        .unwrap();
    let h2_resp = app.clone().oneshot(h2_req).await.unwrap();
    assert_eq!(h2_resp.status(), 200, "HTTP/2 request failed over Unix HTTP/1.1 transport");

    let r = call_router(&app, "PUT", "/v1/dbs/app/kv/k", &bob, Bytes::from("bob-v1")).await;
    assert_eq!(r.status, 200);

    let alice_pid = node.worker_pool.worker_pid(&alice_id).expect("alice worker pid");
    let bob_pid = node.worker_pool.worker_pid(&bob_id).expect("bob worker pid");
    let server_pid = std::process::id();
    assert_ne!(alice_pid, server_pid);
    assert_ne!(bob_pid, server_pid);
    assert_ne!(alice_pid, bob_pid);
    assert_eq!(node.engine.open_count(), 1, "server engine should only hold sys db");

    // Crash Alice's worker process abruptly.
    kill_pid(alice_pid);
    assert!(wait_until(Duration::from_secs(3), || node.worker_pool.worker_pid(&alice_id).is_none()).await);

    // Bob's worker stays alive with the same PID and serves writes without disruption.
    assert_eq!(node.worker_pool.worker_pid(&bob_id), Some(bob_pid));
    let r = call_router(&app, "PUT", "/v1/dbs/app/kv/k", &bob, Bytes::from("bob-v2")).await;
    assert_eq!(r.status, 200);
    let r = call_router(&app, "GET", "/v1/dbs/app/kv/k", &bob, Bytes::new()).await;
    assert_eq!((r.status, r.body.as_ref()), (200, b"bob-v2".as_slice()));

    // Alice's next read starts a new worker and returns her committed data.
    let r = call_router(&app, "GET", "/v1/dbs/app/kv/hello", &alice, Bytes::new()).await;
    assert_eq!((r.status, r.body.as_ref()), (200, b"world".as_slice()));
    let alice_pid_2 = node.worker_pool.worker_pid(&alice_id).expect("respawned alice worker");
    assert_ne!(alice_pid_2, alice_pid);

    // Alice's next write succeeds after the dead worker's lease expires.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let r = call_router(&app, "PUT", "/v1/dbs/app/kv/hello", &alice, Bytes::from("after-crash")).await;
        if r.status == 200 {
            break;
        }
        assert!(Instant::now() < deadline, "write after crash did not recover; last status {}", r.status);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Deleting an account marks its personal database manifests as deleted in the worker.
    // Use Bob because Alice is the sole admin.
    let (s, _) = call_json(&app, "DELETE", "/v1/me", &bob, json!({"password": "password-123"})).await;
    assert_eq!(s, 200);

    node.shutdown().await;
}

#[tokio::test]
async fn streaming_blob_upload_and_live_sse_over_unix_sockets() {
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Warn));
    let dir = TempDir::new("stream");
    let store: DynStore = Arc::new(FsStore::new(dir.path()).unwrap());
    let cfg = process_node_config("n1", "http://127.0.0.1:0", dir.path(), 5_000);
    let node = Node::start(cfg, Arc::new(Env::real()), store, Services::local()).await.unwrap();
    let app = baserunna::api::router(node.clone());

    let (alice, _) = signup(&app, "alice@stream.test").await;
    create_db(&app, &alice, "app").await;
    let (s, _) = call_json(&app, "POST", "/v1/dbs/app/streams", &alice, json!({"name": "events"})).await;
    assert_eq!(s, 201);

    // 1. Live SSE stream over Unix socket delivers a frame immediately on append.
    let sse_req = Request::builder()
        .method("GET")
        .uri("/v1/dbs/app/streams/events/records?format=sse&wait_ms=10000")
        .header("authorization", format!("Bearer {alice}"))
        .body(Body::empty())
        .unwrap();
    let mut sse_resp = app.clone().oneshot(sse_req).await.unwrap();
    assert_eq!(sse_resp.status(), 200);
    assert!(
        sse_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("text/event-stream"))
    );

    let (s, _) = call_json(
        &app,
        "POST",
        "/v1/dbs/app/streams/events/records",
        &alice,
        json!({"records": [{"value": "live-ping"}]}),
    )
    .await;
    assert!(s == 200 || s == 201, "append returned {s}");

    let frame = tokio::time::timeout(Duration::from_secs(3), async {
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
    assert!(frame.contains("live-ping"), "unexpected SSE payload: {frame}");
    drop(sse_resp);

    // 2. Stream a chunked blob upload over the Unix socket and read it back.
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<Bytes, std::io::Error>>(4);
    let stream = futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
    let upload_req = Request::builder()
        .method("POST")
        .uri("/v1/dbs/app/blobs")
        .header("authorization", format!("Bearer {alice}"))
        .header("content-type", "application/octet-stream")
        .body(Body::from_stream(stream))
        .unwrap();
    let app_clone = app.clone();
    let upload_task = tokio::spawn(async move {
        let resp = app_clone.oneshot(upload_req).await.unwrap();
        let status = resp.status().as_u16();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, body)
    });

    let part1 = vec![0xABu8; 64 * 1024];
    let part2 = vec![0xCDu8; 64 * 1024];
    tx.send(Ok(Bytes::from(part1.clone()))).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    tx.send(Ok(Bytes::from(part2.clone()))).await.unwrap();
    drop(tx);

    let (status, body) = upload_task.await.unwrap();
    assert_eq!(status, 201, "blob stage failed: {}", String::from_utf8_lossy(&body));
    let staged: Json = serde_json::from_slice(&body).unwrap();
    let blob_id = staged["blob_id"].as_str().unwrap().to_string();

    // Commit a KV key referencing the staged blob, then download it.
    let (s, j) =
        call_json(&app, "POST", "/v1/dbs/app/txn", &alice, json!({"ops": [{"put": {"key": "b", "blob_id": blob_id}}]}))
            .await;
    assert_eq!(s, 200, "txn put blob: {j}");
    let r = call_router(&app, "GET", &format!("/v1/dbs/app/blobs/{blob_id}"), &alice, Bytes::new()).await;
    assert_eq!(r.status, 200);
    let mut expected = part1;
    expected.extend_from_slice(&part2);
    assert_eq!(r.body.as_ref(), expected.as_slice());

    node.shutdown().await;
}

#[tokio::test]
async fn graceful_shutdown_releases_leases_and_cleans_runtime_dir() {
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Warn));
    let dir = TempDir::new("shutdown");
    let store1: DynStore = Arc::new(FsStore::new(dir.path()).unwrap());
    let store2: DynStore = Arc::new(FsStore::new(dir.path()).unwrap());
    // Long lease TTL ensures node 2 can only write immediately if node 1 released its lease.
    let n1 = Node::start(
        process_node_config("n1", "http://127.0.0.1:18081", dir.path(), 30_000),
        Arc::new(Env::real()),
        store1,
        Services::local(),
    )
    .await
    .unwrap();
    let app1 = baserunna::api::router(n1.clone());
    let (alice, alice_id) = signup(&app1, "alice@shut.test").await;
    let db_id = create_db(&app1, &alice, "app").await;
    let (bob, bob_id) = signup(&app1, "bob@shut.test").await;
    let _bob_db = create_db(&app1, &bob, "app").await;

    let r = call_router(&app1, "PUT", "/v1/dbs/app/kv/k", &alice, Bytes::from("v1")).await;
    assert_eq!(r.status, 200);

    let worker_pid = n1.worker_pool.worker_pid(&alice_id).expect("worker pid");
    assert_eq!(n1.worker_pool.worker_pid(&bob_id), None, "bob's worker must still be cold");
    let runtime_dir = n1.worker_pool.runtime_dir().unwrap().to_path_buf();
    assert!(runtime_dir.exists());

    // A cold worker spawned after drain and end_waits must not block long polls.
    n1.drain();
    n1.end_waits();
    let t_wait = Instant::now();
    let r = call_router(&app1, "GET", "/v1/dbs/app/changes?after=0&wait_ms=30000", &bob, Bytes::new()).await;
    assert_eq!(r.status, 200);
    assert!(t_wait.elapsed() < Duration::from_secs(3), "cold worker long poll stalled: {:?}", t_wait.elapsed());

    let released = n1.shutdown().await;
    assert!(released.contains(&db_id), "expected {db_id} in released leases: {released:?}");
    assert!(
        wait_until(Duration::from_secs(3), || proc_ppid_if_alive(worker_pid).is_none()).await,
        "worker still alive"
    );
    assert!(!runtime_dir.exists(), "runtime dir should be cleaned up on shutdown");

    // Start node 2 and write immediately without waiting for the 30s lease TTL.
    let n2 = Node::start(
        process_node_config("n2", "http://127.0.0.1:18082", dir.path(), 30_000),
        Arc::new(Env::real()),
        store2,
        Services::local(),
    )
    .await
    .unwrap();
    let app2 = baserunna::api::router(n2.clone());
    let t0 = Instant::now();
    let r = call_router(&app2, "PUT", "/v1/dbs/app/kv/k", &alice, Bytes::from("v2")).await;
    assert_eq!(r.status, 200);
    assert!(t0.elapsed() < Duration::from_secs(5), "takeover took {:?}", t0.elapsed());

    n2.shutdown().await;
}

#[tokio::test]
async fn cluster_forwarding_cold_home_notices_and_event_bind() {
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Warn));
    let dir = TempDir::new("cluster");
    let s1 = LiveServer::start("n1", dir.path(), 5_000).await;
    let s2 = LiveServer::start("n2", dir.path(), 5_000).await;
    s1.node.refresh_members().await.unwrap();
    s2.node.refresh_members().await.unwrap();

    let app1 = s1.node.router().unwrap();
    let (alice, _) = signup(&app1, "alice@cluster.test").await;
    let db_id = create_db(&app1, &alice, "app").await;

    let live = s1.node.live_members();
    let home_id = cluster::rendezvous(&db_id, &live).unwrap().id.clone();
    let (home, non_home) = if home_id == s1.node.id { (&s1, &s2) } else { (&s2, &s1) };
    let home_app = home.node.router().unwrap();
    let non_home_app = non_home.node.router().unwrap();

    // 1. Forward a write from non_home to home without starting a worker on non_home.
    let r = call_router(&non_home_app, "PUT", "/v1/dbs/app/kv/k1", &alice, Bytes::from("v1")).await;
    assert_eq!(r.status, 200);
    assert_eq!(non_home.node.worker_pool.worker_count(), 0);
    assert_eq!(home.node.worker_pool.worker_count(), 1);

    // 2. Forward an event bulk bind from the non_home worker to the home lease holder over host.sock.
    let (s, j) = call_json(
        &home_app,
        "POST",
        "/v1/dbs/app/events",
        &alice,
        json!({
            "name": "clicks",
            "columns": [{"name": "ts", "type": "time"}, {"name": "uid", "type": "string"}],
            "time_column": "ts",
            "order_by": ["ts"]
        }),
    )
    .await;
    assert_eq!(s, 201, "create event table: {j}");
    let (s, j) = call_json(
        &non_home_app,
        "POST",
        "/v1/dbs/app/events/clicks/rows",
        &alice,
        json!({"rows": [{"ts": 1000, "uid": "u1"}, {"ts": 2000, "uid": "u2"}]}),
    )
    .await;
    assert!(s == 200 || s == 201, "event insert via non_home ({s}): {j}");
    let (s, q) = call_json(
        &home_app,
        "POST",
        "/v1/dbs/app/events/clicks/rows/query",
        &alice,
        json!({"from": 0, "to": "2100-01-01"}),
    )
    .await;
    assert_eq!(s, 200, "event query: {q}");
    assert_eq!(q["rows"].as_array().map(Vec::len), Some(2));

    // 3. Cold-home lease discovery and commit notice wakeup across real worker processes.
    // Use Bob so the rendezvous home has not started a worker for Bob yet.
    let (bob, bob_id) = signup(&app1, "bob@cluster.test").await;
    let bob_db = create_db(&app1, &bob, "cold").await;
    let bob_home_id = cluster::rendezvous(&bob_db, &live).unwrap().id.clone();
    let (bob_home, bob_other) = if bob_home_id == s1.node.id { (&s1, &s2) } else { (&s2, &s1) };
    let bob_home_app = bob_home.node.router().unwrap();
    let bob_other_app = bob_other.node.router().unwrap();

    // Pin initial read and write on bob_other with x-baserunna-hops=2 so bob_home stays cold.
    for (method, uri, body) in [("GET", "/v1/dbs/cold/kv", ""), ("PUT", "/v1/dbs/cold/kv/seed", "1")] {
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .header("authorization", format!("Bearer {bob}"))
            .header("x-baserunna-hops", "2")
            .body(Body::from(body))
            .unwrap();
        let resp = bob_other_app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), 200);
    }
    assert_eq!(bob_home.node.worker_pool.worker_pid(&bob_id), None, "bob_home must start cold");

    // 3a. Cold-home lease discovery: bob_home discovers the lease and forwards the write to bob_other.
    let r = call_router(&bob_home_app, "PUT", "/v1/dbs/cold/kv/fwd", &bob, Bytes::from("ok")).await;
    assert_eq!(r.status, 200, "cold-home write failed: {}", String::from_utf8_lossy(&r.body));

    // 3b. Commit notice: long-poll on bob_home wakes promptly after bob_other commits.
    let cur = call_router(&bob_home_app, "GET", "/v1/dbs/cold/changes?after=0", &bob, Bytes::new()).await;
    assert_eq!(cur.status, 200);
    let cur_v = cur.json()["version"].as_u64().unwrap();

    let bob_lp = bob.clone();
    let lp_app = bob_home_app.clone();
    let lp_uri = format!("/v1/dbs/cold/changes?after={cur_v}&wait_ms=10000");
    let lp = tokio::spawn(async move {
        let t0 = Instant::now();
        let r = call_router(&lp_app, "GET", &lp_uri, &bob_lp, Bytes::new()).await;
        (r, t0.elapsed())
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let r = call_router(&bob_other_app, "PUT", "/v1/dbs/cold/kv/wake", &bob, Bytes::from("now")).await;
    assert_eq!(r.status, 200);

    let (r, elapsed) = lp.await.unwrap();
    assert_eq!(r.status, 200);
    assert!(r.json()["version"].as_u64().unwrap() > cur_v);
    assert!(elapsed < Duration::from_secs(3), "commit notice did not wake long-poll promptly: {elapsed:?}");

    s1.shutdown().await;
    s2.shutdown().await;
}

#[tokio::test]
async fn child_workers_exit_after_parent_sigkill() {
    let dir = TempDir::new("orphan");
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let addr = format!("127.0.0.1:{port}");
    let url = format!("http://{addr}");

    let mut server = Command::new(worker_bin())
        .env("BASERUNNA_LISTEN", &addr)
        .env("BASERUNNA_ADVERTISE", &url)
        .env("BASERUNNA_STORE", format!("fs:{}", dir.path().display()))
        .env("BASERUNNA_WORKERS", "process")
        .env("BASERUNNA_WORKER_THREADS", "1")
        .env("BASERUNNA_SIGNUP", "open")
        .env("BASERUNNA_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn baserunna server");
    let server_pid = server.id();

    let http = HttpTransport::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let req = Request::get("/healthz").body(Body::empty()).unwrap();
        if let Ok(r) = http.call(&url, req).await
            && r.status().is_success()
        {
            break;
        }
        assert!(Instant::now() < deadline, "server never became healthy");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let req = Request::post("/v1/auth/signup")
        .header("content-type", "application/json")
        .body(Body::from(json!({"email": "alice@orphan.test", "password": "password-123"}).to_string()))
        .unwrap();
    let resp = http.call(&url, req).await.unwrap();
    assert_eq!(resp.status(), 201);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let token = serde_json::from_slice::<Json>(&body).unwrap()["token"].as_str().unwrap().to_string();

    let req = Request::post("/v1/dbs")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from(json!({"name": "app"}).to_string()))
        .unwrap();
    assert_eq!(http.call(&url, req).await.unwrap().status(), 201);

    let req = Request::put("/v1/dbs/app/kv/k")
        .header("authorization", format!("Bearer {token}"))
        .body(Body::from("v"))
        .unwrap();
    assert_eq!(http.call(&url, req).await.unwrap().status(), 200);

    let children = child_pids_of(server_pid);
    assert_eq!(children.len(), 1, "expected 1 child worker of server {server_pid}, found {children:?}");
    let worker_pid = children[0];

    // Abruptly kill the server with SIGKILL.
    server.kill().unwrap();
    let _ = server.wait();

    // The child worker detects stdin EOF and exits.
    assert!(
        wait_until(Duration::from_secs(5), || proc_ppid_if_alive(worker_pid).is_none()).await,
        "child worker {worker_pid} remained alive after parent SIGKILL"
    );
}
