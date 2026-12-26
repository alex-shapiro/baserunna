//! End-to-end integration tests for out-of-process owner workers over Unix domain sockets.

use axum::body::Body;
use baserunna::cluster::{self, HttpTransport};
use baserunna::limits::LimitConfig;
use baserunna::meta::SignupPolicy;
use baserunna::node::{Node, NodeConfig, Services};
use baserunna::worker_process::ProcessWorkersConfig;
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
    let mut cfg = NodeConfig {
        name: name.into(),
        addr: addr.into(),
        public_url: addr.into(),
        signup: SignupPolicy::Open,
        pbkdf2_iterations: 1000,
        limits: LimitConfig::unlimited(),
        heartbeat_ms: 10_000,
        members_refresh_ms: 500,
        watch_poll_ms: 5_000,
        event_insert_buffer_ms: 25,
        process_workers: Some(ProcessWorkersConfig {
            worker_bin: worker_bin(),
            store_url: format!("fs:{}", store_dir.display()),
            disk_cache: None,
            worker_threads: 1,
        }),
        ..NodeConfig::default()
    };
    cfg.engine.lease_ms = lease_ms;
    cfg.engine.read_lease_ms = cfg.engine.read_lease_ms.max(lease_ms);
    cfg.engine.commit_timeout_ms = 5_000;
    cfg
}

async fn call_app(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: &str,
    body: Bytes,
) -> (u16, http::HeaderMap, Bytes) {
    let mut b = Request::builder().method(method).uri(uri);
    if !token.is_empty() {
        b = b.header("authorization", format!("Bearer {token}"));
    }
    if !body.is_empty() && matches!(method, "POST" | "PATCH" | "DELETE") {
        b = b.header("content-type", "application/json");
    }
    let resp = app.clone().oneshot(b.body(Body::from(body)).unwrap()).await.unwrap();
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, bytes)
}

async fn call_json(app: &axum::Router, method: &str, uri: &str, token: &str, body: Json) -> (u16, Json) {
    let (status, _, bytes) = call_app(app, method, uri, token, Bytes::from(body.to_string())).await;
    let json = serde_json::from_slice(&bytes).unwrap_or(Json::Null);
    (status, json)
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

fn pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let stat = PathBuf::from(format!("/proc/{pid}/stat"));
    let Ok(text) = std::fs::read_to_string(stat) else {
        return false;
    };
    // Exclude zombie processes ('Z') that have already terminated.
    let state = text.rsplit_once(')').and_then(|(_, rest)| rest.trim_start().chars().next());
    state != Some('Z')
}

fn kill_pid(pid: u32) {
    let status = Command::new("kill").args(["-9", &pid.to_string()]).status().expect("kill");
    assert!(status.success(), "kill -9 {pid} failed");
}

fn child_pids_of(ppid: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return out;
    };
    for e in entries.flatten() {
        let Ok(pid) = e.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(status) = std::fs::read_to_string(e.path().join("status")) else {
            continue;
        };
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("PPid:")
                && rest.trim().parse::<u32>().ok() == Some(ppid)
                && pid_alive(pid)
            {
                out.push(pid);
            }
        }
    }
    out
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
    let pw = node.process_workers().unwrap();

    let (alice, alice_id) = signup(&app, "alice@iso.test").await;
    let (bob, bob_id) = signup(&app, "bob@iso.test").await;
    create_db(&app, &alice, "app").await;
    create_db(&app, &bob, "app").await;

    // Exercise KV with HTTP/1.1 and HTTP/2, table, and stream APIs on Alice, and KV on Bob.
    let (s, hdrs, _) = call_app(&app, "PUT", "/v1/dbs/app/kv/hello", &alice, Bytes::from("world")).await;
    assert_eq!(s, 200);
    assert!(hdrs.contains_key("server-timing"), "expected Server-Timing header from worker");
    let h2_req = Request::builder()
        .method("GET")
        .uri("/v1/dbs/app/kv/hello")
        .version(http::Version::HTTP_2)
        .header("authorization", format!("Bearer {alice}"))
        .body(Body::empty())
        .unwrap();
    let h2_resp = app.clone().oneshot(h2_req).await.unwrap();
    assert_eq!(h2_resp.status(), 200, "HTTP/2 request failed over Unix HTTP/1.1 transport");

    let (s, _) = call_json(
        &app,
        "POST",
        "/v1/dbs/app/tables",
        &alice,
        json!({"name": "users", "columns": [{"name": "id", "type": "int"}], "primary_key": ["id"]}),
    )
    .await;
    assert_eq!(s, 201);
    let (s, _) = call_json(&app, "POST", "/v1/dbs/app/tables/users/rows", &alice, json!({"rows": [{"id": 1}]})).await;
    assert_eq!(s, 201);

    let (s, _) = call_json(&app, "POST", "/v1/dbs/app/streams", &alice, json!({"name": "s"})).await;
    assert_eq!(s, 201);
    let (s, _) =
        call_json(&app, "POST", "/v1/dbs/app/streams/s/records", &alice, json!({"records": [{"value": "r1"}]})).await;
    assert!(s == 200 || s == 201, "append stream records returned {s}");

    let (s, _, _) = call_app(&app, "PUT", "/v1/dbs/app/kv/k", &bob, Bytes::from("bob-v1")).await;
    assert_eq!(s, 200);

    let alice_pid = pw.worker_pid(&alice_id).expect("alice worker pid");
    let bob_pid = pw.worker_pid(&bob_id).expect("bob worker pid");
    let server_pid = std::process::id();
    assert_ne!(alice_pid, server_pid);
    assert_ne!(bob_pid, server_pid);
    assert_ne!(alice_pid, bob_pid);
    assert_eq!(node.engine.open_count(), 1, "server engine should only hold sys db");

    // Crash Alice's worker process abruptly.
    kill_pid(alice_pid);
    assert!(wait_until(Duration::from_secs(3), || pw.worker_pid(&alice_id).is_none()).await);

    // Bob's worker stays alive with the same PID and serves writes without disruption.
    assert_eq!(pw.worker_pid(&bob_id), Some(bob_pid));
    let (s, _, _) = call_app(&app, "PUT", "/v1/dbs/app/kv/k", &bob, Bytes::from("bob-v2")).await;
    assert_eq!(s, 200);
    let (s, _, body) = call_app(&app, "GET", "/v1/dbs/app/kv/k", &bob, Bytes::new()).await;
    assert_eq!(s, 200);
    assert_eq!(body.as_ref(), b"bob-v2");

    // Alice's next read spawns a fresh worker immediately and sees her committed data.
    let (s, _, body) = call_app(&app, "GET", "/v1/dbs/app/kv/hello", &alice, Bytes::new()).await;
    assert_eq!(s, 200);
    assert_eq!(body.as_ref(), b"world");
    let alice_pid_2 = pw.worker_pid(&alice_id).expect("respawned alice worker");
    assert_ne!(alice_pid_2, alice_pid);

    // Alice's next write succeeds once the dead worker's short lease expires.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (s, _, _) = call_app(&app, "PUT", "/v1/dbs/app/kv/hello", &alice, Bytes::from("after-crash")).await;
        if s == 200 {
            break;
        }
        assert!(Instant::now() < deadline, "write after crash did not recover (last status {s})");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Account deletion marks personal DB manifests deleted across the worker boundary.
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

    // 2. Chunked streaming blob upload over Unix socket + byte-exact readback.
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
    let (s, _, got) = call_app(&app, "GET", &format!("/v1/dbs/app/blobs/{blob_id}"), &alice, Bytes::new()).await;
    assert_eq!(s, 200);
    let mut expected = part1;
    expected.extend_from_slice(&part2);
    assert_eq!(got.as_ref(), expected.as_slice());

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

    let (s, _, _) = call_app(&app1, "PUT", "/v1/dbs/app/kv/k", &alice, Bytes::from("v1")).await;
    assert_eq!(s, 200);

    let pw1 = n1.process_workers().unwrap();
    let worker_pid = pw1.worker_pid(&alice_id).expect("worker pid");
    assert_eq!(pw1.worker_pid(&bob_id), None, "bob's worker must still be cold");
    let runtime_dir = pw1.runtime_dir().to_path_buf();
    assert!(runtime_dir.exists());

    // A cold worker spawned after drain and end_waits must not block long polls.
    n1.drain();
    n1.end_waits();
    let t_wait = Instant::now();
    let (s, _, _) = call_app(&app1, "GET", "/v1/dbs/app/changes?after=0&wait_ms=30000", &bob, Bytes::new()).await;
    assert_eq!(s, 200);
    assert!(t_wait.elapsed() < Duration::from_secs(3), "cold worker long poll stalled: {:?}", t_wait.elapsed());

    let released = n1.shutdown().await;
    assert!(released.contains(&db_id), "expected {db_id} in released leases: {released:?}");
    assert!(wait_until(Duration::from_secs(3), || !pid_alive(worker_pid)).await, "worker pid still alive");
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
    let (s, _, _) = call_app(&app2, "PUT", "/v1/dbs/app/kv/k", &alice, Bytes::from("v2")).await;
    assert_eq!(s, 200);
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

    // 1. Write sent to non_home forwards to home without spawning a worker on non_home.
    let (s, _, _) = call_app(&non_home_app, "PUT", "/v1/dbs/app/kv/k1", &alice, Bytes::from("v1")).await;
    assert_eq!(s, 200);
    assert_eq!(non_home.node.process_workers().unwrap().worker_count(), 0);
    assert_eq!(home.node.process_workers().unwrap().worker_count(), 1);

    // 2. Event bulk bind forwards from non_home worker to home lease holder over host.sock.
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
    let (home_srv, non_home_srv) = if home_id == s1.node.id { (s1, s2) } else { (s2, s1) };
    home_srv.shutdown().await;
    let _ = non_home_srv.node.sys_read_strong().await.unwrap();
    non_home_srv.node.refresh_members().await.unwrap();

    // Read each database before acquiring its lease so a stale empty lease cache would bounce
    // forwarded writes once home2 joins.
    let nh_app = non_home_srv.node.router().unwrap();
    let mut leased = Vec::new();
    for i in 0..16 {
        let name = format!("cold{i}");
        let id = create_db(&nh_app, &alice, &name).await;
        let (s, _, _) = call_app(&nh_app, "GET", &format!("/v1/dbs/{name}/kv"), &alice, Bytes::new()).await;
        assert_eq!(s, 200);
        let (s, _, _) = call_app(&nh_app, "PUT", &format!("/v1/dbs/{name}/kv/seed"), &alice, Bytes::from("1")).await;
        assert_eq!(s, 200);
        leased.push((name, id));
    }

    let home2 = LiveServer::start("n3", dir.path(), 5_000).await;
    home2.node.refresh_members().await.unwrap();
    non_home_srv.node.refresh_members().await.unwrap();
    let live2 = home2.node.live_members();
    let home2_dbs: Vec<String> = leased
        .iter()
        .filter(|(_, id)| cluster::rendezvous(id, &live2).is_some_and(|n| n.id == home2.node.id))
        .map(|(name, _)| name.clone())
        .collect();
    assert!(!home2_dbs.is_empty(), "at least one of 16 databases should hash to home2");

    let home2_app = home2.node.router().unwrap();
    // 3a. Cold-home lease discovery: writes arriving at cold home2 discover non_home's lease and succeed.
    for name in &home2_dbs {
        let (s, _, body) =
            call_app(&home2_app, "PUT", &format!("/v1/dbs/{name}/kv/fwd"), &alice, Bytes::from("ok")).await;
        assert_eq!(s, 200, "cold-home write on {name} failed: {}", String::from_utf8_lossy(&body));
    }
    let watch_name = home2_dbs[0].clone();

    // 3b. Commit notice: long-poll on home2 wakes promptly after non_home commits.
    let (s, _, cur) =
        call_app(&home2_app, "GET", &format!("/v1/dbs/{watch_name}/changes?after=0"), &alice, Bytes::new()).await;
    assert_eq!(s, 200, "changes: {}", String::from_utf8_lossy(&cur));
    let cur_v = serde_json::from_slice::<Json>(&cur).unwrap()["version"].as_u64().unwrap();

    let alice_lp = alice.clone();
    let lp_app = home2_app.clone();
    let lp_uri = format!("/v1/dbs/{watch_name}/changes?after={cur_v}&wait_ms=10000");
    let lp = tokio::spawn(async move {
        let t0 = Instant::now();
        let (s, _, body) = call_app(&lp_app, "GET", &lp_uri, &alice_lp, Bytes::new()).await;
        (s, body, t0.elapsed())
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (s, _, _) =
        call_app(&nh_app, "PUT", &format!("/v1/dbs/{watch_name}/kv/wake"), &alice, Bytes::from("now")).await;
    assert_eq!(s, 200);

    let (s, body, elapsed) = lp.await.unwrap();
    assert_eq!(s, 200);
    let j: Json = serde_json::from_slice(&body).unwrap();
    assert!(j["version"].as_u64().unwrap() > cur_v);
    assert!(elapsed < Duration::from_secs(3), "commit notice did not wake long-poll promptly ({elapsed:?})");

    home2.shutdown().await;
    non_home_srv.shutdown().await;
}

#[tokio::test]
async fn parent_sigkill_exits_child_workers_without_orphans() {
    let dir = TempDir::new("orphan");
    // Find a free loopback port.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let addr = format!("127.0.0.1:{port}");
    let url = format!("http://{addr}");

    let mut server = Command::new(worker_bin())
        .env("BASERUNNA_LISTEN", &addr)
        .env("BASERUNNA_ADDR", &url)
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

    let client = reqwest::Client::new();
    let healthy = wait_until(Duration::from_secs(10), || std::net::TcpStream::connect(&addr).is_ok()).await;
    assert!(healthy, "baserunna server did not start listening on {addr}");

    // Wait for /healthz 200.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(r) = client.get(format!("{url}/healthz")).send().await
            && r.status().is_success()
        {
            break;
        }
        assert!(Instant::now() < deadline, "server never became healthy");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let signup: Json = client
        .post(format!("{url}/v1/auth/signup"))
        .json(&json!({"email": "alice@orphan.test", "password": "password-123"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = signup["token"].as_str().unwrap();

    let r = client.post(format!("{url}/v1/dbs")).bearer_auth(token).json(&json!({"name": "app"})).send().await.unwrap();
    assert_eq!(r.status(), 201);

    let r = client.put(format!("{url}/v1/dbs/app/kv/k")).bearer_auth(token).body("v").send().await.unwrap();
    assert_eq!(r.status(), 200);

    let children = child_pids_of(server_pid);
    assert_eq!(children.len(), 1, "expected 1 child worker of server {server_pid}, found {children:?}");
    let worker_pid = children[0];

    // Abruptly kill the server with SIGKILL.
    server.kill().unwrap();
    let _ = server.wait();

    // Child worker must detect stdin EOF and exit cleanly without becoming an orphan.
    assert!(
        wait_until(Duration::from_secs(5), || !pid_alive(worker_pid)).await,
        "child worker {worker_pid} remained alive after parent SIGKILL"
    );
}
