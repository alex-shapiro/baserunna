//! Wall-clock throughput benchmark for a single node serving active databases.
//! Supports both in-process and out-of-process owner workers.
//!
//! ```text
//! cargo bench --bench throughput
//! BENCH_WORKERS=process BENCH_DBS=8 BENCH_CLIENTS=32 BENCH_WRITE_PCT=0 \
//!   BASERUNNA_LOG=error cargo bench --bench throughput
//! ```
//!
//! | variable              | default    | meaning                                              |
//! | --------------------- | ---------- | ---------------------------------------------------- |
//! | `BENCH_WORKERS`       | in-process | `in-process` or `process`                            |
//! | `BENCH_STORE`         | mem / fs   | `mem` or `fs`; defaults to `fs` in `process` mode    |
//! | `BENCH_WORKER_THREADS`| 1          | Tokio threads per child worker process               |
//! | `BENCH_DBS`           | 2000       | active databases                                     |
//! | `BENCH_DBS_PER_USER`  | 200        | databases per owner                                  |
//! | `BENCH_CLIENTS`       | 64         | concurrent clients                                   |
//! | `BENCH_SECS`          | 10         | measured duration                                    |
//! | `BENCH_WRITE_PCT`     | 10         | percentage of requests that are writes               |
//! | `BENCH_LATENCY_MS`    | 0          | delay per object-store request in `in-process` mode  |
//! | `BENCH_CACHE_MB`      | 64         | block cache budget                                   |
//! | `BENCH_THREADS`       | 4          | server runtime worker threads                        |
//! | `BENCH_KEYS`          | 1          | keys per database, preloaded and then written        |
//! | `BENCH_VALUE_BYTES`   | 8          | bytes per written value                              |
//! | `BENCH_TAIL_KB`       | default    | manifest `tail_max_bytes` limit in KiB               |

use baserunna::cgroup::CgroupConfig;
use baserunna::node::{Node, Services};
use baserunna::sim::cost::{call_router, node_config};
use baserunna::worker_process::{ProcessWorkerConfig, WorkerMode};
use baserunna_storage::store::metered::MeteredStore;
use baserunna_storage::store::{DynStore, FsStore, MemStore};
use baserunna_util::env::Env;
use baserunna_util::rng::Rng;
use bytes::Bytes;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn env_str(name: &str, default: &str) -> String {
    std::env::var(name).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_string())
}

fn cpu_secs() -> f64 {
    let mut u = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: getrusage initializes the rusage struct.
    let u = unsafe {
        libc::getrusage(libc::RUSAGE_SELF, u.as_mut_ptr());
        u.assume_init()
    };
    let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    secs(u.ru_utime) + secs(u.ru_stime)
}

// Indices into `/proc/<pid>/stat` fields after the closing `)` of `comm`: 0=state, 11=utime, 12=stime.
const PROC_STAT_UTIME_IDX: usize = 11;
const PROC_STAT_STIME_IDX: usize = 12;

fn proc_cpu_secs(pids: &[u32]) -> f64 {
    // SAFETY: sysconf(_SC_CLK_TCK) is a read-only POSIX query.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    let mut total = 0.0;
    for &pid in pids {
        let Ok(text) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else { continue };
        let Some((_, rest)) = text.rsplit_once(')') else { continue };
        let fields: Vec<&str> = rest.split_whitespace().collect();
        let utime: u64 = fields.get(PROC_STAT_UTIME_IDX).and_then(|s| s.parse().ok()).unwrap_or(0);
        let stime: u64 = fields.get(PROC_STAT_STIME_IDX).and_then(|s| s.parse().ok()).unwrap_or(0);
        total += (utime + stime) as f64 / hz;
    }
    total
}

fn proc_rss_bytes(pids: &[u32]) -> u64 {
    let mut total = 0u64;
    for &pid in pids {
        let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) else { continue };
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kb: u64 = rest.split_whitespace().next().and_then(|s| s.parse().ok()).unwrap_or(0);
                total += kb * 1024;
            }
        }
    }
    total
}

fn find_worker_bin() -> PathBuf {
    if let Ok(p) = std::env::var("BENCH_BIN") {
        return PathBuf::from(p);
    }
    let exe = std::env::current_exe().expect("current_exe");
    for anc in exe.ancestors() {
        let cand = anc.join("baserunna");
        if cand.is_file() {
            return cand;
        }
    }
    panic!("build the `baserunna` binary with `cargo build --release --bin baserunna` or set BENCH_BIN");
}

fn value(seed: u64, len: usize) -> Bytes {
    Bytes::from(Rng::new(seed).text(len.max(1)))
}

fn main() {
    let threads = env("BENCH_THREADS", 4) as usize;
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build().expect("runtime");
    rt.block_on(bench(threads));
}

async fn bench(threads: usize) {
    let workers_mode = env_str("BENCH_WORKERS", "in-process");
    let use_process = match workers_mode.as_str() {
        "in-process" => false,
        "process" => true,
        other => panic!("invalid BENCH_WORKERS {other:?}; expected in-process or process"),
    };
    let store_mode = env_str("BENCH_STORE", if use_process { "fs" } else { "mem" });
    let worker_threads = env("BENCH_WORKER_THREADS", 1) as usize;
    let dbs = env("BENCH_DBS", 2000) as usize;
    let dbs_per_user = env("BENCH_DBS_PER_USER", 200).max(1) as usize;
    let clients = env("BENCH_CLIENTS", 64) as usize;
    let secs = env("BENCH_SECS", 10);
    let write_pct = env("BENCH_WRITE_PCT", 10);
    let latency = env("BENCH_LATENCY_MS", 0);
    assert!(latency == 0 || !use_process, "BENCH_LATENCY_MS applies only in in-process mode");
    let keys = env("BENCH_KEYS", 1).max(1);
    let value_bytes = env("BENCH_VALUE_BYTES", 8) as usize;
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Error));

    let temp_dir = if store_mode == "fs" {
        let dir = std::env::temp_dir().join(format!("baserunna-bench-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create bench dir");
        Some(dir)
    } else {
        None
    };

    let base_store: DynStore = match store_mode.as_str() {
        "mem" => {
            assert!(!use_process, "BENCH_WORKERS=process requires BENCH_STORE=fs");
            Arc::new(MemStore::with_system_clock())
        }
        "fs" => Arc::new(FsStore::new(temp_dir.as_ref().unwrap()).expect("FsStore")),
        other => panic!("invalid BENCH_STORE {other:?}; expected mem or fs"),
    };
    let metered = (!use_process).then(|| Arc::new(MeteredStore::new(base_store.clone(), 0)));
    let dyn_store: DynStore = match &metered {
        Some(m) => m.clone(),
        None => base_store,
    };
    let mut cfg = node_config("bench", "http://127.0.0.1:0");
    cfg.worker.engine.cache_bytes = env("BENCH_CACHE_MB", 64) as usize * 1024 * 1024;
    cfg.worker.engine.tail_max_bytes =
        env("BENCH_TAIL_KB", cfg.worker.engine.tail_max_bytes as u64 / 1024) as usize * 1024;
    if use_process {
        cfg.worker_mode = WorkerMode::Process(ProcessWorkerConfig {
            worker_bin: find_worker_bin(),
            store_url: format!("fs:{}", temp_dir.as_ref().unwrap().display()),
            disk_cache: None,
            worker_threads,
            cgroups: CgroupConfig::default(),
        });
    }
    let node = Node::start(cfg, Arc::new(Env::real()), dyn_store, Services::local()).await.expect("node starts");
    let router = baserunna::api::router(node.clone());

    let t0 = Instant::now();
    let mut tokens = Vec::new();
    for u in 0..dbs.div_ceil(dbs_per_user) {
        let body = json!({"email": format!("u{u}@bench.test"), "password": "password-123"});
        let r = call_router(&router, "POST", "/v1/auth/signup", "", Bytes::from(body.to_string())).await;
        tokens.push(r.json()["token"].as_str().expect("token").to_string());
    }
    let tokens = Arc::new(tokens);
    for d in 0..dbs {
        let t = &tokens[d / dbs_per_user];
        let body = Bytes::from(json!({"name": format!("d{d}")}).to_string());
        let r = call_router(&router, "POST", "/v1/dbs", t, body).await;
        assert_eq!(r.status, 201, "create db d{d}");
        for k in 0..keys {
            let path = format!("/v1/dbs/d{d}/kv/k{k}");
            let r = call_router(&router, "PUT", &path, t, value(k, value_bytes)).await;
            assert_eq!(r.status, 200, "seed d{d}");
        }
    }
    eprintln!(
        "setup: {dbs} databases ({} owners, mode={workers_mode}, store={store_mode}) in {:.1}s",
        tokens.len(),
        t0.elapsed().as_secs_f64()
    );

    let worker_pids: Vec<u32> = node.worker_pool.worker_pids();

    if let Some(m) = &metered {
        m.set_latency_ms(latency);
    }
    let before = metered.as_ref().map(|m| m.total());
    let cpu_before = cpu_secs();
    let worker_cpu_before = proc_cpu_secs(&worker_pids);
    let stop = Arc::new(AtomicBool::new(false));
    let start = Instant::now();
    let mut hs = Vec::new();
    for c in 0..clients {
        let (router, tokens, stop) = (router.clone(), tokens.clone(), stop.clone());
        hs.push(tokio::spawn(async move {
            let mut rng = Rng::new(c as u64 + 1);
            let mut lat = Vec::new();
            let mut errors = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let d = rng.usize(dbs);
                let t = &tokens[d / dbs_per_user];
                let path = format!("/v1/dbs/d{d}/kv/k{}", rng.below(keys));
                let t1 = Instant::now();
                let r = if rng.below(100) < write_pct {
                    call_router(&router, "PUT", &path, t, value(rng.next_u64(), value_bytes)).await
                } else {
                    call_router(&router, "GET", &path, t, Bytes::new()).await
                };
                lat.push(t1.elapsed().as_micros() as u32);
                if r.status != 200 {
                    errors += 1;
                }
            }
            (lat, errors)
        }));
    }
    tokio::time::sleep(Duration::from_secs(secs)).await;
    stop.store(true, Ordering::Relaxed);
    let mut lat = Vec::new();
    let mut errors = 0;
    for h in hs {
        let (l, e) = h.await.expect("client");
        lat.extend(l);
        errors += e;
    }
    let elapsed = start.elapsed().as_secs_f64();
    let server_cpu = cpu_secs() - cpu_before;
    let worker_cpu = proc_cpu_secs(&worker_pids) - worker_cpu_before;
    let total_cpu = server_cpu + worker_cpu;
    let worker_rss = proc_rss_bytes(&worker_pids);
    lat.sort_unstable();
    let pct = |p: f64| lat.get(((lat.len() as f64 * p) as usize).min(lat.len().saturating_sub(1))).copied();
    let ms = |v: Option<u32>| v.map(|v| v as f64 / 1000.0).unwrap_or(0.0);
    println!(
        "throughput ({workers_mode}, store={store_mode}): {dbs} dbs ({} owners) × {keys} keys of {value_bytes} B, \
         {clients} clients, {threads} server threads, {write_pct}% writes, {latency} ms store latency",
        tokens.len()
    );
    println!(
        "  ops/s            {:.0} ({} ops in {elapsed:.1}s, {errors} errors)",
        lat.len() as f64 / elapsed,
        lat.len()
    );
    println!(
        "  latency          p50 {:.2} ms, p99 {:.2} ms, max {:.2} ms",
        ms(pct(0.5)),
        ms(pct(0.99)),
        ms(lat.last().copied())
    );
    let ops = lat.len().max(1) as f64;
    if use_process {
        println!(
            "  cpu              total {:.1} µs/op (server {:.1} + workers {:.1}; {:.0}% + {:.0}% core)",
            total_cpu * 1e6 / ops,
            server_cpu * 1e6 / ops,
            worker_cpu * 1e6 / ops,
            server_cpu * 100.0 / elapsed,
            worker_cpu * 100.0 / elapsed
        );
        println!(
            "  workers          {} procs ({worker_threads} threads each), total RSS {:.1} MiB ({:.1} MiB/worker)",
            worker_pids.len(),
            worker_rss as f64 / (1024.0 * 1024.0),
            worker_rss as f64 / (1024.0 * 1024.0) / worker_pids.len().max(1) as f64
        );
    } else {
        let reqs = metered.as_ref().unwrap().total().total() - before.unwrap().total();
        let cache = node.engine.shared.cache.stats();
        println!(
            "  cpu              {:.1} µs per op ({:.0}% of one core)",
            server_cpu * 1e6 / ops,
            server_cpu * 100.0 / elapsed
        );
        println!("  store requests   {:.3} per op", reqs / ops);
        println!("  open handles     {}", node.open_db_count());
        println!("  cache            {} bytes in {} entries", cache.bytes, cache.entries);
    }
    node.shutdown().await;
    if let Some(dir) = temp_dir {
        let _ = std::fs::remove_dir_all(dir);
    }
}
