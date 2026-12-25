//! Verifies that request parsing, bulk event inserts, and event maintenance stay within the node's memory
//! budget and per-request limits.

#[path = "support/counting_alloc.rs"]
mod counting_alloc;

use baserunna::node::NodeConfig;
use baserunna::sim::cost::{Resp, World, call_router};
use baserunna_storage::ops::PARSED_JSON_MAX_BYTES;
use baserunna_util::probe::{self, Probe};
use baserunna_util::run_paused;
use bytes::Bytes;
use counting_alloc::{HEAP_MEASUREMENT_LOCK, allocated_bytes, heap_change_bytes, peak_growth_bytes, reset_peak_bytes};
use serde_json::{Value as Json, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::Instant;

const MIB: usize = 1024 * 1024;
const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;
/// Simulated store latency for each request, as in `sim::cost::LATENCY_MS`.
const STORE_LATENCY_MS: u64 = 20;

/// Restores the production rate limits and database quota that `cost::node_config` disables.
fn production_limits(c: &mut NodeConfig) {
    let d = NodeConfig::default();
    c.limits = d.limits;
    c.engine.db_max_bytes = d.engine.db_max_bytes;
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / MIB as f64
}

fn excerpt(r: &Resp) -> String {
    String::from_utf8_lossy(&r.body[..r.body.len().min(300)]).into_owned()
}

async fn post(w: &World, token: &str, path: &str, body: impl Into<Bytes>) -> Resp {
    call_router(&w.node(0).router().expect("router"), "POST", path, token, body.into()).await
}

async fn create_event_table(w: &World, token: &str, db: &str, table: Json) {
    let r = post(w, token, &format!("/v1/dbs/{db}/events"), table.to_string()).await;
    assert_eq!(r.status, 201, "{}", excerpt(&r));
}

async fn bulk_insert(w: &World, token: &str, db: &str, table: &str, body: String) {
    let r = post(w, token, &format!("/v1/dbs/{db}/events/{table}/rows"), body).await;
    assert_eq!(r.status, 201, "{}", excerpt(&r));
}

async fn table_info(w: &World, token: &str, db: &str, table: &str) -> Json {
    let r = w.call(0, "GET", &format!("/v1/dbs/{db}/events/{table}"), token, Bytes::new()).await;
    assert_eq!(r.status, 200, "{}", excerpt(&r));
    r.json()
}

async fn db_info(w: &World, token: &str, db: &str) -> Json {
    let r = w.call(0, "GET", &format!("/v1/dbs/{db}"), token, Bytes::new()).await;
    assert_eq!(r.status, 200, "{}", excerpt(&r));
    r.json()
}

fn part_count(info: &Json) -> usize {
    info["parts"].as_array().map_or(0, Vec::len)
}

/// Returns a JSON array of rows `row(0), row(1), ...` that is at most `max_bytes` long.
fn json_rows(max_bytes: usize, row: impl Fn(usize) -> String) -> (String, usize) {
    let mut s = String::with_capacity(max_bytes);
    s.push('[');
    let mut n = 0;
    loop {
        let r = row(n);
        if s.len() + r.len() + 2 > max_bytes {
            break;
        }
        if n > 0 {
            s.push(',');
        }
        s.push_str(&r);
        n += 1;
    }
    s.push(']');
    (s, n)
}

struct Outcome {
    status: u16,
    elapsed: Duration,
    body: Json,
}

/// Starts sending each `(path, body)` request at the same time.
fn spawn_posts(w: &World, token: &str, requests: Vec<(String, String)>) -> Vec<tokio::task::JoinHandle<Outcome>> {
    let router = w.node(0).router().expect("router");
    requests
        .into_iter()
        .map(|(path, b)| {
            let (router, token) = (router.clone(), token.to_string());
            tokio::spawn(async move {
                let started = Instant::now();
                let r = call_router(&router, "POST", &path, &token, Bytes::from(b)).await;
                Outcome { status: r.status, elapsed: started.elapsed(), body: r.json() }
            })
        })
        .collect()
}

async fn join_posts(tasks: Vec<tokio::task::JoinHandle<Outcome>>) -> Vec<Outcome> {
    let mut out = Vec::new();
    for t in tasks {
        out.push(t.await.expect("request task"));
    }
    out
}

fn statuses(out: &[Outcome]) -> Vec<u16> {
    out.iter().map(|o| o.status).collect()
}

/// Maximum values of node gauges observed while a [`GaugeSampler`] runs.
#[derive(Default, Clone, Copy, Debug)]
struct GaugeMaxima {
    memory_gate_bytes: usize,
    active_maintenance: usize,
    min_compaction_permits: usize,
}

/// Samples node 0's `MemoryGate` usage, active maintenance tasks, and free `compaction_slots` every 10 ms.
struct GaugeSampler {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<GaugeMaxima>,
}

impl GaugeSampler {
    fn start(w: &World) -> GaugeSampler {
        let node = w.node(0).clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            let shared = node.engine.shared.clone();
            let mut m = GaugeMaxima { min_compaction_permits: usize::MAX, ..GaugeMaxima::default() };
            while !stopped.load(Relaxed) {
                m.memory_gate_bytes = m.memory_gate_bytes.max(shared.memory.used());
                m.active_maintenance = m.active_maintenance.max(node.maintainer.active());
                m.min_compaction_permits = m.min_compaction_permits.min(shared.compaction_slots.available_permits());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            m
        });
        GaugeSampler { stop, task }
    }

    async fn finish(self) -> GaugeMaxima {
        self.stop.store(true, Relaxed);
        self.task.await.expect("sampler")
    }
}

/// Event table with a time column that defaults to the insert time.
fn defaulted_time_table(name: &str) -> Json {
    json!({"name": name, "columns": [{"name": "time", "type": "time", "default": "now"},
        {"name": "user", "type": "string"}, {"name": "event", "type": "string"}],
        "time_column": "time", "order_by": ["time"]})
}

type RowShape = (&'static str, fn(usize) -> String);

/// Small row shapes for transactional and bulk event inserts.
const ROW_SHAPES: &[RowShape] = &[
    ("{}", |_| "{}".to_string()),
    ("{\"event\":\"x\"}", |_| r#"{"event":"x"}"#.to_string()),
    ("user event", |i| {
        format!(r#"{{"time": {}, "user": "user-{:07}", "event": "e{}"}}"#, 1_749_000_000_000 + i as i64, i, i % 8)
    }),
];

/// Body of a `/txn` request with an `insert_events` op whose rows fill at most `max_bytes`.
fn txn_insert_body(table: &str, max_bytes: usize, row: fn(usize) -> String) -> (String, usize) {
    let head = format!(r#"{{"ops":[{{"insert_events":{{"table":"{table}","rows":"#);
    let (rows, n) = json_rows(max_bytes - head.len() - 3, row);
    (format!("{head}{rows}}}}}]}}"), n)
}

/// Maximum heap bytes that the commit uses for each event.
const COMMIT_BYTES_PER_EVENT: usize = 2 << 10;

#[test]
fn txn_event_insert_parse_stays_near_body_size() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        create_event_table(&w, &t, "d", defaulted_time_table("ev")).await;
        let limit = w.node(0).cfg.max_json_body;
        let mut measured = Vec::new();
        let unknown_column: (&str, fn(usize) -> String) = ("{\"a\":1}", |_| r#"{"a":1}"#.to_string());
        for &(shape, row) in ROW_SHAPES.iter().chain([&unknown_column]) {
            for size_mib in [4, 8, 16, 32] {
                let (body, rows) = txn_insert_body("ev", (size_mib * MIB).min(limit), row);
                let body_bytes = body.len();
                let gate_before = w.node(0).engine.shared.memory.used();
                let before = reset_peak_bytes();
                let r = post(&w, &t, "/v1/dbs/d/txn", body).await;
                let peak = peak_growth_bytes(before);
                eprintln!(
                    "rows {shape}: {:.1} MiB body, {rows} rows: status {}, heap peak +{:.0} MiB = {:.1}x the body, \
                     MemoryGate {:+.1} MiB: {}",
                    mib(body_bytes),
                    r.status,
                    mib(peak),
                    peak as f64 / body_bytes as f64,
                    (w.node(0).engine.shared.memory.used() as f64 - gate_before as f64) / MIB as f64,
                    excerpt(&r)
                );
                let committed_rows = if r.status == 200 { rows } else { 0 };
                measured.push((shape, body_bytes, committed_rows, peak));
            }
        }
        for (shape, body_bytes, committed_rows, peak) in measured {
            assert!(
                peak <= 3 * body_bytes + committed_rows * COMMIT_BYTES_PER_EVENT,
                "a /txn body of {:.0} MiB with rows {shape} grew the heap by {:.0} MiB, {:.1}x the body",
                mib(body_bytes),
                mib(peak),
                peak as f64 / body_bytes as f64
            );
        }
        w.shutdown();
    });
}

/// Checks that the peak heap growth of a request is at most 3 times its body size.
async fn assert_memory_stays_near_body_size(w: &World, token: &str, path: &str, body: String) {
    let body_bytes = body.len();
    let before = reset_peak_bytes();
    let r = post(w, token, path, body).await;
    let peak = peak_growth_bytes(before);
    assert!(
        peak <= 3 * body_bytes,
        "{path}: {:.0} MiB for a {:.0} MiB body: {}",
        mib(peak),
        mib(body_bytes),
        excerpt(&r)
    );
}

#[test]
fn oversized_event_memory_stays_near_body_size() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        create_event_table(&w, &t, "d", defaulted_time_table("ev")).await;
        let (items, _) = json_rows(w.node(0).cfg.max_json_body - 200, ROW_SHAPES[1].1);
        let rows = format!(r#"[{{"event":{items}}}]"#);
        let txn = format!(r#"{{"ops":[{{"insert_events":{{"table":"ev","rows":{rows}}}}}]}}"#);
        assert_memory_stays_near_body_size(&w, &t, "/v1/dbs/d/txn", txn).await;
        assert_memory_stays_near_body_size(&w, &t, "/v1/dbs/d/events/ev/rows", rows).await;
        w.shutdown();
    });
}

/// Sends `body` to a database `route` and returns the response and the peak heap growth.
async fn post_measured(w: &World, token: &str, route: &str, body: String) -> (Resp, usize) {
    let body_bytes = body.len();
    let before = reset_peak_bytes();
    let r = post(w, token, &format!("/v1/dbs/d/{route}"), body).await;
    let peak = peak_growth_bytes(before);
    eprintln!(
        "{route}: {:.1} MiB body, status {}, heap peak +{:.0} MiB: {}",
        mib(body_bytes),
        r.status,
        mib(peak),
        excerpt(&r)
    );
    (r, peak)
}

/// Sends a GET request to a database `route` and returns the response and the peak heap growth.
async fn get_measured(w: &World, token: &str, route: &str) -> (Resp, usize) {
    let before = reset_peak_bytes();
    let r =
        call_router(&w.node(0).router().expect("router"), "GET", &format!("/v1/dbs/d/{route}"), token, Bytes::new())
            .await;
    let peak = peak_growth_bytes(before);
    eprintln!(
        "GET {route}: status {}, {:.1} MiB response, heap peak +{:.0} MiB",
        r.status,
        mib(r.body.len()),
        mib(peak),
    );
    (r, peak)
}

fn console_request(token: &str, method: &str, path: &str, form: Option<String>) -> http::Request<axum::body::Body> {
    let mut b = http::Request::builder()
        .method(method)
        .uri(path)
        .header("cookie", format!("{}={token}", baserunna::api::SESSION_COOKIE));
    let body = match form {
        Some(f) => {
            b = b.header("content-type", "application/x-www-form-urlencoded");
            Bytes::from(f)
        }
        None => Bytes::new(),
    };
    b.body(axum::body::Body::from(body)).expect("request")
}

/// Sends a console request with a session cookie.
async fn console(w: &World, token: &str, method: &str, path: &str, form: Option<String>) -> Resp {
    let req = console_request(token, method, path, form);
    let resp = tower::ServiceExt::oneshot(w.node(0).router().expect("router"), req).await.unwrap();
    let (parts, body) = resp.into_parts();
    let body = http_body_util::BodyExt::collect(body).await.map(|b| b.to_bytes()).unwrap_or_default();
    Resp { status: parts.status.as_u16(), headers: parts.headers, body }
}

/// Sends a console request with a session cookie and returns the response and the peak heap growth.
async fn console_measured(w: &World, token: &str, method: &str, path: &str, form: Option<String>) -> (Resp, usize) {
    let req = console_request(token, method, path, form);
    let before = reset_peak_bytes();
    let resp = tower::ServiceExt::oneshot(w.node(0).router().expect("router"), req).await.unwrap();
    let (parts, body) = resp.into_parts();
    let body = http_body_util::BodyExt::collect(body).await.map(|b| b.to_bytes()).unwrap_or_default();
    let peak = peak_growth_bytes(before);
    eprintln!(
        "{method} {path}: status {}, {:.1} MiB response, heap peak +{:.0} MiB",
        parts.status.as_u16(),
        mib(body.len()),
        mib(peak),
    );
    (Resp { status: parts.status.as_u16(), headers: parts.headers, body }, peak)
}

const JSON_ITEMS: [&str; 5] = [r#"{"a":1}"#, "{}", "[1]", "1", r#""a""#];

#[test]
fn parsed_json_memory_is_bounded() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let table = json!({"name": "docs", "columns": [{"name": "id", "type": "int"}, {"name": "v", "type": "json"}],
            "primary_key": ["id"]});
        let r = post(&w, &t, "/v1/dbs/d/tables", table.to_string()).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        for item in JSON_ITEMS {
            let array = |bytes: usize| json_rows(bytes, |_| item.to_string()).0;
            for (bytes, is_accepted) in [(PARSED_JSON_MAX_BYTES - 100, true), (16 * MIB, false)] {
                for (route, body) in [
                    ("txn", format!(r#"{{"ops":[{{"get_row":{{"table":"t","pk":{}}}}}]}}"#, array(bytes))),
                    ("tables/t/rows/get", format!(r#"{{"pk":{}}}"#, array(bytes))),
                    (
                        "txn",
                        format!(
                            r#"{{"ops":[{{"query_rows":{{"table":"docs","filter":{{"col":"v","op":"eq","value":{}}}}}}}]}}"#,
                            array(bytes - 100)
                        ),
                    ),
                    ("tables/t/rows/update", format!(r#"{{"set":{{}},"pk":{}}}"#, array(bytes))),
                ] {
                    let (r, peak) = post_measured(&w, &t, route, body).await;
                    assert_eq!(r.status == 413, !is_accepted, "{route}: {}", excerpt(&r));
                    assert!(peak <= 192 * MIB, "{route} with {item}: {:.0} MiB", mib(peak));
                }
            }
        }
        let field = json_rows(PARSED_JSON_MAX_BYTES - 100, |_| r#"{"a":1}"#.to_string()).0;
        let combined = format!(
            r#"{{"ops":[{{"query_rows":{{"table":"docs","eq":{field},"range":{{"gt":{field}}},"filter":{{"col":"v","op":"eq","value":{field}}}}}}}]}}"#
        );
        let (r, peak) = post_measured(&w, &t, "txn", combined).await;
        assert_eq!(r.status, 413, "{}", excerpt(&r));
        assert!(peak <= 32 * MIB, "{:.1} MiB", mib(peak));
        w.shutdown();
    });
}

#[test]
fn row_and_record_memory_stays_near_body_size() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let table = json!({"name": "t", "columns": [{"name": "id", "type": "int"}, {"name": "v", "type": "json"}],
            "primary_key": ["id"]});
        let r = post(&w, &t, "/v1/dbs/d/tables", table.to_string()).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let r = post(&w, &t, "/v1/dbs/d/streams", r#"{"name":"s"}"#).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        for (i, item) in JSON_ITEMS.iter().enumerate() {
            let (value, _) = json_rows(15 * MIB, |_| item.to_string());
            let (record_items, _) = json_rows(MIB - 100, |_| item.to_string());
            let records = vec![format!(r#"{{"json":{record_items}}}"#); 14].join(",");
            for (route, body) in [
                ("txn", format!(r#"{{"ops":[{{"insert_row":{{"table":"t","row":{{"id":{i},"v":{value}}}}}}}]}}"#)),
                ("tables/t/rows", format!(r#"{{"upsert":true,"rows":[{{"id":{i},"v":{value}}}]}}"#)),
                ("txn", format!(r#"{{"ops":[{{"update_row":{{"table":"t","pk":{i},"set":{{"v":{value}}}}}}}]}}"#)),
                ("tables/t/rows/update", format!(r#"{{"pk":{i},"set":{{"v":{value}}}}}"#)),
                ("txn", format!(r#"{{"ops":[{{"append":{{"stream":"s","records":[{records}]}}}}]}}"#)),
                ("streams/s/records", format!(r#"{{"records":[{records}]}}"#)),
            ] {
                let body_bytes = body.len();
                let (r, peak) = post_measured(&w, &t, route, body).await;
                assert_eq!(r.status, 200, "{route} with {item}: {}", excerpt(&r));
                // The commit and background flushes also hold copies of the text. Trees of JSON values use
                // 40 to 100 times the text.
                assert!(peak <= 15 * body_bytes, "{route} with {item}: {:.0} MiB", mib(peak));
            }
        }
        w.shutdown();
    });
}

#[test]
fn rejected_row_and_record_memory_stays_near_body_size() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let table = json!({"name": "t", "columns": [{"name": "id", "type": "int"}], "primary_key": ["id"]});
        let r = post(&w, &t, "/v1/dbs/d/tables", table.to_string()).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let (ops, _) = json_rows(16 * MIB, |_| r#"{"get":{"key":"k"}}"#.to_string());
        let ops_body = format!(r#"{{"ops":{ops}}}"#);
        let ops_bytes = ops_body.len();
        let (r, peak) = post_measured(&w, &t, "txn", ops_body).await;
        assert_eq!(r.status, 400, "{}", excerpt(&r));
        assert!(peak <= 3 * ops_bytes, "{:.0} MiB", mib(peak));
        let (objects, _) = json_rows(31 * MIB, |_| r#"{"a":1}"#.to_string());
        let (records, _) = json_rows(31 * MIB, |_| r#"{"json":1}"#.to_string());
        let (columns, _) = json_rows(31 * MIB, |i| format!(r#""{i}":1"#));
        let columns = &columns[1..columns.len() - 1];
        let headers = columns.replace(":1", r#":"""#);
        let headers = &headers[..headers[..31 * MIB].rfind(',').unwrap()];
        for (route, body) in [
            ("tables/t/rows", format!(r#"{{"rows":{objects}}}"#)),
            ("tables/t/rows", format!(r#"{{"row":{{"id":{objects}}}}}"#)),
            ("txn", format!(r#"{{"ops":[{{"insert_row":{{"table":"t","row":{objects}}}}}]}}"#)),
            ("txn", format!(r#"{{"ops":[{{"append":{{"stream":"s","records":{records}}}}}]}}"#)),
        ] {
            let (r, peak) = post_measured(&w, &t, route, body).await;
            assert!((400..500).contains(&r.status), "{route}: {}", excerpt(&r));
            assert!(peak <= 384 * MIB, "{route}: {:.0} MiB", mib(peak));
        }
        for (route, body) in [
            ("tables/t/rows", format!(r#"{{"row":{{{columns}}}}}"#)),
            (
                "txn",
                format!(
                    r#"{{"ops":[{{"append":{{"stream":"s","records":[{{"json":1,"headers":{{{headers}}}}}]}}}}]}}"#
                ),
            ),
        ] {
            let (r, peak) = post_measured(&w, &t, route, body).await;
            assert_eq!(r.status, 400, "{route}: {}", excerpt(&r));
            assert!(peak <= 128 * MIB, "{route}: {:.0} MiB", mib(peak));
        }
        let headed_body = {
            let short_headers = (0..32).map(|i| format!(r#""{i}":"0""#)).collect::<Vec<_>>().join(",");
            let record = format!(r#"{{"json":1,"headers":{{{short_headers}}}}}"#);
            let mut body = String::with_capacity(100_000 * (record.len() + 1) + 128);
            body.push_str(r#"{"ops":[{"append":{"stream":"s","create":true,"records":["#);
            for i in 0..100_000 {
                if i > 0 {
                    body.push(',');
                }
                body.push_str(&record);
            }
            body.push_str("]}}]}");
            body
        };
        let (r, peak) = post_measured(&w, &t, "txn", headed_body).await;
        assert_eq!(r.status, 413, "txn headed append: {}", excerpt(&r));
        assert!(peak <= 128 * MIB, "txn headed append: {:.0} MiB", mib(peak));
        w.shutdown();
    });
}

#[test]
fn filter_parses_a_json_column_once() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let table = json!({"name": "t", "columns": [{"name": "id", "type": "int"}, {"name": "v", "type": "json"}],
            "primary_key": ["id"]});
        let r = post(&w, &t, "/v1/dbs/d/tables", table.to_string()).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let (value, _) = json_rows(MIB, |_| r#"{"a":1}"#.to_string());
        let r = post(&w, &t, "/v1/dbs/d/tables/t/rows", format!(r#"{{"row":{{"id":1,"v":{value}}}}}"#)).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let mut elapsed = Vec::new();
        for terms in [1, 200] {
            let filter: Vec<Json> = (0..terms).map(|i| json!({"col": "v", "op": "eq", "value": [i]})).collect();
            let started = std::time::Instant::now();
            let r = post(&w, &t, "/v1/dbs/d/tables/t/rows/query", json!({"filter": {"or": filter}}).to_string()).await;
            elapsed.push(started.elapsed());
            assert_eq!((r.status, &r.json()["rows"]), (200, &json!([])), "{}", excerpt(&r));
        }
        eprintln!("filter with 1 term: {:?}, 200 terms: {:?}", elapsed[0], elapsed[1]);
        assert!(elapsed[1] < 20 * elapsed[0].max(Duration::from_millis(10)), "{elapsed:?}");
        w.shutdown();
    });
}

#[test]
fn filtered_write_frees_parsed_documents() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let table = json!({"name": "t", "columns": [{"name": "id", "type": "int"}, {"name": "v", "type": "json"}],
            "primary_key": ["id"]});
        let r = post(&w, &t, "/v1/dbs/d/tables", table.to_string()).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let (value, _) = json_rows(3 * MIB / 2, |_| r#"{"a":1}"#.to_string());
        for id in 0..5 {
            let row = format!(r#"{{"row":{{"id":{id},"v":{value}}}}}"#);
            let r = post(&w, &t, "/v1/dbs/d/tables/t/rows", row).await;
            assert_eq!(r.status, 201, "{}", excerpt(&r));
        }
        let delete = r#"{"where":{"filter":{"col":"v","op":"contains","value":{"a":1}}}}"#;
        let (r, peak) = post_measured(&w, &t, "tables/t/rows/delete", delete.to_string()).await;
        assert_eq!((r.status, &r.json()["count"]), (200, &json!(5)), "{}", excerpt(&r));
        assert!(peak <= 200 * MIB, "{:.0} MiB", mib(peak));
        w.shutdown();
    });
}

#[test]
fn stored_json_read_memory_stays_near_response_size() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let table = json!({"name": "t", "columns": [{"name": "id", "type": "int"}, {"name": "v", "type": "json"}],
            "primary_key": ["id"]});
        let r = post(&w, &t, "/v1/dbs/d/tables", table.to_string()).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let r = post(&w, &t, "/v1/dbs/d/streams", r#"{"name":"s"}"#).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));

        let (value, _) = json_rows(15 * MIB, |_| r#"{"a":1}"#.to_string());
        let r = post(&w, &t, "/v1/dbs/d/tables/t/rows", format!(r#"{{"row":{{"id":1,"v":{value}}}}}"#)).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));

        let (record_items, _) = json_rows(MIB - 100, |_| r#"{"a":1}"#.to_string());
        let records = vec![format!(r#"{{"json":{record_items}}}"#); 14].join(",");
        let r = post(&w, &t, "/v1/dbs/d/streams/s/records", format!(r#"{{"records":[{records}]}}"#)).await;
        assert_eq!(r.status, 200, "{}", excerpt(&r));

        for (route, body) in [
            ("tables/t/rows/get", r#"{"pk":1}"#),
            ("tables/t/rows/query", "{}"),
            ("txn", r#"{"ops":[{"get_row":{"table":"t","pk":1}}]}"#),
            ("txn", r#"{"ops":[{"query_rows":{"table":"t"}}]}"#),
            ("streams/s/records/query", r#"{"max_bytes":16777216}"#),
            ("txn", r#"{"ops":[{"read_stream":{"stream":"s","max_bytes":16777216}}]}"#),
        ] {
            let (r, peak) = post_measured(&w, &t, route, body.into()).await;
            assert_eq!(r.status, 200, "{route}: {}", excerpt(&r));
            assert!(r.body.len() >= 13 * MIB, "{route}: short response {}", r.body.len());
            assert!(peak <= 10 * r.body.len(), "{route}: {:.0} MiB", mib(peak));
        }
        for route in [
            "tables/t/changes?after=0",
            "streams/s/records?max_bytes=16777216",
            "streams/s/records?format=ndjson&max_bytes=16777216",
        ] {
            let (r, peak) = get_measured(&w, &t, route).await;
            assert_eq!(r.status, 200, "{route}: {}", excerpt(&r));
            assert!(r.body.len() >= 13 * MIB, "{route}: short response {}", r.body.len());
            assert!(peak <= 10 * r.body.len(), "{route}: {:.0} MiB", mib(peak));
        }

        let csrf = {
            let (r, peak) = console_measured(&w, &t, "GET", "/console/dbs/d/tables/t", None).await;
            assert_eq!(r.status, 200, "console table: {}", excerpt(&r));
            assert!(r.body.len() >= 15 * MIB, "console table: short response {}", r.body.len());
            assert!(peak <= 10 * r.body.len(), "console table: {:.0} MiB", mib(peak));
            let html = std::str::from_utf8(&r.body).expect("utf-8");
            let rest = html.split_once(r#"name="csrf" value=""#).expect("csrf token").1;
            rest.split_once('"').expect("csrf end").0.to_string()
        };
        {
            let (r, peak) = console_measured(&w, &t, "GET", "/console/dbs/d/streams/s", None).await;
            assert_eq!(r.status, 200, "console stream: {}", excerpt(&r));
            assert!(r.body.len() >= 3 * MIB, "console stream: short response {}", r.body.len());
            assert!(peak <= 10 * r.body.len(), "console stream: {:.0} MiB", mib(peak));
        }
        {
            let form = format!(
                "csrf={csrf}&body=%7B%22ops%22%3A%5B%7B%22get_row%22%3A%7B%22table%22%3A%22t%22%2C%22pk%22%3A1%7D%7D%5D%7D"
            );
            let (r, peak) = console_measured(&w, &t, "POST", "/console/dbs/d/txn", Some(form)).await;
            assert_eq!(r.status, 200, "console txn: {}", excerpt(&r));
            assert!(r.body.len() >= 15 * MIB, "console txn: short response {}", r.body.len());
            assert!(std::str::from_utf8(&r.body).expect("utf-8").contains("<h2>Result</h2><pre>"));
            assert!(peak <= 10 * r.body.len(), "console txn: {:.0} MiB", mib(peak));
        }

        // A large flat object with unique keys exercises the streaming duplicate-key hash table.
        let mut flat = String::with_capacity(15 * MIB);
        flat.push('{');
        for i in 0.. {
            let entry = if i == 0 { format!(r#""k{i}":0"#) } else { format!(r#","k{i}":0"#) };
            if flat.len() + entry.len() + 1 > 15 * MIB {
                break;
            }
            flat.push_str(&entry);
        }
        flat.push('}');
        let write_body = format!(r#"{{"row":{{"id":2,"v":{flat}}}}}"#);
        let write_bytes = write_body.len();
        let (r, peak) = post_measured(&w, &t, "tables/t/rows", write_body).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        assert!(peak <= 15 * write_bytes, "flat object write: {:.0} MiB", mib(peak));
        w.shutdown();
    });
}

#[test]
fn stored_json_preserves_key_order_and_rejects_duplicate_keys() {
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let table = json!({"name": "t", "columns": [{"name": "id", "type": "int"}, {"name": "v", "type": "json"}],
            "primary_key": ["id"]});
        assert_eq!(post(&w, &t, "/v1/dbs/d/tables", table.to_string()).await.status, 201);
        assert_eq!(post(&w, &t, "/v1/dbs/d/streams", r#"{"name":"s"}"#).await.status, 201);

        let r = post(&w, &t, "/v1/dbs/d/tables/t/rows", r#"{"row":{"id":1,"v":{"b":1,"a":2}}}"#).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let r = post(&w, &t, "/v1/dbs/d/tables/t/rows/get", r#"{"pk":1}"#).await;
        assert_eq!(r.status, 200);
        assert!(String::from_utf8_lossy(&r.body).contains(r#"{"b":1,"a":2}"#), "{}", excerpt(&r));

        let r = post(&w, &t, "/v1/dbs/d/streams/s/records", r#"{"records":[{"json":{"b":1,"a":2}}]}"#).await;
        assert_eq!(r.status, 200, "{}", excerpt(&r));
        let r = w.call(0, "GET", "/v1/dbs/d/streams/s/records", &t, Bytes::new()).await;
        assert_eq!(r.status, 200);
        assert!(String::from_utf8_lossy(&r.body).contains(r#"{"b":1,"a":2}"#), "{}", excerpt(&r));

        for (route, body) in [
            ("tables/t/rows", r#"{"row":{"id":2,"v":{"a":1,"a":2}}}"#),
            ("streams/s/records", r#"{"records":[{"json":{"a":1,"a":2}}]}"#),
        ] {
            let r = post(&w, &t, &format!("/v1/dbs/d/{route}"), body).await;
            assert_eq!(r.status, 400, "{route}: {}", excerpt(&r));
        }
        let ndjson = http::Request::post("/v1/dbs/d/streams/s/records")
            .header("authorization", format!("Bearer {t}"))
            .header("content-type", "application/x-ndjson")
            .body(axum::body::Body::from("{\"a\":1,\"a\":2}\n"))
            .unwrap();
        let r = tower::ServiceExt::oneshot(w.node(0).router().unwrap(), ndjson).await.unwrap();
        assert_eq!(r.status(), 400);

        let page = console(&w, &t, "GET", "/console/dbs/d/streams/s", None).await;
        assert_eq!(page.status, 200, "{}", excerpt(&page));
        let html = std::str::from_utf8(&page.body).expect("utf-8");
        let csrf =
            html.split_once(r#"name="csrf" value=""#).expect("csrf token").1.split_once('"').expect("csrf end").0;

        let dup = console(
            &w,
            &t,
            "POST",
            "/console/dbs/d/streams/s/records",
            Some(format!("csrf={csrf}&json=1&value=%7B%22a%22%3A1%2C%22a%22%3A2%7D")),
        )
        .await;
        let dup_loc = dup.headers.get("location").and_then(|v| v.to_str().ok()).unwrap_or("");
        assert_eq!(dup.status, 303, "{dup_loc}");
        assert!(dup_loc.contains("err="), "expected error redirect, got {dup_loc}");

        let ok = console(
            &w,
            &t,
            "POST",
            "/console/dbs/d/streams/s/records",
            Some(format!("csrf={csrf}&json=1&value=%7B%22b%22%3A1%2C%22a%22%3A2%7D")),
        )
        .await;
        let ok_loc = ok.headers.get("location").and_then(|v| v.to_str().ok()).unwrap_or("");
        assert_eq!(ok.status, 303, "{ok_loc}");
        assert!(ok_loc.contains("ok="), "expected ok redirect, got {ok_loc}");

        let r = w.call(0, "GET", "/v1/dbs/d/streams/s/records?from_seq=1", &t, Bytes::new()).await;
        assert_eq!(r.status, 200);
        assert!(String::from_utf8_lossy(&r.body).contains(r#"{"b":1,"a":2}"#), "{}", excerpt(&r));
        w.shutdown();
    });
}

#[test]
fn ndjson_append_stops_at_record_limit() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let r = post(&w, &t, "/v1/dbs/d/streams", r#"{"name":"s"}"#).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        for (lines, status) in [(100_000, 200), (8 * MIB, 413)] {
            let body = "1\n".repeat(lines);
            let body_bytes = body.len();
            let request = http::Request::post("/v1/dbs/d/streams/s/records")
                .header("authorization", format!("Bearer {t}"))
                .header("content-type", "application/x-ndjson")
                .body(axum::body::Body::from(body))
                .unwrap();
            let before = reset_peak_bytes();
            let r = tower::ServiceExt::oneshot(w.node(0).router().unwrap(), request).await.unwrap();
            let peak = peak_growth_bytes(before);
            assert_eq!(r.status(), status, "{lines} lines");
            assert!(status == 200 || peak <= 3 * body_bytes, "{:.0} MiB for {lines} lines", mib(peak));
        }
        w.shutdown();
    });
}

#[test]
fn large_batches_are_accepted() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d1@ingest.test").await;
        w.create_db(0, &t, "d").await;
        let columns: Vec<Json> = (0..50).map(|c| json!({"name": format!("c{c}"), "type": "int"})).collect();
        let table = json!({"name": "t", "columns": columns, "primary_key": ["c0"]});
        let r = post(&w, &t, "/v1/dbs/d/tables", table.to_string()).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let r = post(&w, &t, "/v1/dbs/d/streams", r#"{"name":"s"}"#).await;
        assert_eq!(r.status, 201, "{}", excerpt(&r));
        let mut event_table = defaulted_time_table("ev");
        event_table["columns"].as_array_mut().unwrap().extend(columns[..10].iter().cloned());
        create_event_table(&w, &t, "d", event_table).await;

        let row = |i: usize, column_count: usize| {
            let columns: Vec<String> = (0..column_count).map(|c| format!(r#""c{c}":{}"#, i + c)).collect();
            format!("{{{}}}", columns.join(","))
        };
        let batch = |count: usize, item: &dyn Fn(usize) -> String| {
            format!("[{}]", (0..count).map(item).collect::<Vec<_>>().join(","))
        };
        let rows = batch(10_000, &|i| row(i, 50));
        let records = batch(100_000, &|i| format!(r#"{{"json":{}}}"#, row(i, 6)));
        let events = batch(100_000, &|i| row(i, 10));
        for (route, body) in [
            ("tables/t/rows", format!(r#"{{"rows":{rows}}}"#)),
            ("streams/s/records", format!(r#"{{"records":{records}}}"#)),
            (
                "txn",
                format!(
                    r#"{{"ops":[{{"insert_events":{{"table":"ev","rows":{events}}}}},{{"append":{{"stream":"s","records":[{{"json":1}}]}}}}]}}"#
                ),
            ),
        ] {
            let r = post(&w, &t, &format!("/v1/dbs/d/{route}"), body).await;
            assert!(r.status < 300, "{route}: {} {}", r.status, excerpt(&r));
        }
        w.shutdown();
    });
}

/// Maximum bulk insert body size used in tests, below the 32 MiB limit.
const BULK_BODY_BYTES: usize = 30 * MIB;

/// Runs `f` on a multi-thread runtime with a real clock.
fn run_threaded<F: std::future::Future>(f: F) -> F::Output {
    let level = baserunna_util::log::level();
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Error));
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().expect("runtime");
    let out = rt.block_on(f);
    baserunna_util::log::set_level(level);
    out
}

#[test]
#[ignore = "TODO blocker: stream JSON request bodies and charge bulk insert buffers to MemoryGate"]
fn concurrent_bulk_inserts_respect_node_memory_budget() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_threaded(async {
        let defaults = NodeConfig::default();
        let budget = defaults.engine.memory_bytes + defaults.engine.cache_bytes;
        eprintln!(
            "node memory_bytes {} MiB, cache_bytes {} MiB",
            mib(defaults.engine.memory_bytes),
            mib(defaults.engine.cache_bytes)
        );
        let mut measured = Vec::new();
        for &(shape, row) in ROW_SHAPES.iter().filter(|(s, _)| *s != "{\"event\":\"x\"}") {
            // Run a 4 MiB request first to estimate the heap usage per body byte.
            let (w, t) = bulk_world().await;
            let (small, _) = json_rows(4 * MIB, row);
            let before = reset_peak_bytes();
            let r = post(&w, &t, "/v1/dbs/d/events/ev/rows", small.clone()).await;
            let per_byte = peak_growth_bytes(before) as f64 / small.len() as f64;
            eprintln!("rows {shape}: a 4 MiB bulk insert: status {}, heap peak {per_byte:.1}x the body", r.status);
            close_bulk_world(w, &t).await;
            let body_bytes = BULK_BODY_BYTES.min(((1u64 << 30) as f64 / per_byte) as usize);
            let (body, rows) = json_rows(body_bytes, row);
            let mut single = 0;
            for n in [1, 2, 4] {
                if n > 1 && single * n > 5 << 30 {
                    eprintln!("rows {shape}: skipping {n} requests, which would need about {:.0} MiB", mib(single * n));
                    continue;
                }
                // Start a fresh node for each round so that earlier merges do not overlap the measurement.
                let (w, t) = bulk_world().await;
                let requests = vec![("/v1/dbs/d/events/ev/rows".to_string(), body.clone()); n];
                let gate_before = w.node(0).engine.shared.memory.used();
                let sampler = GaugeSampler::start(&w);
                let before = reset_peak_bytes();
                let out = join_posts(spawn_posts(&w, &t, requests)).await;
                let peak = peak_growth_bytes(before);
                let gauges = sampler.finish().await;
                let longest = out.iter().map(|o| o.elapsed).max().unwrap_or_default();
                let gate_growth = gauges.memory_gate_bytes.saturating_sub(gate_before);
                eprintln!(
                    "rows {shape}: {n} concurrent bulk inserts of {:.1} MiB and {rows} rows: statuses {:?}, \
                     heap peak +{:.0} MiB ({:.0} MiB per request, {:.1}x the body), MemoryGate peak +{:.1} MiB, \
                     longest {longest:?}",
                    mib(body.len()),
                    statuses(&out),
                    mib(peak),
                    mib(peak / n),
                    peak as f64 / n as f64 / body.len() as f64,
                    mib(gate_growth),
                );
                if let Some(o) = out.iter().find(|o| o.status != 201) {
                    eprintln!("  rejected: {}", o.body);
                }
                let bound = close_bulk_world(w, &t).await;
                eprintln!("  the table holds {bound} rows of the {} sent", n * rows);
                if n == 1 {
                    single = peak;
                }
                measured.push((shape, n, peak));
            }
        }
        for (shape, n, peak) in measured {
            assert!(
                peak <= budget + budget / 8,
                "{n} concurrent bulk inserts of rows {shape} grew the heap by {:.0} MiB; the node's memory budgets \
                 total {:.0} MiB",
                mib(peak),
                mib(budget)
            );
        }
    });
}

/// Starts a node with database `d` and event table `ev`.
async fn bulk_world() -> (World, String) {
    let w = World::with_config(1, STORE_LATENCY_MS, production_limits).await;
    let t = w.signup(0, "d2@ingest.test").await;
    w.create_db(0, &t, "d").await;
    create_event_table(&w, &t, "d", defaulted_time_table("ev")).await;
    (w, t)
}

/// Waits for bulk insert flushes and maintenance to stop, stops the node, and returns the row count.
async fn close_bulk_world(w: World, token: &str) -> u64 {
    let mut idle_for = 0;
    while idle_for < 3 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        idle_for = if w.node(0).maintainer.active() == 0 { idle_for + 1 } else { 0 };
    }
    let rows = table_info(&w, token, "d", "ev").await["rows"].as_u64().unwrap_or(0);
    w.shutdown();
    rows
}

/// Request body that yields frames from a channel until the sender is dropped.
struct StalledBody {
    rx: tokio::sync::mpsc::Receiver<Bytes>,
    remaining: u64,
}

impl http_body::Body for StalledBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        self.rx.poll_recv(cx).map(|b| {
            b.map(|b| {
                self.remaining = self.remaining.saturating_sub(b.len() as u64);
                Ok(http_body::Frame::data(b))
            })
        })
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.remaining)
    }
}

const STALLED_BODY_BYTES: usize = 16 * MIB;
const STALLED_PREFIX_BYTES: usize = 8 * MIB;
const STALL: Duration = Duration::from_secs(600);

/// Sends a partial body to `path`, pauses for `STALL`, and returns the response status and retained heap bytes.
async fn stall_request_body(w: &World, token: &str, path: &str) -> (Option<u16>, isize) {
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(64);
    let body = StalledBody { rx, remaining: STALLED_BODY_BYTES as u64 };
    let req = http::Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {token}"))
        .header("content-length", STALLED_BODY_BYTES.to_string())
        .body(axum::body::Body::new(body))
        .expect("request");
    let router = w.node(0).router().expect("router");
    let before = allocated_bytes();
    let task = tokio::spawn(async move {
        use tower::ServiceExt;
        let Ok(resp) = router.oneshot(req).await;
        resp.status().as_u16()
    });
    let chunk = format!("[{}", "{},".repeat(MIB / 3));
    for _ in 0..STALLED_PREFIX_BYTES / chunk.len() {
        tx.send(Bytes::from(chunk.clone().into_bytes())).await.expect("send");
    }
    let started = Instant::now();
    while started.elapsed() < STALL && !task.is_finished() {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let held = heap_change_bytes(before);
    let status = match task.is_finished() {
        true => Some(task.await.expect("request task")),
        false => {
            drop(tx);
            let s = task.await.expect("request task");
            eprintln!(
                "  after the client closed the body: status {s}, heap {:+.1} MiB",
                heap_change_bytes(before) as f64 / MIB as f64
            );
            None
        }
    };
    (status, held)
}

#[test]
#[ignore = "TODO blocker: stream JSON request bodies and charge bulk insert buffers to MemoryGate (body read timeout)"]
fn stalled_request_body_times_out() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d3@ingest.test").await;
        w.create_db(0, &t, "d").await;
        create_event_table(&w, &t, "d", defaulted_time_table("ev")).await;
        let mut measured = Vec::new();
        for path in ["/v1/dbs/d/events/ev/rows", "/v1/dbs/d/txn"] {
            let (status, held) = stall_request_body(&w, &t, path).await;
            eprintln!(
                "{path}: {} MiB of a {} MiB body, then no data for {STALL:?} of test-clock time: response {status:?}, \
                 heap held at the end of the stall {:+.1} MiB",
                STALLED_PREFIX_BYTES / MIB,
                STALLED_BODY_BYTES / MIB,
                held as f64 / MIB as f64
            );
            measured.push((path, status));
        }
        for (path, status) in measured {
            assert!(status.is_some(), "{path}: a request body that stalled for {STALL:?} did not time out");
        }
        w.shutdown();
    });
}

/// Writes all of `data` to `s`.
async fn write_all(s: &tokio::net::TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        s.writable().await.expect("writable");
        match s.try_write(data) {
            Ok(n) => data = &data[n..],
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("write: {e}"),
        }
    }
}

#[test]
#[ignore = "TODO blocker: stream JSON request bodies and charge bulk insert buffers to MemoryGate (body read timeout)"]
fn stalled_request_body_times_out_over_tcp() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    let level = baserunna_util::log::level();
    baserunna_util::log::set_level(Some(baserunna_util::log::Level::Error));
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().expect("runtime");
    rt.block_on(async {
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "d3tcp@ingest.test").await;
        w.create_db(0, &t, "d").await;
        create_event_table(&w, &t, "d", defaulted_time_table("ev")).await;
        // Serves the router as `main.rs` does.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listen");
        let addr = listener.local_addr().expect("address");
        let app = w.node(0).router().expect("router");
        tokio::spawn(async move {
            axum::serve(listener, app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await
        });
        let s = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let before = allocated_bytes();
        let head = format!(
            "POST /v1/dbs/d/events/ev/rows HTTP/1.1\r\nhost: {addr}\r\ncontent-type: application/json\r\n\
             authorization: Bearer {t}\r\ncontent-length: {STALLED_BODY_BYTES}\r\n\r\n["
        );
        write_all(&s, head.as_bytes()).await;
        write_all(&s, "{},".repeat(STALLED_PREFIX_BYTES / 3).as_bytes()).await;
        let started = Instant::now();
        let mut answer = None;
        while started.elapsed() < STALL {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let mut buf = [0u8; 512];
            match s.try_read(&mut buf) {
                Ok(0) => {
                    answer = Some(format!("connection closed after {:?}", started.elapsed()));
                    break;
                }
                Ok(n) => {
                    answer = Some(format!(
                        "response after {:?}: {}",
                        started.elapsed(),
                        String::from_utf8_lossy(&buf[..n.min(200)])
                    ));
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) => {
                    answer = Some(format!("read error after {:?}: {e}", started.elapsed()));
                    break;
                }
            }
        }
        let held = heap_change_bytes(before);
        eprintln!(
            "TCP: {} MiB of a {} MiB bulk insert body, then no data for up to {STALL:?}: {}, heap held {:+.1} MiB",
            STALLED_PREFIX_BYTES / MIB,
            STALLED_BODY_BYTES / MIB,
            answer.as_deref().unwrap_or("no response and the connection is open"),
            held as f64 / MIB as f64
        );
        drop(s);
        tokio::time::sleep(Duration::from_secs(1)).await;
        eprintln!(
            "TCP: after the client closed the connection: heap {:+.1} MiB",
            heap_change_bytes(before) as f64 / MIB as f64
        );
        w.shutdown();
        assert!(answer.is_some(), "a request body that stalled for {STALL:?} over TCP did not time out");
    });
    baserunna_util::log::set_level(level);
}

/// Start of the day that holds every row of a merge measurement.
const MERGE_DAY_MS: i64 = 1_749_000_000_000 / DAY_MS * DAY_MS;

/// Small event `i` in the merge day, from 1 of 100,000 users and 8 event names.
fn small_event(i: usize) -> String {
    let time = MERGE_DAY_MS + (i as i64 * 7_919) % DAY_MS;
    format!(r#"{{"t":{time},"u":"u{:07}","e":"e{}"}}"#, i % 100_000, i % 8)
}

fn small_event_table(name: &str) -> Json {
    json!({"name": name, "columns": [{"name": "t", "type": "time"}, {"name": "u", "type": "string"},
        {"name": "e", "type": "string"}], "time_column": "t", "order_by": ["t"]})
}

/// Bulk inserts that each create a single part. `event_merge_fan_in` parts of a tier start a merge.
const PARTS_BEFORE_TRIGGER: usize = 7;

/// Inserts `rows` events into `table` as `PARTS_BEFORE_TRIGGER` parts of a size tier.
async fn insert_merge_inputs(w: &World, token: &str, db: &str, table: &str, rows: usize, first_row: usize) {
    let per_part = rows.div_ceil(PARTS_BEFORE_TRIGGER);
    for p in 0..PARTS_BEFORE_TRIGGER {
        let start = first_row + p * per_part;
        let end = (first_row + rows).min(start + per_part);
        let body = format!("[{}]", (start..end).map(small_event).collect::<Vec<_>>().join(","));
        bulk_insert(w, token, db, table, body).await;
    }
}

/// Single-row bulk insert that adds the final part needed to trigger a merge.
fn trigger_body(i: usize) -> String {
    format!("[{}]", small_event(i))
}

fn print_parts(info: &Json) {
    for p in info["parts"].as_array().into_iter().flatten() {
        eprintln!(
            "  part: {} rows, {:.1} MiB raw, {:.2} MiB stored, level {}",
            p["rows"],
            mib(p["raw_bytes"].as_u64().unwrap_or(0) as usize),
            mib(p["bytes"].as_u64().unwrap_or(0) as usize),
            p["level"]
        );
    }
}

/// Waits until `PartsMerged` reaches `target` or `limit` elapses, and returns the elapsed time.
async fn wait_for_merges(target: u64, limit: Duration) -> Option<Duration> {
    let started = Instant::now();
    while probe::count(Probe::PartsMerged) < target {
        if started.elapsed() > limit {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Some(started.elapsed())
}

struct MergePeak {
    rows: u64,
    peak: usize,
    retained: isize,
    stored_bytes: u64,
}

/// Waits until background maintenance leaves the table's part count unchanged for 10 minutes.
async fn settle_parts(w: &World, token: &str, db: &str, table: &str) -> Json {
    let mut last = usize::MAX;
    loop {
        tokio::time::sleep(Duration::from_secs(600)).await;
        let info = table_info(w, token, db, table).await;
        if part_count(&info) == last {
            return info;
        }
        last = part_count(&info);
    }
}

/// Rows per bulk insert during merge setup. Each insert creates a single part.
const ROWS_PER_INSERT: usize = 100_000;

/// Inserts `rows` small events into a past partition and returns the heap peak of the settling merge.
async fn measure_merge(rows: usize) -> MergePeak {
    let w = World::with_config(1, 0, production_limits).await;
    let t = w.signup(0, "e@merge.test").await;
    w.create_db(0, &t, "d").await;
    create_event_table(&w, &t, "d", small_event_table("ev")).await;
    for start in (0..rows).step_by(ROWS_PER_INSERT) {
        let body =
            format!("[{}]", (start..rows.min(start + ROWS_PER_INSERT)).map(small_event).collect::<Vec<_>>().join(","));
        bulk_insert(&w, &t, "d", "ev", body).await;
    }
    let info = settle_parts(&w, &t, "d", "ev").await;
    eprintln!("{rows} rows after tier merges:");
    print_parts(&info);
    // Advance past `event_settle_ms` and insert a row into another day to trigger the settling merge.
    tokio::time::sleep(Duration::from_millis(w.node(0).cfg.engine.event_settle_ms) + Duration::from_secs(3600)).await;
    let merged = probe::count(Probe::PartsMerged);
    let before = reset_peak_bytes();
    let other_day = format!(r#"[{{"t":{},"u":"x","e":"x"}}]"#, MERGE_DAY_MS - DAY_MS);
    bulk_insert(&w, &t, "d", "ev", other_day).await;
    let started = Instant::now();
    let mut took = None;
    while started.elapsed() < Duration::from_secs(3600) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if part_count(&table_info(&w, &t, "d", "ev").await) == 2 {
            took = Some(started.elapsed());
            break;
        }
    }
    eprintln!("{} merges ran while the partition settled", probe::count(Probe::PartsMerged) - merged);
    let peak = peak_growth_bytes(before);
    let retained = heap_change_bytes(before);
    let info = table_info(&w, &t, "d", "ev").await;
    print_parts(&info);
    let parts: Vec<Json> =
        info["parts"].as_array().into_iter().flatten().filter(|p| p["rows"].as_u64() != Some(1)).cloned().collect();
    let out = MergePeak {
        rows: parts.iter().map(|p| p["rows"].as_u64().unwrap_or(0)).sum(),
        peak,
        retained,
        stored_bytes: parts.iter().map(|p| p["bytes"].as_u64().unwrap_or(0)).sum(),
    };
    eprintln!(
        "{rows} rows: merge done after {took:?}, {} parts left; heap peak +{:.0} MiB ({:.0} bytes per row), \
         retained {:+.0} MiB, transient {:.0} MiB ({:.0} bytes per row); stored part {:.1} MiB ({:.2} bytes per row)",
        parts.len(),
        mib(peak),
        peak as f64 / out.rows as f64,
        out.retained as f64 / MIB as f64,
        (peak as f64 - out.retained as f64) / MIB as f64,
        (peak as f64 - out.retained as f64) / out.rows as f64,
        mib(out.stored_bytes as usize),
        out.stored_bytes as f64 / out.rows as f64,
    );
    assert!(took.is_some(), "the merge of {rows} rows did not finish");
    w.shutdown();
    out
}

#[test]
#[ignore = "TODO blocker: bound memory usage during part merges"]
fn merge_memory_does_not_grow_with_rows() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        probe::record();
        let mut measured = Vec::new();
        for rows in [1_000_000, 2_000_000, 4_000_000, 8_000_000] {
            measured.push(measure_merge(rows).await);
        }
        probe::finish();
        let (small, large) = (&measured[0], &measured[measured.len() - 1]);
        let row_ratio = large.rows as f64 / small.rows as f64;
        let peak_ratio = large.peak as f64 / small.peak as f64;
        let cap = NodeConfig::default().engine.event_part_max_bytes;
        let stored_per_row = large.stored_bytes as f64 / large.rows as f64;
        let per_row = large.peak as f64 / large.rows as f64;
        eprintln!(
            "rows grew {row_ratio:.2}x and the merge heap peak grew {peak_ratio:.2}x; extrapolation to 100M rows: \
             heap peak {:.1} GiB, stored part {:.2} GiB against the {:.0} GiB merge planning cap",
            per_row * 1e8 / (1u64 << 30) as f64,
            stored_per_row * 1e8 / (1u64 << 30) as f64,
            cap as f64 / (1u64 << 30) as f64,
        );
        assert!(
            peak_ratio <= 1.5,
            "a merge of {} rows grew the heap by {:.0} MiB, {peak_ratio:.2}x the {:.0} MiB of a merge of {} rows",
            large.rows,
            mib(large.peak),
            mib(small.peak),
            small.rows
        );
    });
}

/// Production limits with a 1 ms merge timeout so that every merge fails.
fn merges_time_out(c: &mut NodeConfig) {
    production_limits(c);
    c.engine.event_merge_max_ms = 1;
}

/// Triggers maintenance with a single-row bulk insert and returns the store request counts for `db_id`.
async fn trigger_maintenance(
    w: &World,
    token: &str,
    db_id: &str,
    row: usize,
) -> baserunna_storage::store::metered::StoreCounts {
    let before = w.store.scope(db_id);
    let other_day = format!(r#"[{{"t":{},"u":"x","e":"x"}}]"#, MERGE_DAY_MS - 30 * DAY_MS + row as i64);
    bulk_insert(w, token, "d", "ev", other_day).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    let after = w.store.scope(db_id);
    baserunna_storage::store::metered::StoreCounts {
        gets: after.gets - before.gets,
        puts: after.puts - before.puts,
        lists: after.lists - before.lists,
        deletes: after.deletes - before.deletes,
        put_bytes: after.put_bytes - before.put_bytes,
    }
}

#[test]
#[ignore = "TODO blocker: bound memory usage during part merges (failed merges repeat after a restart)"]
fn failed_merge_is_not_retried_after_restart() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let mut w = World::with_config(1, STORE_LATENCY_MS, merges_time_out).await;
        let t = w.signup(0, "e2@merge.test").await;
        let db_id = w.create_db(0, &t, "d").await;
        create_event_table(&w, &t, "d", small_event_table("ev")).await;
        insert_merge_inputs(&w, &t, "d", "ev", 7_000, 0).await;
        let first = trigger_maintenance(&w, &t, &db_id, 0).await;
        bulk_insert(&w, &t, "d", "ev", trigger_body(7_000)).await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        let failing = w.store.scope(&db_id);
        let info = table_info(&w, &t, "d", "ev").await;
        eprintln!("after the eighth part: {} parts", part_count(&info));
        let control = trigger_maintenance(&w, &t, &db_id, 1).await;
        eprintln!("insert into another partition without a merge: {first:?}");
        eprintln!("insert into another partition while the failed merge is remembered: {control:?}");
        let stopped = w.store.scope(&db_id);
        w.node(0).stop();
        w.restart_node(0).await;
        let r = w.call(0, "PUT", "/v1/dbs/d/kv/lease", &t, Bytes::from_static(b"1")).await;
        assert_eq!(r.status, 200, "{}", excerpt(&r));
        tokio::time::sleep(Duration::from_secs(60)).await;
        let reopened = w.store.scope(&db_id);
        eprintln!(
            "restart and a KV write: {} GETs, {} PUTs, {} LISTs, {} DELETEs",
            reopened.gets - stopped.gets,
            reopened.puts - stopped.puts,
            reopened.lists - stopped.lists,
            reopened.deletes - stopped.deletes
        );
        let after_restart = trigger_maintenance(&w, &t, &db_id, 2).await;
        eprintln!("insert into another partition after a restart: {after_restart:?}");
        let info = table_info(&w, &t, "d", "ev").await;
        eprintln!("{} parts at the end; store requests before the restart {failing:?}", part_count(&info));
        w.shutdown();
        assert!(
            after_restart.deletes <= control.deletes && after_restart.gets <= control.gets + 2.0,
            "after a restart, maintenance attempted the failed merge again: {after_restart:?}, compared with \
             {control:?} before the restart"
        );
    });
}

const SPREAD_FROM_MS: i64 = 1_700_000_000_000 / HOUR_MS * HOUR_MS;

#[test]
#[ignore = "TODO blocker: limit partitions per bulk insert"]
fn bulk_insert_partitions_are_limited() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        let mut measured = Vec::new();
        for k in [100usize, 1_000, 10_000] {
            let w = World::with_config(1, 0, production_limits).await;
            let t = w.signup(0, "f@partitions.test").await;
            let db_id = w.create_db(0, &t, "d").await;
            create_event_table(
                &w,
                &t,
                "d",
                json!({"name": "ev", "columns": [{"name": "t", "type": "time"}], "time_column": "t",
                    "order_by": ["t"], "partition": "hour"}),
            )
            .await;
            let body = format!(
                "[{}]",
                (0..k)
                    .map(|h| format!(r#"{{"t":{}}}"#, SPREAD_FROM_MS + h as i64 * HOUR_MS))
                    .collect::<Vec<_>>()
                    .join(",")
            );
            let body_bytes = body.len();
            let size_before = db_info(&w, &t, "d").await["stats"]["size_bytes"].as_u64().unwrap_or(0);
            let stored_before = w.stored_bytes(&db_id);
            w.store.set_latency_ms(STORE_LATENCY_MS);
            let puts_before = w.store.scope(&db_id).puts;
            let before = reset_peak_bytes();
            let started = Instant::now();
            let task = spawn_posts(&w, &t, vec![("/v1/dbs/d/events/ev/rows".to_string(), body)]).pop().expect("task");
            let (mut answered, mut puts_at_answer) = (None, 0.0);
            let (mut last_puts, mut last_put_at) = (puts_before, Duration::ZERO);
            let mut heap_max_during = 0isize;
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                heap_max_during = heap_max_during.max(heap_change_bytes(before));
                let puts = w.store.scope(&db_id).puts;
                if puts != last_puts {
                    (last_puts, last_put_at) = (puts, started.elapsed());
                }
                if answered.is_none() && task.is_finished() {
                    answered = Some(started.elapsed());
                    puts_at_answer = puts - puts_before;
                }
                if (answered.is_some() && started.elapsed() > last_put_at + Duration::from_secs(120))
                    || started.elapsed() > Duration::from_secs(4 * 3600)
                {
                    break;
                }
            }
            let out = task.await.expect("request task");
            let peak = peak_growth_bytes(before);
            w.store.set_latency_ms(0);
            tokio::time::sleep(Duration::from_secs(60)).await;
            let info = table_info(&w, &t, "d", "ev").await;
            let size_after = db_info(&w, &t, "d").await["stats"]["size_bytes"].as_u64().unwrap_or(0);
            let stored_after = w.stored_bytes(&db_id);
            let total_puts = last_puts - puts_before;
            eprintln!(
                "K={k}: {:.2} MiB body; status {} after {:?}: {}",
                mib(body_bytes),
                out.status,
                out.elapsed,
                out.body.to_string().chars().take(200).collect::<String>()
            );
            eprintln!(
                "  PUTs: {puts_at_answer} at response arrival, {total_puts} in total, the last at {last_put_at:?} \
                 after request start; heap peak +{:.1} MiB, heap growth sampled up to +{:.1} MiB",
                mib(peak),
                heap_max_during as f64 / MIB as f64
            );
            eprintln!(
                "  table: {} rows in {} parts; database size_bytes {:+} bytes, stored objects {:+} bytes",
                info["rows"],
                part_count(&info),
                size_after as i64 - size_before as i64,
                stored_after as i64 - stored_before as i64
            );
            // Commits keep the lease so that the lease holder's hourly sweeps can remove unbound parts.
            for hour in 0..3 {
                let r = w.call(0, "PUT", "/v1/dbs/d/kv/sweep", &t, Bytes::from(hour.to_string())).await;
                assert_eq!(r.status, 200, "{}", excerpt(&r));
                tokio::time::sleep(Duration::from_secs(3600)).await;
            }
            eprintln!(
                "  stored objects 3 hours later {:+} bytes",
                w.stored_bytes(&db_id) as i64 - stored_before as i64
            );
            measured.push((k, out.status, total_puts, puts_at_answer, answered));
            w.shutdown();
        }
        for (k, status, total, at_answer, answered) in measured {
            assert!(
                total <= at_answer + 2.0,
                "a bulk insert into {k} partitions (status {status}) caused {} PUTs after its response at {answered:?}",
                total - at_answer
            );
            assert!(total <= 1_000.0, "a single bulk insert into {k} partitions caused {total} PUTs");
        }
    });
}

/// Rows in each table of a maintenance concurrency measurement.
const CONCURRENT_MERGE_ROWS: usize = 500_000;

#[test]
#[ignore = "TODO blocker: limit event maintenance concurrency across the node and charge its memory"]
fn event_merges_share_a_node_wide_limit() {
    let _heap_lock = HEAP_MEASUREMENT_LOCK.lock();
    run_paused(async {
        probe::record();
        let w = World::with_config(1, 0, production_limits).await;
        let t = w.signup(0, "g@maint.test").await;
        let compaction = w.node(0).cfg.engine.compaction_concurrency;
        let mut measured = Vec::new();
        for tables in [1usize, 4, 16] {
            let db = format!("g{tables}");
            w.create_db(0, &t, &db).await;
            for i in 0..tables {
                let name = format!("ev{i}");
                create_event_table(&w, &t, &db, small_event_table(&name)).await;
                insert_merge_inputs(&w, &t, &db, &name, CONCURRENT_MERGE_ROWS, i * CONCURRENT_MERGE_ROWS).await;
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert_eq!(part_count(&table_info(&w, &t, &db, "ev0").await), PARTS_BEFORE_TRIGGER);
            w.store.set_latency_ms(STORE_LATENCY_MS);
            let merged = probe::count(Probe::PartsMerged);
            let gate_before = w.node(0).engine.shared.memory.used();
            let sampler = GaugeSampler::start(&w);
            let before = reset_peak_bytes();
            let triggers: Vec<(String, String)> =
                (0..tables).map(|i| (format!("/v1/dbs/{db}/events/ev{i}/rows"), trigger_body(i))).collect();
            let out = join_posts(spawn_posts(&w, &t, triggers)).await;
            let took = wait_for_merges(merged + tables as u64, Duration::from_secs(3600)).await;
            let peak = peak_growth_bytes(before);
            let gauges = sampler.finish().await;
            w.store.set_latency_ms(0);
            eprintln!(
                "{tables} tables of {CONCURRENT_MERGE_ROWS} rows: trigger statuses {:?}; all merges done after \
                 {took:?}; heap peak +{:.0} MiB ({:.0} MiB per table); at most {} tables in maintenance at once; \
                 fewest free compaction slots {} of {compaction}; MemoryGate peak {:+.1} MiB",
                statuses(&out),
                mib(peak),
                mib(peak / tables),
                gauges.active_maintenance,
                gauges.min_compaction_permits,
                (gauges.memory_gate_bytes as f64 - gate_before as f64) / MIB as f64,
            );
            assert!(took.is_some(), "the merges of {tables} tables did not finish");
            measured.push((tables, peak, gauges));
        }
        probe::finish();
        let single = measured[0].1;
        let budget = w.node(0).cfg.engine.memory_bytes;
        for (tables, peak, _) in &measured {
            assert!(
                *peak <= (2 * single).max(budget),
                "merges in {tables} tables grew the heap by {:.0} MiB, {:.1}x the {:.0} MiB of a single merge",
                mib(*peak),
                *peak as f64 / single as f64,
                mib(single)
            );
        }
        w.shutdown();
    });
}
