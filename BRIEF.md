# Brief: Run each owner worker in its own OS process

## 1. Decision

### Problem

All owner workers on a node still run inside the server's OS process and share its heap and scheduler. A tenant that allocates memory outside our tracked counters or burns CPU slows down or crashes every other tenant on the node. We cannot enforce Linux cgroup memory and CPU limits until each owner worker runs in its own OS process.

### Necessity

If we do nothing, tenant isolation stays blocked at in-process counters that miss dependency allocations and CPU starvation. Moving workers into separate OS processes is the core step of Milestone 4 in `ISOLATION_PLAN.md` and must be built and benchmarked before we add cgroup enforcement or split crates.

### Request

The request is to move each owner worker into its own OS process behind Unix domain socket HTTP IPC, then measure the real performance cost so we can apply Amdahl's law to see what overhead is recoverable versus fixed IPC cost. Linux cgroup limits come in the next PR after process separation is working and benchmarked.

### Precedent

Multi-tenant database hosts isolate tenants by running a front-end server that authenticates and routes HTTP requests to per-tenant worker processes over local Unix domain sockets. Multi-call binaries (`current_exe()` with a `worker` subcommand) avoid packaging two executables. Keeping stdin open from parent to child gives portable parent-death detection on Linux and macOS without unsafe `prctl` calls.

### Cost

- **New concepts for users:** None. The HTTP API, error codes, and database semantics stay the same.
- **New options:** Two operator environment variables: `BASERUNNA_WORKERS` (`process` or `in-process`, defaulting to `process` for persistent stores and `in-process` for `mem:`) and `BASERUNNA_WORKER_THREADS` (worker Tokio threads, defaulting to `1`).
- **New failure modes:** A worker process can fail to start, crash mid-request, or lag during shutdown. The server maps dead-worker transport errors to retryable HTTP `503` responses, reaps exited workers, removes stale sockets, and spawns a fresh worker on the next request. If the server dies abruptly, stdin EOF stops every worker process so no orphan processes remain.
- **Weaker guarantees:** None. Each worker process keeps a unique `{node_id}/{suffix}` lease identity and releases its leases on graceful shutdown.
- **Code to maintain:** One new module (`crates/baserunna/src/worker_process.rs`), a `WorkerHost` trait and `WorkerConfig` in `worker.rs`, host-side internal endpoints in `api/mod.rs`, `baserunna worker` mode in `main.rs`, and real-process integration tests.

### Size

Estimated net size: roughly 750–950 lines of production code plus 250–350 lines of real-process tests and benchmark support.

### Verdict

**Build it.** Process separation is the prerequisite for kernel-enforced cgroup limits and for measuring real IPC cost directly on our own implementation.

## 2. Design

### Candidates Considered

1. **Do less (keep workers in-process):** Rejected. In-process workers share one heap and scheduler and cannot be placed in per-owner cgroups.
2. **Loopback TCP sockets (`127.0.0.1:0`) with per-worker auth tokens:** Rejected. Ephemeral ports can exhaust under 1,000 owners, add TCP stack and `TIME_WAIT` overhead, and require generating and checking per-worker secrets.
3. **Separate `baserunna-worker` binary now:** Rejected. A second binary complicates `cargo run`, tests, and packaging without adding isolation beyond a `worker` subcommand in the same binary. The crate split can follow once process isolation hits its performance targets.
4. **Multi-call binary (`baserunna worker`) over HTTP/1.1 on Unix domain sockets inside a `0700` runtime directory (Chosen):**
   - Solves process isolation cleanly with zero port exhaustion and filesystem-enforced local access.
   - Standard design for local multi-process proxies and matches `ISOLATION_PLAN.md`'s Unix socket boundary.
   - Keeps `tests/sim.rs` and unit tests fast and deterministic by retaining in-process workers when `NodeConfig.process_workers` is `None`.
   - Fails cleanly: a dead worker returns `503` and restarts on the next request; a dead server closes stdin and terminates all workers without `unsafe` code.

### Architecture

- **`WorkerHost` trait & `WorkerConfig` (`worker.rs`):**
  - Replace `Worker.host: Weak<Node>` with `host: Arc<dyn WorkerHost>` exposing three operations: `db_exists(db_id)`, `notify_home(owner_id, db, version)`, and `forward_bind(holder, owner_id, db, bind_b64)`.
  - Replace `Worker::draining()`'s host lookup with a local `AtomicBool` set during drain or shutdown.
  - Extract serializable `WorkerConfig` (worker-only fields of `NodeConfig` + `EngineConfig`) so worker processes never receive `cluster_secret`, `admin_password`, or `cookie_key`.
  - Derive `Serialize, Deserialize` on `EngineConfig` (skipping `local_tier`), `Compression`, and `events::exec::Limits`. Add `StoreClock::seed(store_now_ms, error_ms)` and `StoreClock::snapshot()` so a freshly spawned worker starts with the server's synced store clock without an extra object-store probe.
- **Process pool & Unix domain socket transport (`worker_process.rs`):**
  - `ProcessWorkers` manages a private `0700` runtime directory containing `host.sock` (serving the 3 `/internal/v1/host/*` endpoints) and per-worker sockets `w-{id}.sock`.
  - Uses a tiny safe `UnixConnector` with `hyper_util`'s pooled HTTP/1.1 client to stream request and response bodies without buffering.
  - Spawns `worker_bin worker` via `tokio::process::Command`, writes one JSON `WorkerStartConfig` line to stdin, keeps `ChildStdin` open as a parent-death pipe, reads `"ready\n"` from stdout (logs go to stderr), and reaps exited children in a background task.
  - Single-flights worker startup per `owner_id` so concurrent requests for the same owner spawn only one process.
  - Gives each owner worker its own subdirectory `{disk_cache_dir}/owners/{owner_id}` if a disk cache is configured.
- **Server-to-worker control operations (`Node`):**
  - `Node` runs in-process workers by default (tests and simulator) or out-of-process workers when `NodeConfig.process_workers` is `Some(...)` (enabled in `main.rs` and process integration tests).
  - Out-of-process workers expose five lightweight internal endpoints on their Unix socket in addition to DB routes, `/internal/v1/notice`, and `/internal/v1/events/bind`:
    - `GET /internal/v1/worker/lease/{db}` (supports `?open=1` for cold-home lease discovery in multi-node clusters; server caches known lease holders briefly to avoid extra IPC on warm DBs)
    - `POST /internal/v1/worker/is-deleted` (for `create_db` interrupted-deletion repair)
    - `POST /internal/v1/worker/mark-deleted` (for `delete_account` manifest deletion)
    - `POST /internal/v1/worker/drain` (sets `draining` and calls `end_waits`)
    - `POST /internal/v1/worker/shutdown` (marks engine stopping, releases leases concurrently, and triggers process exit)
  - Standalone worker processes run their own `timing::scoped` middleware to attach `Server-Timing` (which the server's `request_context` already preserves) and refresh their `StoreClock` periodically in housekeeping.
- **Benchmarking:**
  - Extend `benches/throughput.rs` with `BENCH_WORKERS=process|in-process` (using `FsStore` on a temp dir when comparing both modes on the same store) so we can measure exact throughput, p50/p99 latency, and CPU time per request in both modes and apply Amdahl's law to the gap.

## 3. Review Triage (Round 1)

- Accepted (Bug 1): Reset `req.version` to `HTTP_11` in `UnixHttpClient::call` and `HttpTransport::call` so `h2c` client requests do not fail with `UserUnsupportedVersion`.
- Accepted (Bug 2 + Design 5e): Catch `SIGTERM`/`SIGINT` in standalone workers so the parent server coordinates draining and lease release, and add a 2 s hard `std::process::exit(0)` fallback in `parent-watch`.
- Accepted (Bug 3 + Design 3): Return `x-baserunna-lease-holder` from `worker_db_routing` so `db_proxy` updates `lease_cache` per database, invalidates only the affected database on `503`, skips single-node polling, and checks `db.current().is_some()` in `worker_lease_holder`.
- Accepted (Design 4a): Separate `drain` (`end_waits=false`) from `end_waits` (`end_waits=true`) so `BASERUNNA_DRAIN_DELAY_MS` does not abort active long polls, and report `worker_processes` in `/healthz`.
- Accepted (Design 1 + Design 5a/5c/5d): Keep `BASERUNNA_WORKERS` defaulting to `in-process` until idle worker eviction, per-owner budgets, and cgroups land; scrub server secret env vars in `spawn_child`; unify `ProcessWorkerTransport::call`; prune `start_locks`.
- Rejected (Design 2): Introducing an async `WorkerPool` trait and routing simulator control calls through HTTP JSON adds boilerplate and slows down `tests/sim.rs`; `standalone_worker_router` already wraps `worker_router` without duplicating DB routes, and the crate split is deferred.
- Rejected (Design 5b): `crates/baserunna/tests/lint.rs` explicitly forbids `tokio::sync::watch`.
- Rejected (Design 5f): Merging `worker_request_context` into `request_context` couples `Node` metrics/logging to `Worker` for ~10 lines saved.
- Rejected as out of scope (Bug 4 + Design 4b, recorded in `TODO.md`): Cross-process `/v1/admin/metrics` histogram bucket aggregation belongs with idle worker eviction; `BASERUNNA_WORKERS` defaults to `in-process` until both land.

## 4. Review Triage (Round 2)

- Accepted (Correctness Bug 1): Pass `draining` and `waits_ended` in `WorkerStartConfig` and re-check both under `running.lock()` upon worker insertion so cold workers spawned during `SIGTERM` or `drain()` do not stall graceful shutdown.
- Accepted (Design 1): Stop an owner's worker process on `delete_account` and `delete_org`, log a startup warning when `BASERUNNA_WORKERS=process` is enabled, and document `BASERUNNA_WORKERS` and `BASERUNNA_WORKER_THREADS` in `SPEC.md`.
- Accepted (Design 2): Scope `lease_cache` entries by `(owner_id, holder)` so `mark_dead` evicts only the affected owner's entries.
- Accepted (Design 4 + Symbol Audit): Delete `ProcessWorkerTransport`, replace `HttpWorkerHost`'s per-DB `remote_homes` set with a `has_peers` `AtomicBool`, narrow internal symbols, and remove dead fields.
- Accepted (Design 5): Record benchmark results in `ISOLATION_PLAN.md`.
- Rejected (Design 3): Splitting `worker_process.rs` into two files and adding an opaque JSON config callback before the crate split adds churn without user value.
