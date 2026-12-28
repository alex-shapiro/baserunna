# Brief: Idle Worker Eviction and Process Isolation by Default

## Problem

Owner worker processes currently stay running until server shutdown. Each idle owner worker keeps 16 to 19 MiB of RSS, open file descriptors, and a cgroup directory alive even when the owner has no active requests or open transactions.

Because idle workers never stop, `BASERUNNA_WORKER_MODE` had to default to `in-process`. Small hosts (such as a 512 MiB instance) would run out of memory after ~25 owners signed in over time, leaving production deployments unisolated by default unless operators explicitly opt in and accept unbounded idle worker growth.

## Necessity

Without idle worker eviction, process isolation is both unsafe to enable by default and leaks memory over time as distinct owners connect. Fixing this unlocks isolated-by-default operation for every persistent deployment (`fs:` and `s3://`).

## Request

The request directly solves the two linked problems: evicting idle owner workers cleanly and flipping `BASERUNNA_WORKER_MODE` to default to `process` for persistent stores.

## Precedent

Multi-tenant process pools (such as serverless worker supervisors and CGI/FPM process managers) track active requests (including open streaming bodies) per worker, reap workers after an idle timeout using a single per-tenant lifecycle lock so incoming requests wait for clean teardown rather than racing with shutdown, and release distributed leases before process exit.

## Candidates Considered

1. **Pool-driven idle eviction coordinated with `start_locks` and tracked streaming bodies, reusing `db_idle_evict_ms` (chosen).** Track `active_requests` via an RAII guard held through both request forwarding and streaming response bodies (`TrackedBody`) and record `last_active` on `tokio::time::Instant`. During `Node::housekeeping`, `WorkerPool::evict_idle` finds workers with zero active requests idle for `db_idle_evict_ms` (5 minutes by default). Each eviction acquires the owner's `start_lock`, atomically marks the worker `evicting` under `self.running` so new requests queue on `start_lock`, and sends `WorkerControlRequest { only_if_idle: true, shutdown_per_db_ms }` so the worker aborts eviction if `Worker::has_active_work()` is true (open interactive transactions, active engine commits/compactions/flushes/sweeps/trims/obsolete-object deletions, event maintenance/buffers, or pending commit notices), or otherwise releases its leases and exits cleanly. Default `BASERUNNA_WORKER_MODE` to `process` in `ServerConfig` (and `in-process` for `mem:` stores).
2. **Worker self-eviction inside each child process.** A child deciding to release leases and exit races with the parent server routing a new request to the dying worker over its Unix socket, causing spurious `503` errors during handoff.
3. **Add a separate `worker_idle_evict_ms` / `BASERUNNA_WORKER_IDLE_MS` knob.** Adds a new configuration concept when `db_idle_evict_ms` (5 minutes) already defines the idle lifetime for tenant database state and is already varied across simulator workloads (`sim_db_churn`, `sim_swarm`).

Candidate 1 is race-free, handles streaming SSE/blob responses and open interactive transactions safely, works identically in process and in-process (simulator) modes, and adds zero new configuration options.

## Cost

- **New concepts for users:** None. `BASERUNNA_WORKER_MODE` now defaults to `process` for persistent stores (`fs:`, `s3://`) and `in-process` for `mem:`.
- **New options:** None. Idle worker eviction reuses `db_idle_evict_ms` (5 minutes).
- **New failure modes:** None. If lease release times out during eviction (for example, during an object-store outage), the pool still stops the idle worker and the next worker recovers after the lease TTL expires.
- **Weaker guarantees:** None. Active streams and open interactive transactions block eviction; evicted workers release leases before exiting so subsequent writes do not wait for lease expiry.
- **Code to maintain:** About +180 lines across `worker_process.rs`, `api/mod.rs`, `node.rs`, `config.rs`, `main.rs`, and tests.

## Size

Estimated diff: roughly +180 / -30 lines across ~8 files (including process integration tests and simulator checks).

## Verdict

**Build it.** Stopping idle owner workers after `db_idle_evict_ms` with lease release and defaulting `BASERUNNA_WORKER_MODE` to `process` makes tenant isolation safe and on by default.

## Review Triage (Round 1)

- Design #1 (per-owner memory/cache budgets, `fly.toml`, and tenant metrics in process mode): user chose to keep `process` as default and fix the shortcomings directly — added worker metrics & `/healthz` aggregation (with flush on idle eviction and shutdown), per-owner defaults (`64` MiB cache, `64` MiB DB memory, `1024` MiB disk cache) in process mode, `32` MiB budgets in `fly.toml`, and updated `SPEC.md` and `DEPLOYING.md`.
- Design #2 / Correctness #1 & #2 (expired-lease manifest PUTs, `Engine::evict_idle` dropping leased handles, sequential release): accepted — fixed `Db::release_lease`, `Db::idle_for`, and concurrent `Engine::release_leases` (`af1648e`); rejected retaining handles in `Engine::unload_idle_across` because memory-pressure unloading must free handle memory (`least_recently_used_idle_databases_are_unloaded`).
- Correctness #3 (`request_costs_stay_within_budget` failed due to stale `has_peers` on in-process workers): accepted — propagate `has_peers` on `Node::refresh_members_at` (`6ba6557`).
- Design Q5 (duplicate in-process spawn and single-caller `active_worker`): accepted — inlined `active_worker` and unified `ensure_in_process` (`416fad7`).

