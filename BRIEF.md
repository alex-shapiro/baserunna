# Brief: Route database requests to in-process owner workers

## 1. Decision

### Problem

Operators who run multi-tenant Baserunna clusters cannot isolate one database owner from another on the same node. Today, every owner on a node shares one `Engine`, one memory budget, one cache, one transaction table, one query slot pool, one event maintenance queue, and one lease identity. Because all tenant work runs in shared node state, moving owners into separate OS processes and Linux cgroups is impossible without first separating per-owner execution behind an HTTP boundary.

### Necessity

If we do nothing, Milestone 3 and Milestone 4 of `ISOLATION_PLAN.md` stay blocked. Every subsequent isolation step depends on this split: idle worker shutdown, server store guards, the system database worker, the server/worker crate split, and per-owner OS processes with cgroups.

### Request

The request is a milestone step toward tenant isolation, not a standalone user feature. It establishes the worker boundary inside each node so later milestones can enforce kernel memory and CPU limits without rewriting request handling or storage code.

### Precedent

Multi-tenant database hosts isolate tenants by placing request parsing, authentication, and routing in a front-end server while running tenant storage and background jobs in per-tenant workers behind an RPC or HTTP boundary. Keeping the boundary on the existing `Transport` trait with streamed HTTP bodies matches how Baserunna already forwards requests between nodes and avoids inventing a second protocol.

### Cost

- **New concepts for users:** None. The HTTP API, error codes, and operational behavior do not change.
- **New options:** None. Workers inherit the node's existing `NodeConfig` and `EngineConfig`.
- **New failure modes:** Two new internal failure cases exist: a worker failing to start after `Node::stop`, and a peer failing to map a worker lease identity back to its node address. Extracting the node ID prefix in `cluster::node_id_of` and guarding worker creation on `stopped` prevent both.
- **Weaker guarantees:** None. Each worker gets a unique lease identity (`{node_id}/{suffix}`), which satisfies invariant 1 of `ISOLATION_PLAN.md`.
- **Code to maintain:** One new module (`worker.rs`) and changes across `node.rs`, `api/`, `cluster.rs`, `env.rs`, and `sim/`.

### Size

The smallest change that solves the problem adds `Worker` and `WorkerTransport`, moves database routes and per-owner state (`Engine`, `OpenTxns`, `Queries`, `Buffers`, `Maintainer`, commit notices, housekeeping) into `Worker`, and updates peer routing, the simulator, and direct-engine tests. Estimated size: roughly 700–1,000 net lines changed across ~12 files.

### Verdict

**Build it.** This is the core architectural step of Milestone 3 and unblocks all remaining isolation milestones with zero user-facing changes.

## 2. Design

### Candidates Considered

1. **Do less (share one `Engine`, separate only caches or routers):** Rejected. Shared `Engine` state keeps one lease identity, one memory gate, one compaction pool, and one event maintainer across owners. That cannot move into per-owner processes in Milestone 4.
2. **Pass requests through Rust method calls instead of `Transport`:** Rejected. Bypassing `Transport` hides body streaming and header serialization bugs until Milestone 4 when workers cross process boundaries.
3. **Standard design (in-process `Worker` per owner behind `Transport` with HTTP context headers and streamed bodies):** Chosen.

### Chosen Architecture

- **Lease identity:** `Node::start` rejects `/` in `cfg.name`. Each worker generates a unique lease identity `format!("{}/{}", node.id, worker_env.random_hex(6))` on startup. `cluster::node_id_of(holder)` returns the prefix before `/`. Peer routing, suspect tracking, `addr_of`, `FORWARD_TO_HEADER`, and simulator oracles all map worker lease identities back to their node ID via `node_id_of`.
- **Child execution environment:** `Env::child(&self)` creates a per-worker `Env` that shares the node's virtual clock offset, pause gate, tracer, and crash hook while owning its own task `JoinSet` and deterministically forked RNG. Calling `worker.stop()` aborts only that worker's background tasks; `node.stop()` stops every worker and the node.
- **Per-owner `Worker` (`crates/baserunna/src/worker.rs`):** Each worker owns its own `Engine`, `OpenTxns`, `Queries`, `Buffers`, `Maintainer`, `pending_notices`, background housekeeping loop (idle DB eviction, clock refresh, open transaction expiry), and HTTP `Router<Arc<Worker>>`. It holds only a `Weak<Node>` to avoid reference cycles.
- **HTTP boundary via `Transport`:** `WorkerTransport` implements `crate::cluster::Transport`. `Node` authenticates the caller, applies rate limits, resolves `(DbRecord, Access)`, overwrites the internal `x-baserunna-worker-context` header (base64-encoded JSON carrying `WorkerPrincipal`, `DbRecord`, `Access`, and optional `org_name`), and forwards the `Request<Body>` to `rec.owner_id`'s worker via `WorkerTransport::call` without buffering the request or response body.
- **Peer forwarding and DB lifecycle:**
  - Inside the worker router, middleware decodes `WorkerContext`, strips `x-baserunna-worker-context` before any peer forward, forwards to the peer node if another node holds the lease or is the rendezvous home, and otherwise opens the DB in the worker's `Engine` and runs the handler.
  - The worker sets internal response headers (`x-baserunna-route`, `x-baserunna-forwarded-to`, `x-baserunna-db-gone`) which the server strips before returning the response to the client. This keeps per-route latency metrics, request logging, deletion repair (`MetaCmd::DeleteDb`), and stale-name re-resolution working on the server without duplicating route tables.
  - `DELETE /v1/dbs/{db}` verifies admin access strongly on the server before forwarding to the worker; the worker marks the manifest deleted and forgets the handle, and the server deletes the metadata record if the request ran locally.
  - `POST /internal/v1/notice` and `POST /internal/v1/events/bind` route from the node server to the matching owner's worker via `WorkerTransport`.
  - `create_db` interrupted-deletion checks and `delete_account` manifest deletion route through the owner's worker via internal worker routes so the server's `Engine` never opens tenant databases.
- **Simulated nodes:** `SimNode` uses `Node` directly, so every simulated node runs owner workers automatically. `Sim::check_oracles` inspects open databases across both the system engine and all workers, and `Sim::stop` checks released leases using `node_id_of`.

## 3. Review Triage (Round 1)

- Correctness #1 (unsynced `StoreClock` on new workers causes event data loss, bulk insert rejection, and blocked lease takeover): **Accepted** — proven by 3 failing tests; fixed by sharing the node's `StoreClock` across in-process workers.
- Correctness #2 (double-wrapped `TimedStore` doubles `/v1/admin/metrics`, `Server-Timing`, and logs): **Accepted** — proven by 2 failing tests; fixed by passing the unwrapped `DynStore` from `Node` to `Worker::start`.
- Correctness #3 (`Node::shutdown` allows in-flight requests to start new workers with unreleased leases): **Accepted** — proven by failing test; fixed by blocking new workers on `stopping`, marking all engines stopping before awaiting, and releasing worker leases concurrently.
- Design #1 (per-worker `Engine` multiplies node memory, cache, concurrency, and clock-sync costs): **Accepted** — verified in code; share node-wide `Memory`, `Cache`, `StoreClock`, `compaction_slots`, and `Queries` across in-process workers while keeping per-worker `Engine`s, lease identities, open DB handles, transactions, buffers, maintainer, and `Env::child`.
- Design #2 (peer forwarding in worker spawns workers on non-home nodes and couples workers to cluster secrets): **Accepted** — verified in code; move peer forwarding to `db_proxy` using `node.lease_holder(&rec.id)` + `node.peer_target`, deleting `Worker::route` and `WORKER_FORWARDED_TO_HEADER`.
- Design Q5 #1 (unused fields in `WorkerPrincipal`): **Accepted** — verified by grep; replace `WorkerPrincipal` with `user_id: String` in `WorkerContext`.
- Design #3 (replace `Weak<Node>` with `WorkerHost` trait and serialize timing/deadline/logging across headers): **Rejected** — adds speculative abstraction and header duplication before the crate split and process split, and replacing `db_exists` with `may_create` breaks first writes to newly created DBs resolved via non-strong reads.
- Design #4 (buffer small writes in `db_proxy` for transparent stale-name re-resolution): **Rejected** — buffering writes undermines request body streaming for a rare delete-and-recreate race; retryable `503` (`outcome_unknown: false`) is safe.

## 4. Review Triage (Round 2)

- Correctness #1 (cold home node executes `BeginTxn` or `PUT` locally without checking storage for an active peer lease -> `404 txn_not_found` and orphan blobs): **Accepted** — verified step-by-step in code; return `x-baserunna-lease-holder` before running handlers when a foreign lease is discovered, forward small cold requests transparently from `db_proxy`, and return retryable `503` before reading large streamed bodies.
- Design #1 (hot paths scan all workers in `db_proxy` and `other_user_txns`): **Accepted** — verified in code; add `O(1)` `worker_if_running` lookup in `db_proxy`, delete `other_user_txns`, and snapshot `self.workers()` in `worker_for_open_db`.
- Design #2 (per-worker `StoreMetrics` wastes ~18 KiB/worker and loses metrics on idle stop): **Accepted** — share `StoreMetrics` in `SharedResources` and delete `Histogram::add_from`, `StoreMetrics::fill_all`, and the `api/account.rs` loops.
- Design #3 (`db_proxy_routes()` duplicates routes without a parity test): **Accepted** — add a server-vs-worker route parity check in `tests/openapi.rs`.
- Design Q5 cleanups (redundant `Node::waits_ended` and `Node::stopped` flags): **Accepted** — delete both redundant flags.

## 5. Review Triage (Round 3)

- Correctness #1 & Design #1 (`allow_redirect` stayed enabled on suspect/dead peers and read routes, blocking immediate `POST` reads after node kill/restart and failing warm-stale-home small writes): **Accepted** — proven by 5 failing tests; gate `allow_redirect` on `holder.is_none()`, `!read_route`, and `has_live_peers`, and delete `cold`.
- Correctness #2 (stale-name re-resolution skipped peer routing and forwarded `DELETE /v1/dbs/{db}` skipped `forget_db_name`): **Accepted** — proven by 2 failing tests; route stale-name re-resolution through the same 2-pass loop in `db_proxy` and forget cached names on forwarded `DELETE /v1/dbs/{db}`.
- Design #3 (`CommitNotice` and `ForwardedBind` omit `owner_id`, causing `O(W)` `worker_for_open_db` scans): **Accepted** — include `owner_id` in both internal payloads and delete `Node::worker_for_open_db`.
- Design Q5 #1 & #5 (stale multi-worker summing in limit tests and duplicate worker JSON POST boilerplate in `node.rs`): **Accepted** — read shared `Memory`/`Queries`/`Cache` directly in limit tests and extract `call_worker_json`.
- Design #2 (move worker housekeeping back into `Node::housekeeping` and add partial empty-worker eviction): **Rejected** — per-worker background jobs are required by this task, and idle worker shutdown is the next dedicated task in `ISOLATION_PLAN.md`.
