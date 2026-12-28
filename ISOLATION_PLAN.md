# Tenant Resource Isolation Plan

Baserunna isolates each tenant in a separate worker process with Linux cgroup
limits. This work meets the tenant resource isolation goal in SPEC §1. Each
tenant is a database owner: the user or organization in the `owner_id` column
of the `databases` table in SPEC §8.

We merge this work as small PRs into `main`. `TODO.md` tracks product bugs,
including single-tenant worker memory bugs. This file tracks only multi-tenant
isolation work. If a PR fixes an item in `TODO.md`, delete that item in the
same PR.

## Current state

The core isolation architecture is live on `main`:

- Each database owner runs in a separate OS worker process by default for
  persistent stores (`BASERUNNA_WORKER_MODE=process`). Workers run in-process
  for `mem:` stores and deterministic simulation.
- Each worker creates a unique lease identity from `<node_id>/<suffix>`.
- Each worker process has a dedicated `Engine`, an in-memory block cache that
  defaults to 64 MiB, and a disk cache directory under
  `<dir>/owners/<owner_id>` that defaults to 1024 MiB.
- On Linux with cgroup v2, each owner worker runs in
  `<root>/tenants/owner-<id>-<suffix>` with `memory.max`, `cpu.max`,
  `cpu.weight`, and `memory.oom.group=1`. The parent `tenants` cgroup sets
  `memory.max` to total node memory minus `BASERUNNA_SERVER_RESERVE_MB`, so the
  kernel kills the largest tenant worker before the server process.
- Idle owner workers release unexpired leases and stop after `db_idle_evict_ms`,
  which defaults to 5 minutes.
- The server process opens only the system database `sys`. Metadata commands
  enforce field length limits, bounded read and write cost, and per-user
  concurrency limits.

## Remaining work

Workstreams are ordered by risk to the node. Each bullet is an independent PR.

### 1. Harden the server process

The server process runs outside the `tenants` cgroup. Any unbounded memory or
socket use in the server process can crash the node for all tenants.

- [ ] **Time out stalled request bodies.** Enforce a read timeout while
      receiving request bodies so a stalled client cannot hold a server socket
      and buffer open indefinitely. Deletes the matching `TODO.md` blocker.
- [ ] **Add listener and Hyper limits in `main.rs`.** Cap concurrent
      connections, Hyper header counts and sizes, and Hyper buffer sizes on the
      TCP listener.
- [ ] **Bound forwarded response buffering in `ForwardDedup` and `api/mod.rs`.**
      Cap total cached bytes in `ForwardDedup` and stop collecting unbounded
      forwarded response bodies into server memory.
- [ ] **Truncate large previews in the web console.** Truncate multi-megabyte
      cell values and transaction results before HTML escaping in the server
      process. Deletes the matching `TODO.md` item.
- [ ] **Restrict `node.engine` to `sys` in tests and the simulator.** Reject any
      access to non-`sys` databases on the server engine so tenant data stays
      inside owner workers.

### 2. Per-owner limit overrides

SPEC §1 requires default limits with administrator overrides per tenant. Today
`CgroupManager` applies only node-wide defaults.

- [ ] **Store per-owner resource limit overrides in `sys`.** Add optional
      overrides for worker memory, CPU, and object-store request rate per owner,
      with admin API routes to read and update them.
- [ ] **Apply overrides at spawn and live on running workers.** Pass the
      owner's effective limits at worker spawn, and update running worker
      cgroups through `OwnerCgroup::apply_limits` immediately after an override
      changes.

### 3. Per-owner object store request rate limits

Block caches and disk caches are already isolated per owner process. Object
store request rate is the last unisolated tenant resource.

- [ ] **Rate-limit object store requests per worker.** Wrap each worker's
      `ObjectStore` with a per-owner rate limiter using a configurable default
      and per-owner overrides from `sys`. Return a retryable HTTP 429 or 503
      error if a tenant exceeds its store request budget.

### 4. Linux cgroup isolation harness and default tuning

SPEC §1 requires a harness outside the simulator to verify kernel resource
limits.

- [ ] **Merge and adapt the isolation harness from branch `iso/m0-harness`.**
      Run attacker-versus-victim workloads against Linux cgroup v2 limits. A
      workload passes if it meets all five conditions:
  - The node continues to run.
  - All victim requests succeed.
  - Victim p99 latency is at most the larger of `2 * baseline` and
    `baseline + 50 ms`.
  - The server returns an HTTP error for requests that exceed a limit.
  - A small version of the workload succeeds.
- [ ] **Verify OOM ordering and tune default limits.** Test memory exhaustion
      across multiple workers to confirm the kernel stops the largest tenant
      first without affecting the server. Set final default limits from harness
      measurements. Add a lightweight cgroup `memory.current` HTTP 503 check
      only if harness runs show abrupt OOM kills harm legitimate workloads.

## Rules for each PR

- Make each PR independent so we can merge it into `main` on its own.
- Every PR must pass the simulator.
- Keep operation algorithms unchanged unless the PR updates that algorithm.
- Run this plan without a fixed deadline.

## Decisions

### 2026-12-28

- **Single binary with `sys` in the server process.** Keep a single `baserunna`
  binary and keep `sys` in the server process. `node.engine` already opens only
  `sys`, and metadata commands are bounded. Splitting `baserunna` into
  `baserunna-server` and `baserunna-worker` binaries and adding an IPC hop to
  every auth and routing lookup costs too much for a compile-time lint that a
  small test guard covers.
- **Keep `engine/memory.rs` instead of a counting global allocator.**
  `engine/memory.rs` triggers idle database unloading inside workers, returns
  clean HTTP 413 and 503 errors before cgroup OOM kills, and protects macOS,
  non-cgroup Linux hosts, and the simulator. A counting global allocator adds
  atomic contention on every allocation and misses page cache. If a soft
  pre-OOM check is needed later, read cgroup `memory.current`.
- **Track single-tenant worker memory bugs only in `TODO.md`.** Per-operation
  worker memory bugs affect only the owning tenant's worker under cgroups: bulk
  insert row and partition limits, block-by-block part merges, event
  maintenance concurrency, granule string memory estimates, chunked blob
  `check`, and transaction result byte limits. Tracking them only in `TODO.md`
  keeps this plan focused on multi-tenant node isolation.

### 2026-11-25

- **Default limits with per-owner overrides.** Administrators can set higher
  limits for paying customers than for free customers.
- **Worker processes only.** We cannot compile workers to WebAssembly. In the
  contest, the WebAssembly sandbox ran event queries 1.4 to 9.0 times slower.
- **Linux-only enforcement.** Enforcement requires a delegated cgroup v2
  subtree. Developers can run Baserunna on macOS without enforcement.
- **Shared organization limits.** Users inside an organization share its
  limits. We do not enforce per-user fairness inside an organization yet. If a
  user reaches the limit, other users in that organization get retryable HTTP
  503 errors.
- **Per-owner limits.** Each organization is a separate owner. A user can
  create up to 100 organizations. Deployments either run a single organization
  or bill for each organization, so this limit is acceptable.
- **Node-local workers.** Each node runs its own workers. Peers see only nodes.
  Cluster membership, routing, and placement do not change.
- **Limits without guarantees.** Tenants get resource limits, not resource
  guarantees. Guarantees require a capacity-aware placement scheduler.
  Baserunna does not have a placement scheduler.
- **Resource isolation only.** This goal isolates compute and storage
  resources, not data access. All workers share the same object store
  credentials. We use the title "Tenant resource isolation" to show this scope.
