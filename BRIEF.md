# Brief: Time Out Stalled Request Bodies

## 1. Decision

- **Problem:** A client that stops sending a request body holds a server TCP
  socket, a worker `WorkerGuard`, and any partial request buffer open
  indefinitely. Today `DeadlinePausingBody` pauses the 10 s request deadline
  whenever `poll_frame` waits for client bytes, with no limit on how long that
  pause lasts. In tests, a body stalled for 10 minutes stayed open and kept its
  heap buffer allocated both through the router and over TCP.
- **Necessity:** If we do nothing, any tenant can exhaust server sockets, pin
  idle owner workers forever, or exhaust server-process memory outside the
  `tenants` cgroup. This is the highest-priority open item in
  `ISOLATION_PLAN.md` and a `TODO.md` blocker.
- **Request:** The request targets the real problem. The server process sits
  outside tenant cgroups, so it must bound how long it waits for client request
  bodies.
- **Precedent:** Nginx (`client_body_timeout`), Envoy (`stream_idle_timeout`),
  and Apache (`mod_reqtimeout`, idle timeout plus minimum transfer rate) drop
  stalled or slow-drip bodies with HTTP `408 Request Timeout` and
  `Connection: close` while allowing arbitrarily large streaming uploads that
  make steady progress.
- **Cost:**
  - New concepts: one standard HTTP error code, `408 request_timeout`
    (`retryable: true`, not applied).
  - New options: none. Use fixed defaults (30 s waiting budget, refilled at
    4 KiB/s up to 30 s).
  - New failure modes: clients on connections slower than 4 KiB/s or paused for
    more than 30 s mid-body receive `408 request_timeout` instead of waiting
    forever.
  - Weaker guarantees: none. Timed-out bodies are never applied.
  - Code to maintain: ~80 to 100 lines across `api/body.rs`, `api/mod.rs`,
    `error.rs`, `baserunna-api`, `baserunna-client`, and `openapi.rs`.
- **Size:** ~100 lines of production code plus tests and doc updates.
- **Verdict:** **Build it.** It closes a server-process denial-of-service vector
  with a small, standard change.

## 2. Design

Planned work read: `ISOLATION_PLAN.md` (workstreams 1 to 4).

### Candidates considered

1. **Do nothing:** Rejected. Leaves a server-process DoS open.
2. **Delete `DeadlinePausingBody` and apply the 10 s `commit_timeout_ms` to body
   reads:** Rejected. SPEC §1 supports GiB-scale blob uploads, which legitimately
   take minutes over normal links. It would also report client stalls as `503
   unavailable` with `outcome: "unknown"`, polluting 5xx alerts and preventing
   safe retries of keyless writes.
3. **Rely on TCP socket timeouts or an external reverse proxy:** Rejected.
   Self-hosted nodes accept direct TCP traffic. Raw socket timeouts cannot
   distinguish stalled bodies from idle keep-alive sockets or 60 s queries,
   cannot return JSON `408` responses, and do not stop 1-byte-per-second
   slow-drip attacks.
4. **Waiting-budget timeout in `DeadlinePausingBody` returning `408
   request_timeout` (chosen):**
   - Keep a per-request waiting `budget: Duration`, initialized to 30 s.
   - Only while `poll_frame` returns `Poll::Pending` (waiting for client bytes),
     pause the server `Deadline` and arm a sleep timer for the remaining
     `budget`. Server-side work such as flushing a blob chunk to S3 does not
     consume the client's body budget.
   - When a frame arrives, resume `Deadline`, subtract elapsed wait time from
     `budget`, and refill `budget` by `frame_bytes / 4 KiB/s`, clamped to 30 s.
   - If the timer fires, set a shared `timed_out` flag, resume `Deadline`, and
     return an error from `poll_frame`.
   - `run_with_deadline` checks `timed_out` after the handler unwinds and
     returns `Error::RequestTimeout` (`408 request_timeout`, `retryable: true`,
     not applied). Existing `close_if_body_unread` middleware adds
     `Connection: close` because the body was not fully consumed.
   - Works identically across in-process mode, process mode (Unix-socket
     streaming aborts the child request without marking the worker dead), peer
     forwarding, console routes, and raw TCP connections.
   - Preserves large GiB blob uploads (any link faster than 4 KiB/s keeps a full
     30 s cushion), passes the existing 20 s mid-body pause test, and catches
     both stalled bodies and 1-byte slow-drip attacks in ~30 s.

## 3. Review Triage

- **Round 1 — Stalled or dropped forwarded streaming body marks healthy peer suspect (Design Finding 1 & Correctness Bug 1, significant):** Accepted. Moved `RequestBodyError` (`TimedOut` / `ReadFailed`) onto `DeadlineState`, deleted the redundant `Arc<AtomicBool>` and constant fields from `TimedRequestBody`, checked `deadline.body_error()` before `mark_suspect` in `db_proxy` and `worker_pool.call`, and added a two-node regression test.
