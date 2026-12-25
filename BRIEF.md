# Return stored JSON as text

## Feature Questions

- **Problem:** A tenant can exhaust node memory with a single read request. After PR #33, a tenant can insert a 15 MiB JSON row using 45 MiB of heap, then read that row back and consume 2,498 MiB against a 768 MiB node budget. Reading 14 MiB of stream records consumes 1,194 MiB. The server expands stored compact JSON text into `serde_json::Value` trees before serializing each response.
- **Necessity:** One read request can stop a shared node today. PR #33 made this worse in practice because planting a 15 MiB JSON payload now succeeds cheaply on the write path. `TODO.md` lists this as a blocker, and `ISOLATION_PLAN.md` milestone 1 lists it as the next PR.
- **Request:** Copy stored JSON text directly into HTTP responses for table rows, row change feeds, and stream records instead of parsing stored JSON into `serde_json::Value` trees.
- **Precedent:** PostgreSQL's `json` column type validates input text, stores the text verbatim, and copies that text directly into query responses without parsing or rewriting it.
- **Cost:**
  - **New concepts:** None for HTTP clients.
  - **New options:** None.
  - **New failure modes:** None if duplicate keys are kept. If duplicate keys are rejected on write, JSON objects with repeated keys return `400 invalid_argument`.
  - **Weaker guarantees:** Responses preserve client key order instead of sorting object keys alphabetically. If duplicate keys are kept, responses also preserve duplicate keys from the original write while filters that parse JSON see the last value for a key.
  - **Code to maintain:** Roughly 80 to 120 net lines of production code if duplicate keys are kept, or 120 to 180 net lines if writes reject duplicate keys.
- **Size:** About 80 to 120 net lines of production code. `baserunna-api` already parameterizes `RowResult<R>`, `RowsResult<R>`, `RecordsResult<J>`, and `StreamRecord<J>`. The main work is serializing table rows directly into `Box<RawValue>`, wrapping stored JSON stream records as `RawValue`, and returning typed response structs from `api/data.rs` and `api/streams.rs` instead of `serde_json::Value`.
- **Verdict:** Build it, rejecting duplicate JSON object keys on write.

## Product Choice: Duplicate JSON Object Keys

**Decision:** Reject duplicate JSON object keys on write with `400 invalid_argument`.

We reject duplicate keys in a single streaming pass inside `baserunna-util::json::compact` using a shared key arena (`Vec<u8>`) and a compact open-addressed `Vec<u32>` offset table with keyed SipHash (`RandomState`). That keeps extra memory under 1 KiB for arrays of small objects and about 2× input size (~30 MiB) for a hostile 15 MiB flat object with 2M unique keys, while removing `reject_reserved_key` and the `serde-transcode` dependency.

## Design Choice

Candidates considered:

1. **Copy stored `Box<RawValue>` directly into responses + streaming duplicate-key `compact()` (Chosen).**
   - `JsonDoc` stores `Box<RawValue>` instead of `String`, and `table::row_to_raw_json` serializes rows through `serde_json::value::to_raw_value` without building a `serde_json::Value` tree.
   - `stream::record` wraps stored JSON `Bytes` as `Box<RawValue>` in `api::StreamRecord<Box<RawValue>>`. `api::RecordPage<J = Json>` becomes generic like `RecordsResult<J = Json>`, and `OpResult` uses `Box<RawValue>` for `GetRow`, `QueryRows`, and `ReadStream`.
   - `api/data.rs` and `api/streams.rs` return typed response structs directly to `axum::Json` (and serialize NDJSON/SSE directly) instead of building `serde_json::Value` maps.
   - `baserunna-util::json::compact` replaces `serde-transcode` and `reject_reserved_key` with a streaming `serde::de::Visitor` that rejects duplicate keys and `$serde_json::private::RawValue` in one pass.
2. **Do less (limit read response sizes instead of avoiding value trees).**
   - Rejected: a 512 KiB JSON row still expands to ~100 MiB as a tree, and valid 15 MiB JSON rows written after PR #33 would become unreadable.
3. **Concatenate raw HTTP JSON bytes manually instead of using `Box<RawValue>`.**
   - Rejected: `baserunna-api` already parameterizes `RowResult<R>`, `RowsResult<R>`, `RecordsResult<J>`, and `StreamRecord<J>`. Using `Box<RawValue>` reuses `serde` and `axum::Json` with less code and no manual JSON escaping.

Reasoning settles the choice without a contest.

## Planned Work

- `ISOLATION_PLAN.md` (Milestone 1 follow-ups: bulk insert row and partition limits, block-by-block part merges, event maintenance concurrency, transaction result byte limits; Milestones 3–5: per-tenant workers and Linux cgroup limits).
- `TODO.md` (Related blockers: comparing large JSON documents in filters without a tree, charging request parsing and bulk insert memory to `MemoryGate`, and preserving explicit `null` in columns with defaults).

## Review Triage (Round 1)

- D1 (Web console reads still parse stored JSON into `serde_json::Value` trees): Accepted. Verified in `console/mod.rs:185`, `console/db.rs:566-598`, and `console/streams.rs:148`; a 15 MiB JSON row expands to ~5 GiB on `table_page` outside future tenant cgroups.
- D2 (Replace hand-rolled `KeySet` and byte arena in `baserunna-util/src/json.rs` with 8-slot inline array + `HashSet<Cow<'de, str>>`): Accepted. Deletes ~75 lines of custom hash table and arena code while keeping memory bounded.
- D3 (`JsonDoc::try_from(Json)` re-parses via `compact(&value.to_string())` on every JSON event row): Accepted. Verified `events/mod.rs:300` -> `events/schema.rs:436` calls `JsonDoc::try_from` on every JSON event row; check `RESERVED_KEY` on `&Json` and use `to_raw_value` directly.
- Out-of-scope (Table queries and row change feeds have no response byte limit): Rejected as out of scope for this branch; recorded in `TODO.md` under Untriaged.

## Review Triage (Round 2)

- R2-1 (D2-1 / C2-1a: `console/streams.rs::append` parses JSON records into `Json`, dropping duplicate keys and reordering keys): Accepted. Verified in `console/streams.rs:241`; forward raw `Box<RawValue>` like `run_txn`.
- R2-2 (C2-1b: table `json` column `default` in `NewColumn` / `Column` accepts duplicate keys): Rejected. Fix is out of proportion: `NewColumn` and `Column` are public `PartialEq + Eq` types in `baserunna-api`, and schema DDL is small control-plane JSON like queries and filters.
- R2-3 (Design Q5 #1: delete `cell` in `console/db.rs` by using `Option<Box<RawValue>>` for local `Column.default`): Accepted. Deletes ~15 lines of duplicate cell rendering.
- R2-4 (Design Q5 #2: derive `Deserialize` with `#[serde(borrow)]` on `KeyStr` in `json.rs`): Accepted. Deletes ~20 lines of boilerplate if verified to borrow unescaped keys.
- Out-of-scope (Web console HTML escaping and repeated page copies on 15.5 MiB rows of `&`/`"` reach 480–713 MiB): Rejected as out of scope (pre-existing for string columns too; truncating HTML previews is a UI change); recorded in `TODO.md` under Untriaged.


