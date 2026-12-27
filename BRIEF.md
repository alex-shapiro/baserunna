# Brief: Centralize Server Configuration

## Problem

Configuration structs, default values, and environment variable parsing are scattered across six files in `crates/baserunna`: `main.rs`, `node.rs`, `worker.rs`, `worker_process.rs`, `cgroup.rs`, and `limits.rs`.

Today, a developer who wants to inspect or change a setting must read all six files and cross-check duplicated defaults:

- `main.rs` repeats numeric defaults from `NodeConfig::default()`, `EngineConfig::default()`, `LimitConfig::default()`, `CgroupConfig::default()`, and `CgroupLimits::default()` inside a 100-line `config()` function.
- `main.rs` splits environment parsing between `config()` and `run()`, and opens `DiskCache` on disk during config parsing. Because parsing mixes global environment reads with filesystem I/O, environment parsing has no unit tests.
- `worker_process.rs` hardcodes a fail-open denylist of seven secret `BASERUNNA_*` environment variable names.
- Several environment variable and field names are inconsistent (`BASERUNNA_LISTEN` vs `NodeConfig.addr`, `BASERUNNA_ADVERTISE`, `BASERUNNA_NODE_ID`, `BASERUNNA_WORKERS`, `BASERUNNA_SIGNUP`, `BASERUNNA_LOG`).

## Necessity

If we do nothing, defaults can drift silently between `Default` implementations and `main.rs`, new secret variables can leak to child workers, and future isolation work will keep adding configuration fields to scattered modules.

## Request

The request targets the real problem. The issue is structural scattering, duplicated defaults, and inconsistent config names across `crates/baserunna`.

## Precedent

Standard Rust services collect service configuration structs, their defaults, and pure environment parsing in a single `config` module (`src/config.rs`), keeping lower-layer library configs (`baserunna-storage`'s `EngineConfig`) in their own crate.

## Candidates Considered

1. **Centralize service config types and pure env parsing in `crates/baserunna/src/config.rs` (chosen).** Place `ServerConfig` at the top followed by `NodeConfig`, `WorkerConfig`, `WorkerMode`, `ProcessWorkerConfig`, `CgroupConfig`, `CgroupLimits`, `LimitConfig`, leaf structs, constants, and parsing helpers at the bottom. Keep `Rate` in `limits.rs` next to `Limiter`, keep `EngineConfig` in `baserunna-storage`, and strip all `BASERUNNA_*` env vars except `BASERUNNA_LOG_LEVEL` and `BASERUNNA_LOG_FORMAT` in `worker_process.rs`.
2. **Keep config structs in their current modules and fix only `main.rs` and `worker_process.rs`.** Avoids touching `config.rs` during a future crate split, but leaves config definitions scattered across five modules.
3. **Create a new `baserunna-config` workspace crate and move `EngineConfig` out of `baserunna-storage`.** Adds a workspace crate and breaks the storage dependency boundary.

## Cost

- **New concepts for users:** None. Six environment variables are renamed cleanly (`BASERUNNA_ADDR`, `BASERUNNA_PEER_URL`, `BASERUNNA_NODE_NAME`, `BASERUNNA_WORKER_MODE`, `BASERUNNA_SIGNUP_POLICY`, `BASERUNNA_LOG_LEVEL`) and updated across code, scripts, `Dockerfile`, `SPEC.md`, and `DEPLOYING.md`.
- **New options:** None.
- **New failure modes:** None.
- **Weaker guarantees:** None. Child worker env stripping becomes fail-closed.
- **Code to maintain:** One central config file ordered top-down with zero duplicated defaults and unit tests for env parsing and secret stripping.

## Size

Estimated diff: roughly +500 / -450 lines across ~20 files in `crates/baserunna`, plus doc and script updates for the six renamed environment variables.

## Verdict

**Build it.**

## Review Triage (Round 1)

- **Finding 1 (Monolithic `config.rs` collides with Milestone 3 crate split):** Rejected after checking with the user; we will keep centralized `config.rs` now and split worker config later if we split out a worker crate. Accepted moving `Rate` back to `limits.rs`.
- **Finding 2 (`REDACTED_WORKER_ENV` fails open):** Accepted; replaced the 7-item denylist with a fail-closed `BASERUNNA_*` prefix filter (preserving `BASERUNNA_LOG_LEVEL` and `BASERUNNA_LOG_FORMAT`) and added a unit test.
- **Finding 3 (Unused `EngineConfig` re-export and binary-only startup types in `config.rs`):** Partially accepted; deleted the unused `EngineConfig` re-export, kept `ServerConfig` at the top of `config.rs` per the user's request to centralize the main config object and all env parsing in one place.
