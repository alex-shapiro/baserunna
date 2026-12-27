# Brief: Centralize Server Configuration

## Problem

Configuration structs, default values, and environment variable parsing are scattered across six files in `crates/baserunna`: `main.rs`, `node.rs`, `worker.rs`, `worker_process.rs`, `cgroup.rs`, and `limits.rs`.

Today, a developer who wants to inspect or change a setting must read all six files and cross-check duplicated defaults:

- `main.rs` repeats numeric defaults from `NodeConfig::default()`, `EngineConfig::default()`, `LimitConfig::default()`, `CgroupConfig::default()`, and `CgroupLimits::default()` inside a 100-line `config()` function.
- `main.rs` splits environment parsing between `config()` and `run()`, and opens `DiskCache` on disk during config parsing. Because parsing mixes global environment reads with filesystem I/O, environment parsing has no unit tests.
- `worker_process.rs` hardcodes a second copy of seven secret `BASERUNNA_*` environment variable names in `REDACTED_WORKER_ENV`.

## Necessity

If we do nothing, defaults can drift silently between `Default` implementations and `main.rs`, new secret variables can miss redaction in child workers, and future isolation work (idle worker eviction, memory budgets, cgroup policies) will keep adding configuration fields to scattered modules.

## Request

The request targets the real problem. The issue is structural scattering inside `crates/baserunna`, not missing options or new runtime features.

## Precedent

Standard Rust services collect service configuration structs, their defaults, and pure environment parsing in a single `config` module (`src/config.rs`), keeping lower-layer library configs (`baserunna-storage`'s `EngineConfig`) in their own crate and re-exporting them from the service config module.

## Candidates Considered

1. **Centralize service config types and pure env parsing in `crates/baserunna/src/config.rs` (chosen).** Move `NodeConfig`, `WorkerConfig`, `WorkerMode`, `ProcessWorkerConfig`, `CgroupConfig`, `CgroupLimits`, `LimitConfig`, and `Rate` into `crates/baserunna/src/config.rs`, add `ServerConfig` (with `ShutdownConfig`, `DiskCacheConfig`, `GoogleOidcConfig`, `MailWebhookConfig`), define `REDACTED_WORKER_ENV` alongside the env var constants, and re-export `EngineConfig` from `baserunna_storage`. Keep `EngineConfig`, `TxnLimits`, `events::exec::Limits`, and `events::bulk::BufferConfig` in `baserunna-storage` because that crate cannot depend on `baserunna` and `EngineConfig` already lives in its own dedicated file (`crates/baserunna-storage/src/engine/config.rs`). Update callers to import from `baserunna::config` with no compatibility re-exports.
2. **Keep config structs in their current modules and add `config.rs` only for env parsing.** Leaves config definitions scattered across five modules and fails to solve the core problem.
3. **Create a new `baserunna-config` workspace crate and move `EngineConfig` out of `baserunna-storage`.** Adds a workspace crate and breaks the dependency boundary because `EngineConfig` references storage-internal types (`Compression`, `LocalTier`, `BLOCK_ROWS_MAX`, `MAX_BLOCK_RAW`).

Candidate 1 solves the problem cleanly without adding crates, new user concepts, or compatibility layers.

## Cost

- **New concepts for users:** None. All `BASERUNNA_*` environment variable names, defaults, and error messages stay unchanged.
- **New options:** None.
- **New failure modes:** None. Separating `DiskCache::open` from config parsing preserves the exact startup error when the cache directory cannot open.
- **Weaker guarantees:** None.
- **Code to maintain:** Net reduction in duplicated defaults and env var literals; pure `ServerConfig::from_env` becomes directly unit-testable.

## Size

Estimated diff: roughly +500 / -450 lines across ~20 files in `crates/baserunna` (mostly moving existing struct definitions into `config.rs`, simplifying `main.rs`, updating import paths, and adding unit tests for `ServerConfig::from_env`).

## Verdict

**Build it.** Centralizing all `baserunna` config types, defaults, and pure environment parsing in `crates/baserunna/src/config.rs` removes duplication, makes env parsing testable, and creates one clear home for future isolation settings.
