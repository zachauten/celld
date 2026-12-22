# AGENTS.md

Guidance for coding agents working in this repository.

## Project Overview

`celld` is a self-hosted, distributed Durable Objects and Cloudflare Workers runtime written in Rust and embedding V8 (`rusty_v8`). Nodes share an object-storage bucket (S3-compatible/R2/Tigris, GCS, or Azure Blob Storage) for deployments, conditional-write ownership records, and SQLite LTX replication—with no external consensus service or serving control plane.

In addition to upstream Workers/DO/KV/Queues/D1/R2/Workflows/Cron/Assets/Containers support, this repository includes native UDP (`cloudflare:sockets`, inbound `connect()`, `node:dgram`), SIP 2.0 (RFC 3261) over UDP/TCP (`celld:sip`, `sip()` handler), a deterministic simulation testing (DST) suite under `crates/celld/sim/`, and a Fly.io fleet test harness under `deploy/fly/`.

## Workspace Layout

- `crates/logic/` (`celld-logic`): **Pure, zero-dependency decision core.** Owns all coordination state (`State`), lifecycle/ownership/durability/output-gate/rebalance/pressure/alarm state machines, and sans-IO SIP protocol framing and transactions (`crates/logic/sip.rs`).
- `crates/celld/` (`celld`): **Effect executor, V8 host, network/storage adapters, and CLI binary.**
  - `actor.rs`, `actor/`: Single serial lifecycle actor driving `celld_logic::on_event` and executing returned `Effect`s.
  - `asyncrt.rs` & `tokio_select.rs`: Production execution facade (tasks, clocks, timers, RNG, filesystem, `select!` / `select_biased!`).
  - `runtime.rs`, `cell_host.rs`, `generation.rs`, `pool.rs`: V8 runtime materialization and isolate pool management.
  - `js.rs`, `js/`: `rusty_v8` engine, host ops (SQLite storage, R2, TCP/UDP, WebSockets, crypto, HTMLRewriter, containers), and embedded JS/Node/Web/SIP builtins (`js/*.js`, `js/modules.rs`).
  - `storage.rs`, `ltx_repl.rs`, `ltx_replication.rs`, `node_log.rs`, `ownership_store.rs`, `bucket.rs`, `wake.rs`: Per-cell SQLite storage, LTX replication, peer-replicated node log, conditional-write bucket ownership, and alarm wake entries.
  - `sip.rs`: SIP 2.0 UDP/TCP transport adapter and `rsip` codec backed by `celld_logic::sip`.
  - `main.rs`, `main/`: HTTP/peer-tunnel/WebSocket servers and CLI argument parsing (`main/cli.rs`), plus subcommand modules (`dev.rs`, `deploy.rs`, `cell_cli.rs`, `d1_cli.rs`, `kv_cli.rs`, `queue_cli.rs`, `r2_cli.rs`, `peer_probe.rs`).
  - `sim/`: Deterministic simulation backend (`sim/asyncrt.rs`), split-phase fault-injecting `SimStore`, `SimCellHost`, discrete-event `Simulation` driver (`sim/world.rs`), invariant oracles (`sim/oracle.rs`), and DST tests (`sim/tests/`).
- `crates/ltx/` (`celld-ltx`): Vendored/owned in-process SQLite WAL-to-LTX replication library (L0 capture, L1 compaction, restore, bundling, fault-in paged SQLite VFS).
- `docs/`: Architecture, guarantees (`docs/guarantees.md`), testing (`docs/testing.md`), compatibility, and per-service docs (including `docs/services/sip.md`).
- `packages/sip/`: JavaScript library of `Call`, `Registrar` and `Trunk` Durable Objects on `celld:sip` and `celld:media`, with `node --test` unit tests that run in plain Node (`test/`) and end-to-end tests against `celld dev` (`e2e/`). Documented in `docs/services/sip.md`.
- `examples/`: Deployable Wrangler examples and the SIP benchmark suite (`examples/sip-load-test/`).
- `deploy/fly/`: Fly.io 3-node fleet + 6PN test runner provisioning and live fleet test suite (`deploy/fly/suite/fleet_suite.ts`).

## Build, Lint, and Test Commands

Workspace MSRV is Rust `1.94.1` (release builds and `Dockerfile` use `1.98.1`).

```sh
# Standard workspace tests (matches Dockerfile test stage)
cargo test --locked

# Clippy with boundary lints enforced as errors (matches Dockerfile test stage)
cargo clippy --all-targets --locked -- -D warnings

# Deterministic Simulation Testing (DST) suite (activates crates/celld/sim/)
RUSTFLAGS="--cfg celld_internal_tests" cargo test -p celld --lib

# Fast optimized build for local iteration / profiling (thin LTO, incremental, line tables)
cargo build --profile lab --locked -p celld

# Shipped release build (fat LTO, opt-level="s", panic="abort", stripped)
cargo build --release --locked -p celld
```

### Important Testing Gotchas

- **`crates/logic/Cargo.toml` and `crates/ltx/Cargo.toml` set `[lib] test = false`.** `cargo test` only runs integration tests in `crates/logic/tests/` and `crates/ltx/tests/` (plus doc-tests). Inline `#[cfg(test)]` modules inside `crates/logic/*.rs` or `crates/ltx/src/*.rs` are **not** executed by `cargo test`. Place new tests for those crates in `crates/logic/tests/` or `crates/ltx/tests/`.
- **`celld_internal_tests` swaps the runtime facade:** When compiled with `RUSTFLAGS="--cfg celld_internal_tests"`, `crates/celld/build.rs` and `crates/celld/lib.rs` replace `asyncrt.rs` with `crates/celld/sim/asyncrt.rs` (virtual clocks, deterministic PRNG, virtual timers) and compile the `sim` modules and `simulation_reproduction` tests. Never enable `celld_internal_tests` in production/release builds.
- **External tools for specific workflows:**
  - `celld deploy` and `celld dev` require `esbuild` on `PATH` for Worker bundles (not for asset-only projects).
  - `celld-ltx` fault-injection tests use the `sqlite3` CLI when present.
  - `examples/sip-load-test/benchmark.ts` uses `deno` and `sipp`.
  - `deploy/fly/` uses `fly` (`flyctl`), `jq`, and `deno`.

## Non-Negotiable Architectural Rules

### 1. Pure Decision Core vs. Effect Executor

- `crates/logic` must stay **100% pure**: no crate dependencies, no async, no I/O, no wall/monotonic clocks, no randomness, no locks. Pass timestamps (`now_ms`, `now_mono_ms`) and nondeterministic inputs in as event/function arguments.
- `celld_logic::on_event(&mut state, event) -> Vec<Effect>` is the **only** way coordination `State` advances. Never mutate `State` from adapters or duplicate lifecycle/admission/fencing policy in `crates/celld`.
- `crates/celld/actor.rs` owns the single serial actor that calls `on_event`. Adapter futures must never borrow core state; they report completion back via versioned mailbox events carrying the originating `OpId`.
- Call `state.validate()` in `celld-logic` tests after transitions to enforce internal state invariants.

### 2. Execution Boundary & Clippy Enforcement (`clippy.toml`)

`crates/celld/lib.rs` enables `#![warn(clippy::disallowed_methods, clippy::disallowed_types)]`, and both `crates/celld/Cargo.toml` and `crates/ltx/Cargo.toml` set `disallowed_macros = "forbid"`.

Inside the execution boundary:
- **Tasks & timers:** Use `celld::asyncrt::{spawn, blocking, sleep, sleep_until, timeout, timeout_at, interval, interval_at}` instead of `tokio::spawn`, `tokio::task::spawn_blocking`, or `tokio::time::*`.
- **Clocks, RNG, PID:** Use `celld::asyncrt::{wall_ms, mono_ms, rng, process_tag}` instead of `SystemTime::now`, `Instant::now`, `rand::random`, `OsRng`, or `std::process::id`.
- **Filesystem:** Use the injected `celld::asyncrt::fs()` (`celld_ltx::FileSystem`) instead of `std::fs::*`, `std::path::Path::*` metadata/existence calls, or `tokio::fs::*`.
- **Select macro (forbidden crate-wide):** Never call `tokio::select!`. Use `celld::asyncrt::select!` for fair polling, or `celld::asyncrt::select_biased!` with a non-empty literal reason string when source-order priority is required.
- **Stdout macros (forbidden crate-wide):** Never call `println!` or `print!`. Use `celld::cli_output::Output` for stdout data and `celld::note!` for human-readable stderr messages.

Only modules explicitly outside the execution domain (e.g., `main.rs`, `asyncrt.rs`, `js.rs`, `runtime.rs`, `storage.rs`, CLI tools) may carry `#![allow(clippy::disallowed_methods)]` with a comment explaining why.

### 3. Durability, Fencing, and Lifecycle Semantics

- **Two core guarantees:** (1) Single writer per cell epoch via conditional bucket CAS on `cells/<cell>/own.json`; (2) RPO=0—never acknowledge a write (or alarm set before a response boundary) until the output gate has a durability proof (fleet follower disk ack or bucket LTX upload + ownership verification).
- **Lifecycle terminology:** `celld` uses "evict" for removing a cell from memory while retaining ownership (`Resident` → `Dormant`, which is *hibernated* if hibernatable WebSockets survive). "Shedding" releases ownership (`Inactive`).
- **Reserved bucket prefixes:** `probe/`, `cells/`, `nodes/`, `node-cells/`, `fleet/`, `deploy/`, `deploy-blobs/`, `log/`, `wake/`, `telemetry/`. Do not reuse or break existing object layouts without preserving compatibility.
- **Stable status/wire contracts:**
  - `phase_name()` strings in `crates/logic/lib.rs` are published by `/state` and `celld diagnose`; keep them stable.
  - `crates/celld/protocol.rs` defines the durable bucket deployment contract (`Manifest`, `DeployPointer`).
  - LTX format changes require reader-first rollout across a fleet (see `crates/ltx/README.md`).

### 4. V8 Isolate & JS Runtime Conventions (`crates/celld/js.rs`, `js/`)

- Isolates are shared across worker threads via `v8::Locker`. **Never store per-isolate or per-cell state in `thread_local!`** (for example, `ModuleRegistry` in `js/modules.rs` and `storage::Cells` in `storage.rs` belong to the isolate, not the OS thread).
- Keep `asyncrt::spawn_count()` / `attribute_spawns()` attribution intact when invoking JS callbacks so async ops are owned by the right `IoContext` rather than leaking onto the currently running turn.
- Built-in JS modules (`crates/celld/js/*.js`) are embedded via `static_source!` in `crates/celld/js/modules.rs` and compiled lazily on first access.

### 5. CLI, Environment Variables, and Dependencies

- **CLI output (`crates/celld/cli_output.rs`):** Data subcommands (`cell`, `d1`, `kv`, `queue`, `r2`, `diagnose`) must keep stdout strictly machine-parseable and send all warnings/progress/summaries to stderr (`note!`). Implement `Record` (and `Resumable` for bounded listings) so text and `--json` formats cannot diverge.
- **Strict env var parsing (`crates/celld/env_vars.rs`):** Parse all `CELLD_*` env vars through `env_vars` helpers and register every new variable in `env_vars::validate()` so malformed values fail at startup. When removing a `CELLD_*` variable, add it to `REMOVED` with its replacement message and accurate `empty_was_inert`.
- **Workspace dependencies (`Cargo.toml`):** Declare every direct dependency in root `[workspace.dependencies]` so crates never drift onto duplicate versions. Preserve intentional exact/security pins (`fastwebsockets = "=0.8.1"`, `sqlite-vec = "=0.1.9"`, `urlpattern = "=0.4.2"`, `rustls`, `rustls-webpki`, `webpki-roots`, `h2` floor, `parquet` without `arrow`). Do not pin `tokio` tightly, and if updating `tokio`, re-verify the internal macro re-exports in `crates/celld/tokio_select.rs`.
