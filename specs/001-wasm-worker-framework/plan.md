# Implementation Plan: Standalone WASM & Low-Latency Worker Framework (Waves 1–150)

## Technical Context
- **Language/Version**: Zig 0.16.0 (`build.zig.zon`), Browser ESM JavaScript + TypeScript declarations (`web/`)
- **Primary Dependencies**: Zig `std`, `libyaml` 0.2.7 (compiled from C sources into both native and `wasm32` targets); zero npm runtime dependencies
- **Targets**: Native (`linux`, `macos`) with ThreadSanitizer + `wasm32-wasi` reactor (`dagobert.wasm`)

## Constitution Check
- **I. Validate Before Running**: Passed — `Engine.validate`, `Scheduler`, and `dagobert_validate` validate YAML, DAG, capabilities, and every node's `with` options prior to execution.
- **II. Small Core, Pluggable Nodes**: Passed — `src/dag.zig` imports nothing in project; `Scheduler.zig` knows no vendor or node specifics; all nodes implement `Executor`.
- **III. Predictable Execution**: Passed — single-owner state machine enforces dependency order, bounded concurrency, downstream-only failure skipping, and cancellation propagation.
- **IV. Tests Without the Network**: Passed — all Zig tests run offline under ThreadSanitizer (`use_llvm = true`, `sanitize_thread = true`).
- **V. Observable and Safe**: Passed — start, outcome, duration, and LLM model/token usage are logged and serialized; secrets come from environment; untrusted node outputs are never shell-interpolated.

## Wave Breakdown (Waves 1–150)
- **Waves 1–15**: Build & TSan macOS runtime fix, legacy Go removal, `src/root.zig` library module separation.
- **Waves 16–40**: `Executor.Usage` metadata, sans-I/O `src/Scheduler.zig`, checkpoint/resume engine support, `src/Engine.zig` refactor & TSan suite.
- **Waves 41–75**: Portable in-WASM & native executors (`template.zig`, `json.zig`, `guard.zig`) + offline-testable `http.zig` and streaming `llm.zig` executors.
- **Waves 76–110**: Bidirectional worker wire protocol (`src/protocol.zig`), RFC 6455 WebSocket engine (`src/ws.zig`), multiplexed `src/Worker.zig` server & client executor, CLI `dagobert worker` & `-checkpoint`/`-resume`.
- **Waves 111–135**: `wasm32` reactor target (`src/wasm.zig`, `zig build wasm`), linear-memory session engine, in-WASM zero-hop execution + worker job batching.
- **Waves 136–150**: Standalone browser SDK (`web/dagobert.js`, `web/dagobert.d.ts`, `web/web-worker.js`, `web/demo.html`), automated WASM + WebWorker + live WebSocket worker integration test (`web/test.mjs`), Constitution v1.0.0 & documentation polish.

## Next Horizon
- **Waves 151–175**: Specified and planned in [`specs/002-resilient-distributed-execution/plan.md`](../002-resilient-distributed-execution/plan.md).
