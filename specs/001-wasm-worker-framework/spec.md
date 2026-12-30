# Feature Specification: Standalone WASM & Low-Latency Worker Orchestration Framework

**Feature Branch**: `001-wasm-worker-framework`
**Created**: 2026-12-30
**Status**: Complete (Waves 1–150)

## User Scenarios & Testing

### User Story 1 - Standalone Library & Deterministic Sans-I/O Scheduler (Priority: P1)
Developers embedding Dagobert in native apps or WASM runtimes can validate workflows and step a deterministic DAG scheduler without blocking `std.Io` threads, including checkpointing and resuming partial runs.

**Independent Test**: Unit tests in `src/Scheduler.zig` and `src/Engine.zig` under ThreadSanitizer validate topological execution, concurrency bounding, downstream-only skip on failure, cancellation, usage reporting, and checkpoint resume without any OS process or network calls.

### User Story 2 - Browser WASM Compilation & Portable Zero-Hop Executors (Priority: P1)
Developers compile Dagobert to `dagobert.wasm` (`zig build wasm`) and run workflow validation plus portable nodes (`template`, `json`, `guard`) directly inside WebAssembly in the browser with sub-millisecond latency.

**Independent Test**: `zig build wasm` produces `bin/dagobert.wasm`, `src/wasm.zig` unit tests verify the linear-memory session ABI under TSan, and `web/test.mjs` instantiates `dagobert.wasm` via WebAssembly APIs.

### User Story 3 - Multiplexed Low-Latency Worker Protocol & Transports (Priority: P1)
The browser WASM engine dispatches tasks to local browser Web Workers (`MessagePort`) and remote native/edge workers (`WebSocket`) over a single multiplexed connection supporting capability discovery, streaming output chunks, usage metrics, and instant per-task cancellation.

**Independent Test**: `src/protocol.zig`, `src/ws.zig`, and `src/Worker.zig` unit tests validate RFC 6455 framing, multiplexed concurrent execution, streaming chunks, and per-task cancellation over in-memory streams under TSan without network access.

### User Story 4 - Native Worker Server & HTTP/LLM Executors (Priority: P2)
Operators run `dagobert worker` to serve `http`, `llm`, and opt-in `shell` tasks at low latency over WebSockets while keeping secrets in the worker environment and reporting LLM model and token usage.

**Independent Test**: `src/executor/http.zig` and `src/executor/llm.zig` pass deterministic mock-transport tests under TSan, and `web/test.mjs` verifies end-to-end WASM browser SDK orchestration against a live loopback `dagobert worker`.

## Functional Requirements

- **FR-001**: Core scheduling state MUST reside in `src/Scheduler.zig` with zero `std.Io` or OS dependencies.
- **FR-002**: Workflow validation MUST reject unknown fields, cycles, unknown node types, and invalid node `with` configurations before execution starts.
- **FR-003**: Portable executors (`template`, `json`, `guard`) MUST run identically in native `Engine` and in-browser `wasm32`.
- **FR-004**: Network/AI executors (`http`, `llm`) MUST resolve secrets exclusively from environment variables (`env:...` / `api_key_env`), report LLM model and token usage (`Executor.Usage`), and pass offline mock tests under TSan.
- **FR-005**: Worker protocol (`src/protocol.zig`) MUST multiplex concurrent `submit`, `chunk`, `result`, and `cancel` frames over persistent WebSockets (`src/ws.zig`) and browser `MessagePort`s (`web/dagobert.js`).
- **FR-006**: `Scheduler` and `Engine` MUST support JSON checkpoint serialization and resume of succeeded nodes.
