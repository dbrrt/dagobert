# Feature Specification: Resilient Distributed Execution, Node Policies & Structured LLM Streaming (Waves 151–175)

**Feature Branch**: `002-resilient-distributed-execution`
**Created**: 2026-12-30
**Status**: Planned (Waves 151–175)

## User Scenarios & Testing

### User Story 1 - Per-Node Timeouts & Atomic Incremental Checkpointing (Priority: P1)
Operators running multi-step LLM workflows can bound execution latency per node (`timeout_ms`) and persist checkpoints atomically as each node succeeds (`dagobert run -checkpoint`), so `SIGINT`, crashes, or late-stage failures never discard earlier paid LLM outputs.

**Independent Test**: Offline TSan unit tests in `src/Engine.zig` and `src/Worker.zig` verify that a hung node with `timeout_ms` is canceled cleanly without stopping independent branches, and interrupting a run preserves an atomic JSON checkpoint resumable via `-resume`.

### User Story 2 - Deterministic Sans-I/O Retry & Exponential Backoff (Priority: P1)
Workflow authors declare bounded retry policies (`retry: { max_attempts, backoff_ms, max_backoff_ms }`) per node, driven identically by the sans-I/O `Scheduler` in both native `Engine` and browser `dagobert.wasm` without blocking unrelated ready branches.

**Independent Test**: Unit tests in `src/Scheduler.zig`, `src/Engine.zig`, and `src/wasm.zig` under ThreadSanitizer verify attempt counting, non-blocking backoff timers, instant cancelation during backoff sleep, and downstream skipping only after attempts are exhausted.

### User Story 3 - Authenticated Native Remote Worker Pool (`WorkerClient`) (Priority: P1)
Operators run `dagobert run -worker ws://...` to distribute nodes from the native CLI/Engine across authenticated remote `dagobert worker` pools using environment-sourced bearer tokens (`DAGOBERT_WORKER_TOKEN`), Origin checks, and WebSocket ping/pong heartbeats.

**Independent Test**: Full-duplex in-memory pipe tests under ThreadSanitizer verify handshake `401`/`403` rejection, capability routing, multiplexed concurrent task execution behind the `Executor` interface, heartbeat liveness, and remote per-task `cancel` frames.

### User Story 4 - Anthropic SSE Streaming & Validated Structured JSON Outputs (Priority: P2)
Workflows using `llm` nodes with Anthropic or OpenAI providers stream live token chunks (`ChunkSink`) with exact token accounting and enforce `response_format` (`json_object` / `json_schema` required keys) before downstream nodes consume model output.

**Independent Test**: Deterministic mock-transport tests in `src/executor/llm.zig` under ThreadSanitizer verify Anthropic SSE event parsing (`message_start`, `content_block_delta`, `message_delta`), usage reporting, and deterministic failure on malformed JSON model output.

## Functional Requirements

- **FR-001**: `workflow.Node` MUST validate optional `timeout_ms` and `retry` (`max_attempts`, `backoff_ms`, `max_backoff_ms`) upfront prior to any node execution; unknown fields MUST fail validation.
- **FR-002**: `Engine` MUST invoke an optional incremental checkpoint sink after every succeeded node inside the single scheduler-owner task, and CLI `-checkpoint` MUST write via atomic temp-file rename.
- **FR-003**: `Scheduler.zig` MUST track retry attempts and backoff deadlines purely in memory with zero `std.Io` or OS dependencies, driving both `Engine.zig` and `wasm.zig`.
- **FR-004**: `Worker` and `ws.zig` MUST support opt-in bearer authentication from an environment variable (never workflow YAML) and WebSocket `Origin` allowlists, plus `src/WorkerClient.zig` MUST adapt remote workers behind `Executor` so `Engine.zig` stays node- and transport-agnostic.
- **FR-005**: `src/executor/llm.zig` MUST parse Anthropic Messages SSE streams with `ChunkSink` delta emission and validate `response_format` outputs offline under ThreadSanitizer.
