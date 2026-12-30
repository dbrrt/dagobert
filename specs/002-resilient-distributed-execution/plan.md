# Implementation Plan: Resilient Distributed Execution, Node Policies & Structured LLM Streaming (Waves 151–175)

## Technical Context
- **Language/Version**: Zig 0.16.0 (`build.zig.zon`), Browser ESM JavaScript + TypeScript declarations (`web/`)
- **Primary Dependencies**: Zig `std`, compiled-in `libyaml` 0.2.7; zero new external dependencies
- **Targets**: Native (`linux`, `macos`) with ThreadSanitizer (`use_llvm = true`, `sanitize_thread = true`) + `wasm32-wasi` reactor (`dagobert.wasm`)

## Constitution Check
- **I. Validate Before Running**: Passed — `timeout_ms`, `retry`, worker URLs, auth env references, and `llm` `response_format` schemas are validated with zero side effects before any node starts; unknown fields remain errors.
- **II. Small Core, Pluggable Nodes**: Passed — `src/dag.zig` retains zero project imports; `Scheduler.zig` owns retry/timeout metadata without vendor logic; `src/WorkerClient.zig` plugs into `Engine` through `Executor`.
- **III. Predictable Execution**: Passed — single scheduler-owner task manages retry state transitions and incremental checkpoints; backoff timers run concurrently without blocking ready sibling branches; cancelation interrupts active nodes and sleeping retry timers alike.
- **IV. Tests Without the Network**: Passed — all 25 waves use deterministic mock HTTP transports and in-memory full-duplex pipes under ThreadSanitizer.
- **V. Observable and Safe**: Passed — retry attempts, timeouts, durations, and Anthropic/OpenAI token usage are logged; worker bearer tokens come strictly from environment variables (`DAGOBERT_WORKER_TOKEN`); untrusted outputs are never shell-interpolated.

## 25-Wave Breakdown (Waves 151–175)

### Phase A: Node Timeouts & Atomic Incremental Checkpointing (Waves 151–155)
- **Wave 151 — Declarative `timeout_ms` Schema & Validation**: Extend `workflow.Node` (`src/workflow.zig`) with optional `timeout_ms: ?u64`, rejecting non-positive values, non-integers, and unknown node keys during upfront validation.
- **Wave 152 — Cancellable Per-Node Timeout Enforcement**: Enforce `timeout_ms` in `src/Engine.zig` and `src/Worker.zig` via `Io.Select` racing node execution against `io.sleep`, propagating `error.Canceled` cleanly; carry `timeout_ms` in `protocol.Submit` (`src/protocol.zig`) and `web/dagobert.js`.
- **Wave 153 — Single-Owner Incremental Checkpoint Hook**: Add `on_checkpoint: ?CheckpointSink` to `Engine.RunOptions`, invoked synchronously by the scheduler-owner task whenever a node transitions to `.succeeded`.
- **Wave 154 — Atomic CLI Checkpoint Persistence**: Upgrade `dagobert run -checkpoint <path>` (`src/main.zig`) to write `<path>.tmp` and atomically rename after each succeeded node so `SIGINT` or crashes preserve completed nodes.
- **Wave 155 — Timeout & Crash-Safe Checkpoint TSan Suite**: Add ThreadSanitizer tests covering hung-node timeout isolation (siblings continue, dependents skip) and mid-run cancelation followed by `resumeFrom` completion.

### Phase B: Deterministic Sans-I/O Retry & Backoff Engine (Waves 156–161)
- **Wave 156 — Declarative `retry` Policy Decoding**: Parse and validate optional `retry: { max_attempts, backoff_ms, max_backoff_ms }` on `workflow.Node` (`src/workflow.zig`) with strict bounds checking (`max_attempts >= 1`).
- **Wave 157 — Sans-I/O Retry State Machine in `Scheduler.zig`**: Track per-node attempt counts (`attempts: u32` on `Scheduler.Result`), compute exponential backoff delays on transient failure, hold retrying nodes out of `ready` until `releaseRetry(index)` is called, and preserve zero `std.Io` imports in `src/Scheduler.zig`.
- **Wave 158 — Non-Blocking Backoff Timers in `Engine.zig`**: Schedule backoff sleeps on `Engine`'s `Io.Group` returning timer wakeups to the single owner queue so sibling branches run at full concurrency and run cancelation aborts pending retry timers immediately.
- **Wave 159 — WASM Session Retry Timer ABI & Browser Pump**: Emit `scheduled_retries: [{ index, delay_ms }]` from `dagobert_session_step` / `dagobert_session_complete` plus `dagobert_session_wake_retry(handle, index)` in `src/wasm.zig`, wired to abort-aware `setTimeout` timers in `web/dagobert.js`.
- **Wave 160 — Structured Retry Observability**: Log `node retrying` events (`node`, `type`, `attempt`, `max_attempts`, `backoff_ms`, `error`) via `Logger.zig` and expose `"node_retrying"` events in `web/dagobert.js` & `web/dagobert.d.ts`.
- **Wave 161 — Retry & Backoff TSan Verification**: Unit tests in `Scheduler.zig`, `Engine.zig`, and `wasm.zig` verifying transient failure recovery, token usage accumulation across attempts, max-attempt exhaustion, and cancelation mid-backoff.

### Phase C: Authenticated & Native Distributed Worker Pool (Waves 162–168)
- **Wave 162 — Environment-Backed Worker Handshake Auth & Origin Guard**: Extend `ws.acceptHandshake` (`src/ws.zig`) and `Worker.zig` with optional bearer token verification (`-auth-env VAR`, default opt-in `DAGOBERT_WORKER_TOKEN`) and `-allow-origin` checking, returning `401`/`403` before WebSocket upgrade and using constant-time token comparison.
- **Wave 163 — Client Handshake Auth Headers**: Add optional `Authorization: Bearer <token>` support to `ws.clientHandshake` (`src/ws.zig`) and token/protocol auth options to `WorkerPool.connectWebSocket` (`web/dagobert.js`).
- **Wave 164 — WebSocket Heartbeat & Dead-Peer Detection**: Add periodic `ping`/`pong` liveness tracking and idle read deadlines to `Worker.zig` so half-open connections release in-flight task slots cleanly.
- **Wave 165 — Native Multiplexed `WorkerClient.zig` Transport**: Implement `src/WorkerClient.zig` maintaining persistent multiplexed WebSocket connections from native Zig, parsing worker `ready` capabilities, routing by least load, forwarding `ChunkSink` deltas, and sending `cancel` frames when an `Engine` task is canceled.
- **Wave 166 — Pluggable Remote `Executor` Adapter**: Expose `WorkerClient.executorFor(node_type)` behind the standard `Executor` vtable so `Engine.zig` schedules local and remote worker nodes without a single line of worker-specific logic in `Engine.zig`.
- **Wave 167 — CLI Distributed Execution Flags**: Add repeatable `-worker ws://host:port` and `-worker-auth-env VAR` flags to `dagobert validate` and `dagobert run` in `src/main.zig`, exporting `WorkerClient` from `src/root.zig`.
- **Wave 168 — Native Distributed Worker TSan Suite**: Full-duplex pipe tests under ThreadSanitizer validating `401`/`403` auth rejection, capability negotiation, multiplexed parallel execution across multiple workers, remote cancelation, and clean failure reporting on abrupt socket drop.

### Phase D: Anthropic SSE Streaming, Structured LLM Outputs & End-to-End Sign-Off (Waves 169–175)
- **Wave 169 — Anthropic Messages SSE Stream Parser**: Extend `src/executor/llm.zig` to stream `provider: anthropic` (`stream: true`), parsing `message_start`, `content_block_delta` (`text_delta`), `message_delta`, and `message_stop` events while emitting live `ChunkSink` deltas and capturing exact input/output token counts.
- **Wave 170 — Declarative `response_format` Validation & Wire Encoding**: Validate optional `response_format` (`type: "text" | "json_object" | "json_schema"`, `required: [...]`) in `llm.validateConfig` and serialize provider-appropriate structured-output payloads.
- **Wave 171 — Post-Generation Structured Output Verification**: Verify `json_object` / `json_schema` required keys on completed `llm` outputs before returning success, surfacing deterministic diagnostics (and triggering `retry` when configured) on malformed JSON.
- **Wave 172 — Offline Anthropic Streaming & Schema TSan Tests**: Add mock-transport tests in `src/executor/llm.zig` covering chunked Anthropic SSE frames, error events, token usage reporting, and malformed JSON rejection under ThreadSanitizer.
- **Wave 173 — Distributed Hybrid Example Workflow**: Author `examples/resilient-pipeline.yaml` demonstrating `timeout_ms`, `retry`, `template`, streaming `llm` with `response_format`, `json`, and `guard`.
- **Wave 174 — Browser & Loopback Distributed Integration Tests**: Expand `web/test.mjs` to verify `timeout_ms`, `retry` wakeups, authenticated `dagobert worker` connections, and incremental CLI checkpoint resume.
- **Wave 175 — SDK Types, Studio UI & Documentation Sign-Off**: Update `web/dagobert.d.ts`, `web/demo.html`, `README.md`, and `specs/002-resilient-distributed-execution/tasks.md`, and pass full `make check` + `make test-web`.
