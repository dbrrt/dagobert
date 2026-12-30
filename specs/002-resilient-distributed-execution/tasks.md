# Tasks: Resilient Distributed Execution, Node Policies & Structured LLM Streaming (Waves 151–175)

## Phase A: Node Timeouts & Atomic Incremental Checkpointing
- [ ] **Wave 151**: Parse and validate optional `timeout_ms` on `workflow.Node` in `src/workflow.zig`.
- [ ] **Wave 152**: Enforce per-node `timeout_ms` cancelation in `src/Engine.zig`, `src/Worker.zig`, `src/protocol.zig`, and `web/dagobert.js`.
- [ ] **Wave 153**: Add single-owner `on_checkpoint` callback to `Engine.RunOptions` in `src/Engine.zig`.
- [ ] **Wave 154**: Persist incremental checkpoints via atomic temp-file write-and-rename in `src/main.zig`.
- [ ] **Wave 155**: Add offline TSan tests for per-node timeouts and crash-safe incremental checkpoint resume.

## Phase B: Deterministic Sans-I/O Retry & Backoff Engine
- [ ] **Wave 156**: Parse and validate optional `retry` (`max_attempts`, `backoff_ms`, `max_backoff_ms`) in `src/workflow.zig`.
- [ ] **Wave 157**: Implement sans-I/O attempt tracking and backoff state transitions in `src/Scheduler.zig`.
- [ ] **Wave 158**: Drive concurrent non-blocking backoff timers in `src/Engine.zig` with instant cancelation.
- [ ] **Wave 159**: Expose retry timer wakeups in `src/wasm.zig` (`dagobert_session_wake_retry`) and `web/dagobert.js`.
- [ ] **Wave 160**: Emit structured `node retrying` logs in `src/Engine.zig` and `node_retrying` SDK events in `web/`.
- [ ] **Wave 161**: Add TSan unit tests for transient retry recovery, max-attempt exhaustion, and mid-backoff cancelation.

## Phase C: Authenticated & Native Distributed Worker Pool
- [ ] **Wave 162**: Add env-sourced bearer auth (`-auth-env`) and `-allow-origin` handshake checks to `src/ws.zig` and `src/Worker.zig`.
- [ ] **Wave 163**: Add client `Authorization` handshake headers to `src/ws.zig` and token auth support to `web/dagobert.js`.
- [ ] **Wave 164**: Implement WebSocket `ping`/`pong` heartbeats and dead-peer timeouts in `src/Worker.zig`.
- [ ] **Wave 165**: Implement native multiplexed WebSocket pool `src/WorkerClient.zig` with streaming chunks and remote cancelation.
- [ ] **Wave 166**: Adapt `WorkerClient` behind `Executor` so `src/Engine.zig` remains transport-agnostic.
- [ ] **Wave 167**: Wire `-worker` and `-worker-auth-env` CLI options into `src/main.zig` and export `WorkerClient` in `src/root.zig`.
- [ ] **Wave 168**: Add full-duplex pipe TSan tests for auth rejection, multiplexed remote execution, and disconnect handling.

## Phase D: Anthropic SSE Streaming, Structured LLM Outputs & Sign-Off
- [ ] **Wave 169**: Implement Anthropic Messages SSE streaming parser and token usage extraction in `src/executor/llm.zig`.
- [ ] **Wave 170**: Validate and encode `response_format` (`text`, `json_object`, `json_schema`) in `src/executor/llm.zig`.
- [ ] **Wave 171**: Enforce post-generation `response_format` JSON validation in `src/executor/llm.zig`.
- [ ] **Wave 172**: Add offline mock-transport TSan tests for Anthropic streaming and structured output validation.
- [ ] **Wave 173**: Add `examples/resilient-pipeline.yaml` showcasing `timeout_ms`, `retry`, and structured `llm` nodes.
- [ ] **Wave 174**: Extend `web/test.mjs` for timeouts, retries, authenticated workers, and incremental checkpoint resume.
- [ ] **Wave 175**: Update `web/dagobert.d.ts`, `web/demo.html`, and `README.md`, and verify `make check` + `make test-web`.
