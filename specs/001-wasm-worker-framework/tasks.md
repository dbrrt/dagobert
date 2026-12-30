# Tasks: Standalone WASM & Low-Latency Worker Orchestration Framework (Waves 1–150)

- [x] **Waves 1–15**: Build & ThreadSanitizer macOS runtime resolution (`build.zig`), legacy Go prototype removal, and `src/root.zig` standalone library module.
- [x] **Waves 16–40**: `Executor.Usage` & streaming `ChunkSink` (`src/Executor.zig`), deterministic sans-I/O `src/Scheduler.zig`, JSON checkpoint/resume codec, and single-owner `src/Engine.zig` refactor under TSan.
- [x] **Waves 41–75**: Portable executors (`src/executor/template.zig`, `src/executor/json.zig`, `src/executor/guard.zig`) plus offline-mockable `src/http_transport.zig`, `src/executor/http.zig`, and SSE-streaming `src/executor/llm.zig`.
- [x] **Waves 76–110**: Multiplexed wire protocol (`src/protocol.zig`), RFC 6455 WebSocket handshake & framing (`src/ws.zig`), concurrent task server (`src/Worker.zig`), and CLI `dagobert worker` + `-checkpoint`/`-resume` (`src/main.zig`).
- [x] **Waves 111–135**: `wasm32-wasi` reactor target (`src/wasm.zig`, `zig build wasm`), linear-memory session C-ABI, zero-hop local portable node execution, and worker `submit`/`cancel` batching.
- [x] **Waves 136–150**: Zero-dependency browser ESM SDK (`web/dagobert.js`, `web/dagobert.d.ts`, `web/web-worker.js`, `web/demo.html`), automated end-to-end integration suite (`web/test.mjs`), Constitution v1.0.0 ratification, and documentation polish.
