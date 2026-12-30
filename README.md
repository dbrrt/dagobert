# Dagobert

A standalone LLM & DAG workflow orchestration platform in Zig 0.16, targeting both single-binary native execution and zero-dependency browser/worker WebAssembly (`dagobert.wasm`).

## Highlights

- **Validate before running**: Workflows, DAG topology, cycles, worker capabilities, and every node's `with` options are strictly checked upfront with zero side effects. Unknown fields are errors.
- **Deterministic sans-I/O scheduler**: `src/Scheduler.zig` drives identical bounded-concurrency execution, downstream-only failure skipping, cancelation, token usage accounting, and JSON checkpoint/resume in native `std.Io` and in-browser `wasm32`.
- **Zero-hop portable WASM + multiplexed workers**: Portable nodes (`template`, `json`, `guard`) execute directly inside `dagobert.wasm` in microseconds, while external nodes (`llm`, `http`, `shell`, or custom JS handlers) multiplex concurrently over browser `MessagePort` Web Workers and persistent RFC 6455 `WebSocket` connections (`dagobert worker`).
- **Safe by construction**: Secrets resolve exclusively from environment variables (`api_key_env`, `env:VAR`), never appear in workflow YAML or logs, and untrusted node outputs are never interpolated into shell commands.

## Quick start

Requires Zig 0.16 (`build.zig.zon`) on Linux or macOS. The first build fetches `libyaml` 0.2.7 and compiles it directly into both native and `wasm32` artifacts.

```sh
make build
./bin/dagobert validate examples/portable-pipeline.yaml
./bin/dagobert run -concurrency 4 -checkpoint run.cp.json examples/portable-pipeline.yaml
./bin/dagobert run -resume run.cp.json examples/portable-pipeline.yaml
```

Results are printed to `stdout` as JSON, and structured logs go to `stderr`.

### Serving a low-latency WebSocket worker

```sh
# Exposes template, json, guard, http, and llm over multiplexed WebSockets
# (add --allow-shell only in trusted environments):
./bin/dagobert worker -listen 127.0.0.1:7070 -concurrency 8
```

### Running in WebAssembly / Browser SDK

`make build` (or `make wasm`) emits `bin/dagobert.wasm`. The zero-dependency ESM SDK in `web/` runs in browsers, Web Workers, edge workers, and Node 20+:

```js
import { Dagobert, WorkerPool } from "./web/dagobert.js";

const runtime = await Dagobert.load("/bin/dagobert.wasm");
const pool = new WorkerPool();
await pool.connectWebSocket("ws://127.0.0.1:7070");

const summary = runtime.validate(workflowYaml, { capabilities: pool.capabilities() });
const report = await runtime.run(workflowYaml, {
  pool,
  concurrency: 4,
  onEvent: (ev) => console.log(ev),
});
```

Run `make test-web` to execute the end-to-end WASM + `MessagePort` + live loopback `dagobert worker` integration suite, or serve the repository root over HTTP and open `web/demo.html`.

## Built-in node types

| Type | Runs in WASM | Purpose & `with` options |
| --- | --- | --- |
| `template` | Yes (zero-hop) | Deterministic `{{node_id}}` / `{{vars.key}}` substitution (`template`, optional `vars`) |
| `json` | Yes (zero-hop) | RFC 6901 JSON Pointer extraction or object merge (`pointer`, `from`, `merge`, `stringify`) |
| `guard` | Yes (zero-hop) | Output policy & format assertion (`not_empty`, `contains`, `forbid`, `max_bytes`, `format`) |
| `http` | Via worker / native | HTTP/HTTPS requests (`url`, `method`, `headers`, `body`, `max_bytes`; sensitive headers require `env:VAR`) |
| `llm` | Via worker / native | OpenAI & Anthropic chat/messages (`provider`, `model`, `prompt`, `system`, `api_key_env`, `endpoint`, `temperature`, `max_tokens`, `stream`) |
| `shell` | Opt-in worker / native | Runs `sh -c <command>` with direct dependencies' outputs passed as JSON on `stdin` |

Workflows with `shell` nodes execute commands with your permissions—only run files you trust.

## Layout

| Path | Purpose |
| --- | --- |
| `src/main.zig` | CLI (`validate`, `run`, `worker`) and node type registration |
| `src/root.zig` | Public Zig library module entry point |
| `src/dag.zig` | Standalone graph validation and topological ordering |
| `src/yaml.zig` | Strict YAML decoding on top of compiled-in `libyaml` |
| `src/workflow.zig` | Declarative workflow schema decoder |
| `src/Scheduler.zig` | Deterministic sans-I/O DAG scheduler and checkpoint codec |
| `src/Engine.zig` | Concurrent `std.Io` native workflow runner |
| `src/Executor.zig` | Pluggable node interface, streaming `ChunkSink`, and `Usage` |
| `src/executor/*` | Built-in node executors (`shell`, `template`, `json`, `guard`, `http`, `llm`) |
| `src/http_transport.zig` | Offline-mockable HTTP & environment secret transport |
| `src/protocol.zig` | Multiplexed client/worker wire protocol codec |
| `src/ws.zig` | Zero-dependency RFC 6455 WebSocket handshake & frame engine |
| `src/Worker.zig` | Multiplexed concurrent WebSocket worker server |
| `src/wasm.zig` | `wasm32-wasi` reactor C-ABI and linear-memory session driver |
| `src/Logger.zig` | Structured JSON/key-value logging |
| `web/` | Standalone browser ESM runtime (`dagobert.js`, `dagobert.d.ts`, `web-worker.js`, `demo.html`, `test.mjs`) |
| `.specify/` | Spec Kit templates, scripts, and [constitution](.specify/memory/constitution.md) |
| `specs/` | Feature specifications, wave plans, and task breakdowns |

## Developing features

This project follows [Spec Kit](https://github.com/github/spec-kit) and the [Dagobert Constitution](.specify/memory/constitution.md). Always run `make check` (ThreadSanitizer test suite, `wasm32` build verification, and `zig fmt --check`) before merging.
