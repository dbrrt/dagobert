# Dagobert

A standalone LLM & DAG workflow orchestration platform in Zig 0.16, targeting both single-binary native execution and zero-dependency browser/worker WebAssembly (`dagobert.wasm`).

## Highlights

- **Validate before running**: Workflows, typed `inputs` schemas & runtime bindings, declared `outputs` projections, `{{inputs.<key>}}` placeholders, `when` predicates, DAG topology, cycles, node policies (`timeout_ms`, `retry`, `join`, `cache`), worker capabilities, and every node's `with` options are strictly checked upfront with zero side effects. Unknown fields are errors.
- **Deterministic sans-I/O scheduler & SHA-256 memoization**: `src/Scheduler.zig` and `src/Cache.zig` drive identical bounded-concurrency execution, structured `when` conditional branching with RFC 6901 JSON Pointers, `join: any` diamond convergence, content-addressed `cache: true` node memoization, per-node timeouts, capped exponential-backoff retries, downstream-only failure skipping, cancelation, token usage accounting, declared workflow `outputs`, and atomic incremental JSON checkpoint/resume in native `std.Io` and in-browser `wasm32`.
- **Zero-hop portable WASM + authenticated multiplexed workers**: Portable nodes (`template`, `json`, `guard`, `coalesce`, `rank`, `switch`) execute directly inside `dagobert.wasm` in microseconds—including Top-K cosine/dot/euclidean vector similarity and BM25/Jaccard lexical retrieval—while external nodes (`llm`, `embed`, `http`, `shell`, or custom JS handlers) multiplex concurrently over browser `MessagePort` Web Workers and authenticated persistent RFC 6455 `WebSocket` worker pools (`dagobert worker` + `dagobert run -worker ws://...`).
- **Dry-run wave planner, Chrome traces & safe by construction**: `dagobert plan` (and `runtime.plan()` in WASM) computes parallel execution waves and statically predicts `run`, `seeded`, `cached`, `skip_condition`, and `conditional` node actions; static DAGs export via `dagobert graph -format mermaid|dot|json`; runs emit lock-free microsecond Chrome/Perfetto timelines via `-trace trace.json` and `runtime.run({ trace: true })`; secrets resolve exclusively from environment variables (`api_key_env`, `env:VAR`, `-auth-env`, `-worker-auth-env`); and untrusted node outputs are never interpolated into shell commands.

## Quick start

Requires Zig 0.16 (`build.zig.zon`) on Linux or macOS. The first build fetches `libyaml` 0.2.7 and compiles it directly into both native and `wasm32` artifacts.

```sh
make build
./bin/dagobert validate examples/portable-pipeline.yaml
./bin/dagobert validate examples/resilient-pipeline.yaml
./bin/dagobert validate -input query="Check status of payment #4821" examples/conditional-router.yaml
./bin/dagobert plan -input query="How does WASM zero-hop scheduling work?" examples/semantic-rag.yaml
./bin/dagobert graph -format mermaid examples/semantic-rag.yaml
./bin/dagobert run \
  -input query="How does WASM zero-hop scheduling work?" \
  -cache rag.cache.json \
  -outputs rag.outputs.json \
  -outputs-only \
  examples/semantic-rag.yaml
./bin/dagobert run -concurrency 4 -checkpoint run.cp.json -trace run.trace.json examples/portable-pipeline.yaml
./bin/dagobert run -resume run.cp.json examples/portable-pipeline.yaml
```

When `-checkpoint <path>` is given, every succeeded node immediately updates `<path>` atomically via temp-file write-and-rename so interrupted runs resume cleanly without repeating completed work. When `-cache <path>` is given, succeeded `cache: true` nodes are memoized by canonical SHA-256 key (`node.type`, sorted `with`, resolved upstream inputs, and all `workflow_inputs`, so changing any workflow input invalidates every cached node) and written atomically on completion so repeat runs skip redundant LLM/embedding calls. When `-outputs <path>` or `-outputs-only` is given, declared top-level `outputs:` projections are written as a JSON object. When `-trace <path>` is given, `dagobert run` writes a Chrome Trace Event Format (`chrome://tracing` / Perfetto) timeline atomically on completion without recording prompts, outputs, or secrets. Results are printed to `stdout` as JSON, and structured logs go to `stderr`.

### Serving & connecting authenticated WebSocket workers

```sh
# Exposes template, json, guard, coalesce, rank, switch, http, embed, and llm over
# multiplexed WebSockets with constant-time bearer token auth and optional Origin
# allowlisting (add --allow-shell only in trusted environments):
DAGOBERT_TOKEN=... ./bin/dagobert worker \
  -listen 127.0.0.1:7070 \
  -concurrency 8 \
  -auth-env DAGOBERT_TOKEN \
  -allow-origin http://127.0.0.1:8080

# Dispatch remote node types from the CLI across one or more workers:
DAGOBERT_TOKEN=... ./bin/dagobert run \
  -worker ws://127.0.0.1:7070 \
  -worker-auth-env DAGOBERT_TOKEN \
  examples/resilient-pipeline.yaml
```

### Running in WebAssembly / Browser SDK

`make build` (or `make wasm`) emits `bin/dagobert.wasm`. The zero-dependency ESM SDK in `web/` runs in browsers, Web Workers, edge workers, and Node 20+:

```js
import { Dagobert, WorkerPool } from "./web/dagobert.js";

const runtime = await Dagobert.load("/bin/dagobert.wasm");
const pool = new WorkerPool();
await pool.connectWebSocket("ws://127.0.0.1:7070", { token: process.env.DAGOBERT_TOKEN });
const sessionCache = { version: 1, entries: [] };

const summary = runtime.validate(workflowYaml, {
  capabilities: pool.capabilities(),
  inputs: { query: "How does WASM scheduling work?", audience: "engineer" },
});
const wavePlan = runtime.plan(workflowYaml, {
  capabilities: pool.capabilities(),
  inputs: { query: "How does WASM scheduling work?", audience: "engineer" },
  cache: sessionCache,
});
const mermaid = runtime.graph(workflowYaml, { format: "mermaid", capabilities: pool.capabilities() });
const report = await runtime.run(workflowYaml, {
  pool,
  inputs: { query: "How does WASM scheduling work?", audience: "engineer" },
  cache: sessionCache,
  trace: true,
  concurrency: 4,
  onEvent: (ev) => console.log(ev),
});
console.log(report.outputs, report.cached, report.trace.traceEvents.length);
```

Run `make test-web` to execute the end-to-end WASM + `MessagePort` + live loopback `dagobert worker` integration suite, or serve the repository root over HTTP and open `web/demo.html`.

## Typed inputs, conditional branching, memoization & declared outputs

Workflows can declare typed top-level `inputs:` (`string`, `integer`, `number`, `boolean`, `json` with optional `default`, `required`, and `description`) supplied via repeatable `-input key=value` or `-inputs-json '{...}'`, and top-level `outputs:` projections (`node`, optional RFC 6901 `pointer`, `default`, `optional`, and `description`). Every workflow node supports optional `cache: true`, `when` predicates (`node` or `input`, optional RFC 6901 `pointer`, and `equals` / `not_equals` / `contains` / `in` / `exists`), `join: all | any`, `timeout_ms`, and `retry`:

```yaml
inputs:
  query: { type: string, required: true }
  audience: { type: string, default: engineer }

nodes:
  - id: persona
    type: switch
    cache: true
    with:
      on: "{{inputs.audience}}"
      cases:
        engineer: "Focus on systems architecture and determinism."
        executive: "Focus on latency, reliability, and cost."
      default: "Provide a clear technical answer."

  - id: retrieve
    type: rank
    cache: true
    with:
      metric: bm25
      query: "{{inputs.query}}"
      top_k: 2
      output_format: results
      candidates:
        - { id: doc-1, text: "Scheduler.zig is a single-owner sans-I/O DAG state machine." }
        - { id: doc-2, text: "dagobert.wasm runs rank and switch zero-hop in WebAssembly." }

  - id: answer
    type: llm
    depends_on: [persona, retrieve]
    cache: true
    timeout_ms: 15000
    retry:
      max_attempts: 3
      backoff_ms: 250
      max_backoff_ms: 2000
    with:
      provider: openai
      model: gpt-4o-mini
      api_key_env: OPENAI_API_KEY
      system: "{{persona}}"
      prompt: "Answer '{{inputs.query}}' from: {{retrieve}}"

outputs:
  top_doc_id:
    node: retrieve
    pointer: /0/id
  guidance: persona
  response: answer
```

## Built-in node types

| Type | Runs in WASM | Purpose & `with` options |
| --- | --- | --- |
| `template` | Yes (zero-hop) | Deterministic `{{node_id}}` / `{{inputs.key}}` / `{{vars.key}}` substitution (`template`, optional `vars`, `strict`, `trim`) |
| `json` | Yes (zero-hop) | RFC 6901 JSON Pointer extraction or object merge (`pointer`, `from`, `merge`, `stringify`) |
| `guard` | Yes (zero-hop) | Output policy & format assertion (`not_empty`, `contains`, `forbid`, `max_bytes`, `format`) |
| `coalesce` | Yes (zero-hop) | Deterministic branch merge for `join: any` diamonds (`prefer`, `default`, `require_non_empty`, `format`) |
| `rank` | Yes (zero-hop) | Top-K vector (`cosine`, `dot`, `euclidean`) & lexical (`bm25`, `jaccard`) similarity retrieval (`metric`, `query` / `query_from`, `candidates` / `candidates_from`, `top_k`, `min_score`, `output_format`, RFC 6901 pointers) |
| `switch` | Yes (zero-hop) | Multi-way categorical value & JSON mapper (`on` or `from` + optional RFC 6901 `pointer`, `cases`, `default`, `case_sensitive`, `trim`, `format`) |
| `http` | Via worker / native | HTTP/HTTPS requests (`url`, `method`, `headers`, `body`, `max_bytes`; sensitive headers require `env:VAR`) |
| `embed` | Via worker / native | Vector embeddings via `/v1/embeddings` with optional L2 normalization & token accounting (`model`, `input`, `api_key_env`, `endpoint`, `dimensions`, `normalize`, `output_format`) |
| `llm` | Via worker / native | OpenAI & Anthropic SSE streaming, structured outputs & tool calling (`provider`, `model`, `prompt`, `system`, `api_key_env`, `endpoint`, `temperature`, `max_tokens`, `stream`, `response_format`, `tools`, `tool_choice`) |
| `shell` | Opt-in worker / native | Runs `sh -c <command>` with direct dependencies' outputs passed as JSON on `stdin` |

Workflows with `shell` nodes execute commands with your permissions—only run files you trust.

## Layout

| Path | Purpose |
| --- | --- |
| `src/main.zig` | CLI (`validate`, `run`, `graph`, `plan`, `worker`) and node type registration |
| `src/root.zig` | Public Zig library module entry point |
| `src/dag.zig` | Standalone graph validation and topological ordering |
| `src/yaml.zig` | Strict YAML decoding on top of compiled-in `libyaml` |
| `src/workflow.zig` | Declarative workflow, typed `inputs`, declared `outputs`, `when` predicate & node policy schema decoder |
| `src/Scheduler.zig` | Deterministic sans-I/O DAG scheduler, `when`/`join` engine, output projection, retry engine, and checkpoint codec |
| `src/Cache.zig` | Sans-I/O content-addressed SHA-256 node memoization store & deterministic JSON codec |
| `src/Engine.zig` | Concurrent `std.Io` native workflow runner |
| `src/graph_export.zig` | Sans-I/O static DAG exporter (`mermaid`, `dot`, `json`) |
| `src/plan_export.zig` | Sans-I/O dry-run topological wave planner (`text`, `json`) & static action predictor |
| `src/Trace.zig` | Single-owner lock-free Chrome Trace Event (`chrome://tracing` / Perfetto) collector |
| `src/Executor.zig` | Pluggable node interface, streaming `ChunkSink`, and `Usage` |
| `src/executor/*` | Built-in node executors (`shell`, `template`, `json`, `guard`, `coalesce`, `rank`, `switch`, `http`, `embed`, `llm`) |
| `src/http_transport.zig` | Offline-mockable HTTP & environment secret transport |
| `src/protocol.zig` | Multiplexed client/worker wire protocol codec |
| `src/ws.zig` | Zero-dependency RFC 6455 WebSocket handshake, auth & frame engine |
| `src/Worker.zig` | Multiplexed concurrent WebSocket worker server with heartbeats & timeouts |
| `src/WorkerClient.zig` | Native multiplexed WebSocket worker pool & `Executor` adapter |
| `src/wasm.zig` | `wasm32-wasi` reactor C-ABI, planner, trace exporter, and linear-memory session driver |
| `src/Logger.zig` | Structured JSON/key-value logging |
| `web/` | Standalone browser ESM runtime (`dagobert.js`, `dagobert.d.ts`, `web-worker.js`, `demo.html`, `test.mjs`) |
| `.specify/` | Spec Kit templates, scripts, and [constitution](.specify/memory/constitution.md) |

## Developing features

This project follows [Spec Kit](https://github.com/github/spec-kit) and the [Dagobert Constitution](.specify/memory/constitution.md). Always run `make check` (ThreadSanitizer test suite, `wasm32` build verification, and `zig fmt --check`) before merging.
