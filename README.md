# Dagobert

Standalone LLM & DAG workflow orchestrator in Zig 0.16 for single-binary native execution and zero-dependency WebAssembly (`dagobert.wasm`).

## Highlights

- **Validate upfront**: Strictly checks `budget`, typed `inputs`, `outputs`, `when` predicates, `on_error` policies, JSON Schema `guard` rules, DAG cycles, worker capabilities, and node `with` options before running. Unknown fields are errors.
- **Deterministic sans-I/O core**: `src/Scheduler.zig` and `src/Cache.zig` drive bounded concurrency, token & `max_duration_ms` budget ceilings, RFC 6901 `when` branching, `join: any`, SHA-256 `cache: true` memoization, retries, non-caching `on_error: fallback` recovery, cancelation, and atomic checkpoint/resume identically in native `std.Io` and `wasm32`.
- **Zero-hop WASM + multiplexed workers**: Portable nodes (`template`, `json`, `extract`, `map`, `guard`, `coalesce`, `rank`, `switch`, `chunk`, `aggregate`) run in-memory inside `dagobert.wasm`; external nodes (`llm`, `embed`, `http`, `shell`, custom handlers) multiplex over Web Workers or authenticated `WebSocket` pools (`dagobert worker`).
- **Offline CI evals, wave plans & traces**: `dagobert eval` / `runtime.eval()` runs mocked `.eval.yaml` regression suites (with `defaults`, Cartesian `matrix` sweeps, simulated `duration_ms`, and `-filter`); `dagobert plan` predicts execution waves; `dagobert graph` exports `mermaid`/`dot`/`json`; `-trace` emits sanitized Chrome/Perfetto timelines; secrets stay strictly in env vars.

## Quick start

Requires Zig 0.16 (`build.zig.zon`) on Linux or macOS (`libyaml` 0.2.7 is compiled in automatically).

```sh
make build
./bin/dagobert validate -input query="token budgets" examples/hybrid-chunk-rag.yaml
./bin/dagobert plan -input query="token budgets" examples/hybrid-chunk-rag.yaml
./bin/dagobert graph -format mermaid examples/hybrid-chunk-rag.yaml
./bin/dagobert eval examples/hybrid-chunk-rag.eval.yaml
./bin/dagobert eval -filter "service=svc-auth" examples/resilient-extract-map.eval.yaml
./bin/dagobert run -input query="token budgets" -outputs-only examples/hybrid-chunk-rag.yaml
./bin/dagobert run -concurrency 4 -cache run.cache.json -checkpoint run.cp.json -trace run.trace.json examples/portable-pipeline.yaml

# Authenticated WebSocket worker pool (add --allow-shell only in trusted environments):
DAGOBERT_TOKEN=... ./bin/dagobert worker -listen 127.0.0.1:7070 -auth-env DAGOBERT_TOKEN
DAGOBERT_TOKEN=... ./bin/dagobert run -worker ws://127.0.0.1:7070 -worker-auth-env DAGOBERT_TOKEN examples/resilient-pipeline.yaml
```

### Browser / WebAssembly SDK (`web/`)

```js
import { Dagobert, WorkerPool } from "./web/dagobert.js";

const runtime = await Dagobert.load("/bin/dagobert.wasm");
const pool = new WorkerPool();
await pool.connectWebSocket("ws://127.0.0.1:7070", { token: process.env.DAGOBERT_TOKEN });

runtime.validate(workflowYaml, { capabilities: pool.capabilities(), inputs });
const plan = runtime.plan(workflowYaml, { capabilities: pool.capabilities(), inputs });
const evalReport = runtime.eval(workflowYaml, suiteYaml, { filter: "" });
const report = await runtime.run(workflowYaml, { pool, inputs, cache: true, trace: true });
```

Run `make test-web` for the Node 20+ WASM/worker integration suite, or serve the repo root over HTTP and open `web/demo.html`.

## Workflow & `.eval.yaml` format

See `examples/` (`portable-pipeline.yaml`, `resilient-pipeline.yaml`, `conditional-router.yaml`, `semantic-rag.yaml`, `hybrid-chunk-rag.{yaml,eval.yaml}`, `resilient-extract-map.{yaml,eval.yaml}`) for complete runnable pipelines.

```yaml
name: mini-rag
budget: { max_input_tokens: 4000, max_output_tokens: 1500, max_total_tokens: 5000, max_duration_ms: 15000 }
inputs:
  query: { type: string, required: true }
nodes:
  - id: chunks
    type: chunk
    cache: true
    with: { strategy: markdown, max_chars: 300, text: "# Docs\nScheduler.zig enforces budgets sans-I/O." }
  - id: hits
    type: rank
    depends_on: [chunks]
    with: { metric: bm25, query: "{{inputs.query}}", candidates_from: chunks, top_k: 2 }
  - id: answer
    type: llm
    depends_on: [hits]
    when: { node: hits, pointer: /0/score, gte: 0.05 }
    retry: { max_attempts: 3, backoff_ms: 250 }
    with: { provider: openai, model: gpt-4o-mini, api_key_env: OPENAI_API_KEY, prompt: "Answer '{{inputs.query}}' as JSON {answer} from {{hits}}" }
  - id: verified
    type: guard
    depends_on: [answer]
    with:
      from: answer
      schema:
        type: object
        required: [answer]
        properties: { answer: { type: string, minLength: 4 } }
outputs:
  answer: { node: verified, pointer: /answer }
```

- **Node policies**: `depends_on`, `join: all | any`, `when` (`node` or `input`, optional RFC 6901 `pointer`, and `equals` / `not_equals` / `contains` / `starts_with` / `ends_with` / `is_empty` / `in` / `exists` / `gt` / `gte` / `lt` / `lte`), `cache: true`, `timeout_ms`, `retry` (`max_attempts`, `backoff_ms`, `max_backoff_ms`), `on_error` (`policy: fail | fallback`, `fallback`).
- **Offline `.eval.yaml` suites**: Declare `workflow`, optional `share_cache: true`, suite-wide `defaults` (`inputs`, `mocks`), and `cases` with optional `matrix` Cartesian sweeps (`{{matrix.<axis>}}`), `inputs`, per-node `mocks` (`output`, `failure`, `usage`, `duration_ms`), and `expect` (`succeeded`, `budget_exceeded`, `max_total_tokens`, `max_duration_ms`, `fallbacks_used`, `node_status`, `node_fallback`, `outputs`). Filter cases via `-filter <substring>` or `runtime.eval(..., { filter })`.

## Built-in node types

| Type | WASM | Purpose & key `with` options |
| --- | --- | --- |
| `template` | Zero-hop | `{{node_id}}` / `{{inputs.key}}` / `{{vars.key}}` substitution (`template`, `vars`, `strict`, `trim`) |
| `json` | Zero-hop | RFC 6901 pointer extraction or object merge (`from`, `pointer`, `merge`, `stringify`, `raw`) |
| `extract` | Zero-hop | Structured JSON, fenced block, delimiter & line extractor (`from` or `text`, `mode: json\|fenced\|between\|lines`, `language`, `start`/`end`, `occurrence`, `index`, `strip`) |
| `map` | Zero-hop | JSON array filter, sort, slice & projection (`from`, `pointer`, `where`, `sort_by`, `order`, `offset`, `limit`, `select`/`extract_pointer`/`template`, `join_separator`, `max_bytes`) |
| `guard` | Zero-hop | Policy, format & recursive JSON Schema assertion (`from`, `not_empty`, `contains`, `forbid`, `max_bytes`, `format`, `schema`) |
| `coalesce` | Zero-hop | Branch selector for `join: any` diamonds (`prefer`, `default`, `require_non_empty`, `format`) |
| `rank` | Zero-hop | Top-K vector (`cosine`, `dot`, `euclidean`) & lexical (`bm25`, `jaccard`) retrieval (`query`/`query_from`, `candidates`/`candidates_from`, `top_k`, `min_score`) |
| `switch` | Zero-hop | Categorical mapper (`on` or `from` + `pointer`, `cases`, `default`, `case_sensitive`, `format`) |
| `chunk` | Zero-hop | UTF-8 & Markdown splitter (`text` or `from` + `pointer`, `strategy: fixed\|sentences\|paragraphs\|markdown`, `max_chars`, `overlap`, `max_chunks`) |
| `aggregate` | Zero-hop | Multi-branch reducer & consensus (`op: collect\|concat\|flatten\|merge\|stats\|vote`, `sources`/`from`, `value_pointer`, `dedupe_pointer`, `limit`) |
| `http` | Worker / native | HTTP/HTTPS requests (`url`, `method`, `headers`, `body`, `max_bytes`; auth headers use `env:VAR`) |
| `embed` | Worker / native | `/v1/embeddings` vector generation with L2 normalization & token usage (`model`, `input`, `api_key_env`, `dimensions`) |
| `llm` | Worker / native | OpenAI & Anthropic streaming, structured outputs & tools (`provider`, `model`, `prompt`, `system`, `api_key_env`, `response_format`, `tools`) |
| `shell` | Opt-in | `sh -c <command>` with direct dependencies' outputs passed as JSON on `stdin` (trusted workflows only) |

## Layout

| Path | Purpose |
| --- | --- |
| `src/main.zig` | CLI (`validate`, `run`, `graph`, `plan`, `eval`, `worker`) and executor registration |
| `src/root.zig` | Public Zig library module entry point |
| `src/dag.zig` | Standalone graph validation and topological ordering |
| `src/yaml.zig` | Strict YAML decoder on compiled-in `libyaml` |
| `src/workflow.zig` | Workflow, `budget`, `inputs`, `outputs`, `when` & policy schema decoder |
| `src/Scheduler.zig` | Sans-I/O DAG state machine, budget/retry/branching engine & checkpoint codec |
| `src/Cache.zig` | Sans-I/O SHA-256 node memoization store |
| `src/Engine.zig` | Concurrent `std.Io` native runner |
| `src/eval_runner.zig` | Offline `.eval.yaml` parser, mock executor, assertion engine & reporters |
| `src/graph_export.zig` | Sans-I/O DAG exporter (`mermaid`, `dot`, `json`) |
| `src/plan_export.zig` | Sans-I/O topological wave planner (`text`, `json`) |
| `src/Trace.zig` | Lock-free Chrome Trace Event (`chrome://tracing` / Perfetto) collector |
| `src/Executor.zig` | Pluggable node interface, `ChunkSink` & `Usage` |
| `src/executor/*` | Built-in node executors |
| `src/http_transport.zig` | Mockable HTTP & environment secret transport |
| `src/protocol.zig`, `src/ws.zig` | Multiplexed worker wire protocol & RFC 6455 WebSocket engine |
| `src/Worker.zig`, `src/WorkerClient.zig` | WebSocket worker server & client pool |
| `src/wasm.zig` | `wasm32-wasi` reactor C-ABI |
| `src/Logger.zig` | Structured JSON/key-value logger |
| `examples/` | Runnable reference workflows and `.eval.yaml` suite |
| `web/` | Browser ESM SDK (`dagobert.js`, `dagobert.d.ts`, `web-worker.js`, `demo.html`, `test.mjs`) |
| `.specify/` | Spec Kit templates and [constitution](.specify/memory/constitution.md) |

## Development

Follow `.specify/memory/constitution.md` and run `make check` (ThreadSanitizer tests, `wasm32` build, `zig fmt --check`) before merging.
