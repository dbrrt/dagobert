# Dagobert

A standalone LLM & DAG workflow orchestration platform in Zig 0.16, targeting both single-binary native execution and zero-dependency browser/worker WebAssembly (`dagobert.wasm`).

## Highlights

- **Validate before running**: Workflows, declarative token `budget` ceilings (`max_input_tokens`, `max_output_tokens`, `max_total_tokens`), typed `inputs` schemas & runtime bindings, declared `outputs` projections, `{{inputs.<key>}}` placeholders, string & numeric `when` predicates (`equals`, `not_equals`, `contains`, `in`, `exists`, `gt`, `gte`, `lt`, `lte`), recursive JSON Schema `guard` contracts, DAG topology, cycles, node policies (`timeout_ms`, `retry`, `join`, `cache`), worker capabilities, and every node's `with` options are strictly checked upfront with zero side effects. Unknown fields are errors.
- **Deterministic sans-I/O scheduler, token budgets & SHA-256 memoization**: `src/Scheduler.zig` and `src/Cache.zig` drive identical bounded-concurrency execution, token budget enforcement (halting pending dispatches when cumulative run usage exceeds `budget:` while charging zero tokens for `cache: true` hits), structured `when` conditional branching with RFC 6901 JSON Pointers, `join: any` diamond convergence, per-node timeouts, capped exponential-backoff retries, downstream-only failure skipping, cancelation, declared workflow `outputs`, and atomic incremental JSON checkpoint/resume in native `std.Io` and in-browser `wasm32`.
- **Zero-hop portable WASM + authenticated multiplexed workers**: Portable nodes (`template`, `json`, `guard`, `coalesce`, `rank`, `switch`, `chunk`, `aggregate`) execute directly inside `dagobert.wasm` in microseconds—including UTF-8/heading-aware Markdown chunking, Top-K cosine/dot/euclidean vector similarity, BM25/Jaccard lexical retrieval, multi-branch deduplicating `aggregate` (`flatten`, `stats`, `vote`, `concat`, `merge`), and recursive JSON Schema validation—while external nodes (`llm`, `embed`, `http`, `shell`, or custom JS handlers) multiplex concurrently over browser `MessagePort` Web Workers and authenticated persistent RFC 6455 `WebSocket` worker pools (`dagobert worker` + `dagobert run -worker ws://...`).
- **Offline CI evaluation suites, dry-run wave planner & Chrome traces**: `dagobert eval` (and `runtime.eval()` in WASM) runs declarative `.eval.yaml` regression suites offline with deterministic node `mocks`, optional cross-case `share_cache`, and assertions over `succeeded`, `budget_exceeded`, `max_total_tokens`, `node_status`, and projected `outputs`; `dagobert plan` (`runtime.plan()`) computes parallel execution waves and statically predicts `run`, `seeded`, `cached`, `skip_condition`, and `conditional` actions; static DAGs export via `dagobert graph -format mermaid|dot|json`; runs emit sanitized Chrome/Perfetto timelines via `-trace trace.json`; secrets resolve exclusively from environment variables; and untrusted node outputs are never interpolated into shell commands.

## Quick start

Requires Zig 0.16 (`build.zig.zon`) on Linux or macOS. The first build fetches `libyaml` 0.2.7 and compiles it directly into both native and `wasm32` artifacts.

```sh
make build
./bin/dagobert validate examples/portable-pipeline.yaml
./bin/dagobert validate examples/resilient-pipeline.yaml
./bin/dagobert validate -input query="Check status of payment #4821" examples/conditional-router.yaml
./bin/dagobert validate -input query="How do token budgets protect DAG runs?" examples/hybrid-chunk-rag.yaml
./bin/dagobert eval examples/hybrid-chunk-rag.eval.yaml
./bin/dagobert plan -input query="How does WASM zero-hop scheduling work?" examples/semantic-rag.yaml
./bin/dagobert graph -format mermaid examples/hybrid-chunk-rag.yaml
./bin/dagobert run \
  -input query="How do token budgets halt pending dispatches?" \
  -outputs-only \
  examples/hybrid-chunk-rag.yaml
./bin/dagobert run -concurrency 4 -checkpoint run.cp.json -trace run.trace.json examples/portable-pipeline.yaml
./bin/dagobert run -resume run.cp.json examples/portable-pipeline.yaml
```

When `-checkpoint <path>` is given, every succeeded node immediately updates `<path>` atomically via temp-file write-and-rename so interrupted runs resume cleanly without repeating completed work. When `-cache <path>` is given, succeeded `cache: true` nodes are memoized by canonical SHA-256 key (`node.type`, sorted `with`, resolved upstream inputs, and all `workflow_inputs`, so changing any workflow input invalidates every cached node) and written atomically on completion so repeat runs skip redundant LLM/embedding calls. When `-outputs <path>` or `-outputs-only` is given, declared top-level `outputs:` projections are written as a JSON object. When `-trace <path>` is given, `dagobert run` writes a Chrome Trace Event Format (`chrome://tracing` / Perfetto) timeline atomically on completion without recording prompts, outputs, or secrets. Results are printed to `stdout` as JSON, and structured logs go to `stderr`.

### Serving & connecting authenticated WebSocket workers

```sh
# Exposes template, json, guard, coalesce, rank, switch, chunk, aggregate, http, embed,
# and llm over multiplexed WebSockets with constant-time bearer token auth and optional
# Origin allowlisting (add --allow-shell only in trusted environments):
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
const evalReport = runtime.eval(workflowYaml, suiteYaml);
const report = await runtime.run(workflowYaml, {
  pool,
  inputs: { query: "How does WASM scheduling work?", audience: "engineer" },
  cache: sessionCache,
  trace: true,
  concurrency: 4,
  onEvent: (ev) => console.log(ev),
});
console.log(evalReport.passed, report.outputs, report.budgetExceeded, report.cached);
```

Run `make test-web` to execute the end-to-end WASM + `MessagePort` + live loopback `dagobert worker` integration suite, or serve the repository root over HTTP and open `web/demo.html`.

## Token budgets, numeric branching, chunking, aggregation & schema guards

Workflows can declare top-level token `budget:` ceilings (`max_input_tokens`, `max_output_tokens`, `max_total_tokens`), typed `inputs:` (`string`, `integer`, `number`, `boolean`, `json`), and `outputs:` projections (`node`, optional RFC 6901 `pointer`, `default`, `optional`). Nodes support `cache: true`, `when` predicates (`node` or `input`, optional RFC 6901 `pointer`, and `equals` / `not_equals` / `contains` / `in` / `exists` / `gt` / `gte` / `lt` / `lte`), `join: all | any`, `timeout_ms`, and `retry`:

```yaml
budget:
  max_input_tokens: 4000
  max_output_tokens: 1500
  max_total_tokens: 5000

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

  - id: chunks
    type: chunk
    cache: true
    with:
      strategy: markdown
      max_chars: 320
      id_prefix: sec
      text: |
        # Architecture
        ## Scheduler
        Scheduler.zig enforces token budgets and numeric when thresholds sans-I/O.
        ## WebAssembly
        dagobert.wasm runs chunk, rank, aggregate, switch, and guard zero-hop.

  - id: bm25_hits
    type: rank
    cache: true
    depends_on: [chunks]
    with:
      metric: bm25
      query: "{{inputs.query}}"
      candidates_from: chunks
      top_k: 2
      output_format: results

  - id: jaccard_hits
    type: rank
    cache: true
    depends_on: [chunks]
    with:
      metric: jaccard
      query: "{{inputs.query}}"
      candidates_from: chunks
      top_k: 2
      output_format: results

  - id: merged_hits
    type: aggregate
    cache: true
    depends_on: [bm25_hits, jaccard_hits]
    with:
      op: flatten
      sources: [bm25_hits, jaccard_hits]
      dedupe_pointer: /id

  - id: score_stats
    type: aggregate
    cache: true
    depends_on: [merged_hits]
    with:
      op: stats
      from: merged_hits
      value_pointer: /score

  - id: answer
    type: llm
    depends_on: [persona, merged_hits, score_stats]
    when:
      node: score_stats
      pointer: /max
      gte: 0.05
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
      prompt: "Answer '{{inputs.query}}' as JSON {answer,confidence} from: {{merged_hits}}"

  - id: verified
    type: guard
    depends_on: [answer]
    with:
      from: answer
      schema:
        type: object
        required: [answer, confidence]
        additionalProperties: false
        properties:
          answer: { type: string, minLength: 8 }
          confidence: { type: number, minimum: 0.0, maximum: 1.0 }

outputs:
  top_chunk_id:
    node: merged_hits
    pointer: /0/id
  response:
    node: verified
    pointer: /answer
```

### Declarative offline evaluation suites (`dagobert eval` & `runtime.eval()`)

`.eval.yaml` suites mock non-portable nodes (`llm`, `embed`, `http`, `shell`) offline with zero API keys or network calls and exit `1` in CI when any expectation fails (see `examples/hybrid-chunk-rag.eval.yaml`):

```yaml
name: rag-regression-suite
workflow: hybrid-chunk-rag.yaml
share_cache: true
cases:
  - name: grounded-budget-answer
    inputs:
      query: "How do token budgets halt pending dispatches?"
      audience: executive
      mode: llm
    mocks:
      llm_synth:
        output:
          status: grounded
          mode: llm
          answer: "Token budgets halt pending dispatches in Scheduler.zig."
          confidence: 0.94
          citations: 2
        usage:
          input_tokens: 240
          output_tokens: 55
    expect:
      succeeded: true
      budget_exceeded: false
      max_total_tokens: 350
      node_status:
        verified_answer: succeeded
      outputs:
        status: grounded
        confidence: { gte: 0.9 }
```

## Built-in node types

| Type | Runs in WASM | Purpose & `with` options |
| --- | --- | --- |
| `template` | Yes (zero-hop) | Deterministic `{{node_id}}` / `{{inputs.key}}` / `{{vars.key}}` substitution (`template`, optional `vars`, `strict`, `trim`) |
| `json` | Yes (zero-hop) | RFC 6901 JSON Pointer extraction or object merge (`pointer`, `from`, `merge`, `stringify`, `raw`) |
| `guard` | Yes (zero-hop) | Output policy, format & recursive JSON Schema assertion (`from`, `not_empty`, `contains`, `forbid`, `max_bytes`, `format`, `schema`) |
| `coalesce` | Yes (zero-hop) | Deterministic branch merge for `join: any` diamonds (`prefer`, `default`, `require_non_empty`, `format`) |
| `rank` | Yes (zero-hop) | Top-K vector (`cosine`, `dot`, `euclidean`) & lexical (`bm25`, `jaccard`) similarity retrieval (`metric`, `query` / `query_from`, `candidates` / `candidates_from`, `top_k`, `min_score`, `output_format`, RFC 6901 pointers) |
| `switch` | Yes (zero-hop) | Multi-way categorical value & JSON mapper (`on` or `from` + optional RFC 6901 `pointer`, `cases`, `default`, `case_sensitive`, `trim`, `format`) |
| `chunk` | Yes (zero-hop) | UTF-8 & Markdown document splitter (`text` or `from` + optional `pointer`, `strategy: fixed \| sentences \| paragraphs \| markdown`, `max_chars`, `overlap`, `max_chunks`, `id_prefix`, `trim`, `output_format: chunks \| strings`) |
| `aggregate` | Yes (zero-hop) | Multi-branch reducer, deduplicator & majority-vote consensus (`op: collect \| concat \| flatten \| merge \| stats \| vote`, `sources` / `from`, `value_pointer`, `dedupe`, `dedupe_pointer`, `separator`, `keyed`, `limit`, `trim`) |
| `http` | Via worker / native | HTTP/HTTPS requests (`url`, `method`, `headers`, `body`, `max_bytes`; sensitive headers require `env:VAR`) |
| `embed` | Via worker / native | Vector embeddings via `/v1/embeddings` with optional L2 normalization & token accounting (`model`, `input`, `api_key_env`, `endpoint`, `dimensions`, `normalize`, `output_format`) |
| `llm` | Via worker / native | OpenAI & Anthropic SSE streaming, structured outputs & tool calling (`provider`, `model`, `prompt`, `system`, `api_key_env`, `endpoint`, `temperature`, `max_tokens`, `stream`, `response_format`, `tools`, `tool_choice`) |
| `shell` | Opt-in worker / native | Runs `sh -c <command>` with direct dependencies' outputs passed as JSON on `stdin` |

Workflows with `shell` nodes execute commands with your permissions—only run files you trust.

## Layout

| Path | Purpose |
| --- | --- |
| `src/main.zig` | CLI (`validate`, `run`, `graph`, `plan`, `eval`, `worker`) and node type registration |
| `src/root.zig` | Public Zig library module entry point |
| `src/dag.zig` | Standalone graph validation and topological ordering |
| `src/yaml.zig` | Strict YAML decoding on top of compiled-in `libyaml` |
| `src/workflow.zig` | Declarative workflow, `budget`, typed `inputs`, declared `outputs`, `when` predicate & node policy schema decoder |
| `src/Scheduler.zig` | Deterministic sans-I/O DAG scheduler, token `budget` enforcement, `when`/`join` engine, output projection, retry engine, and checkpoint codec |
| `src/Cache.zig` | Sans-I/O content-addressed SHA-256 node memoization store & deterministic JSON codec |
| `src/Engine.zig` | Concurrent `std.Io` native workflow runner |
| `src/eval_runner.zig` | Declarative offline `.eval.yaml` parser, deterministic mock executor, assertion engine, and `text`/`json` reporters |
| `src/graph_export.zig` | Sans-I/O static DAG exporter (`mermaid`, `dot`, `json`) |
| `src/plan_export.zig` | Sans-I/O dry-run topological wave planner (`text`, `json`) & static action predictor |
| `src/Trace.zig` | Single-owner lock-free Chrome Trace Event (`chrome://tracing` / Perfetto) collector |
| `src/Executor.zig` | Pluggable node interface, streaming `ChunkSink`, and `Usage` |
| `src/executor/*` | Built-in node executors (`shell`, `template`, `json`, `guard`, `coalesce`, `rank`, `switch`, `chunk`, `aggregate`, `http`, `embed`, `llm`) |
| `src/http_transport.zig` | Offline-mockable HTTP & environment secret transport |
| `src/protocol.zig` | Multiplexed client/worker wire protocol codec |
| `src/ws.zig` | Zero-dependency RFC 6455 WebSocket handshake, auth & frame engine |
| `src/Worker.zig` | Multiplexed concurrent WebSocket worker server with heartbeats & timeouts |
| `src/WorkerClient.zig` | Native multiplexed WebSocket worker pool & `Executor` adapter |
| `src/wasm.zig` | `wasm32-wasi` reactor C-ABI (`dagobert_validate`, `dagobert_graph`, `dagobert_plan`, `dagobert_eval`, `dagobert_session_*`) |
| `src/Logger.zig` | Structured JSON/key-value logging |
| `examples/` | Reference workflows (`portable-pipeline`, `resilient-pipeline`, `conditional-router`, `semantic-rag`, `hybrid-chunk-rag`) and `.eval.yaml` suite |
| `web/` | Standalone browser ESM runtime (`dagobert.js`, `dagobert.d.ts`, `web-worker.js`, `demo.html`, `test.mjs`) |
| `.specify/` | Spec Kit templates, scripts, and [constitution](.specify/memory/constitution.md) |

## Developing features

This project follows [Spec Kit](https://github.com/github/spec-kit) and the [Dagobert Constitution](.specify/memory/constitution.md). Always run `make check` (ThreadSanitizer test suite, `wasm32` build verification, and `zig fmt --check`) before merging.
