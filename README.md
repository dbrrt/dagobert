<h1 align="center">Dagobert</h1>

<p align="center">
<b>Declarative LLM and DAG workflow runner for native binaries and WebAssembly, written in Zig.</b>
</p>

<p align="center">
  <a href="https://ziglang.org/download/"><img alt="Zig 0.16.0" src="https://img.shields.io/badge/zig-0.16.0-f7a41d.svg" /></a>
  <a href="https://github.com/dbrrt/dagobert/actions/workflows/ci.yml"><img alt="tests" src="https://img.shields.io/github/actions/workflow/status/dbrrt/dagobert/ci.yml?branch=main&label=tests" /></a>
</p>

<p align="center">
<a href="#install">Install</a> ·
<a href="#features">Features</a> ·
<a href="#quick-start">Quick start</a> ·
<a href="#usage">Usage</a> ·
<a href="#build-from-source">Build from source</a> ·
<a href="#security">Security</a>
</p>

<p align="center">
  <img src="assets/console.png" alt="Dagobert WebAssembly studio and worker console" width="880" />
</p>

```yaml
name: ask-docs
budget: { max_total_tokens: 4000, max_duration_ms: 10000 }
inputs:
  query: { type: string, required: true }
nodes:
  - id: chunks
    type: chunk
    cache: true
    with: { strategy: markdown, max_chars: 300, text: "# Budgets\nRuns stop when token limits are reached." }
  - id: hits
    type: rank
    depends_on: [chunks]
    with: { metric: bm25, query: "{{inputs.query}}", candidates_from: chunks, top_k: 2 }
  - id: answer
    type: llm
    depends_on: [hits]
    retry: { max_attempts: 3, backoff_ms: 250 }
    with: { provider: openai, model: gpt-4o-mini, api_key_env: OPENAI_API_KEY, prompt: "Answer '{{inputs.query}}' from {{hits}}" }
outputs:
  answer: { node: answer }
```

## Install

Zig 0.16.0 is required.

```bash
zig fetch --save git+https://github.com/dbrrt/dagobert.git
```

```zig
const dagobert_dep = b.dependency("dagobert", .{
    .target = target,
    .optimize = optimize,
});
exe.root_module.addImport("dagobert", dagobert_dep.module("dagobert"));
```

A checkout can use `.dagobert = .{ .path = "../dagobert" }` instead of a fetch.

## Features

- Validates inputs, outputs, budgets, JSON Schemas, node options, and dependency cycles before any node runs.
- Enforces token and duration budgets, bounded concurrency, conditional `when` branches, retries, fallbacks, checkpoints, and content-addressed caching.
- Runs ten portable data and retrieval nodes in memory inside `dagobert.wasm` with no external dependencies.
- Streams `llm`, `embed`, `http`, and custom handlers across Web Workers or authenticated `dagobert worker` pools.
- Runs offline `.eval.yaml` regression suites with mocked outputs, matrix sweeps, and token assertions in CI.
- Exports execution wave plans, Mermaid and Graphviz graphs, and Chrome Trace timelines.

## Quick start

Four steps build the native binary and WebAssembly bundle, run an offline workflow and regression suite, and open the browser console.

Build `bin/dagobert` and `bin/dagobert.wasm`:

```bash
make build
```

Run an offline chunked-retrieval workflow:

```bash
./bin/dagobert run -input query="How do token budgets protect DAG runs?" -outputs-only examples/hybrid-chunk-rag.yaml
```

Run an offline `.eval.yaml` regression suite:

```bash
./bin/dagobert eval examples/resilient-extract-map.eval.yaml
```

Serve the repository root and open `http://127.0.0.1:8080/web/demo.html`:

```bash
python3 -m http.server 8080
```

## Usage

Run a workflow in the browser or Node.js 20+ through `dagobert.wasm`:

```js
import { Dagobert, WorkerPool } from "./web/dagobert.js";

const runtime = await Dagobert.load("/bin/dagobert.wasm");
const pool = new WorkerPool();
await pool.connectWebSocket("ws://127.0.0.1:7070", { token: process.env.DAGOBERT_TOKEN });

const plan = runtime.plan(workflowYaml, { capabilities: pool.capabilities(), inputs });
const report = await runtime.run(workflowYaml, { pool, inputs, cache: true, trace: true });
```

Start an authenticated remote worker and dispatch a workflow to it:

```bash
DAGOBERT_TOKEN=... ./bin/dagobert worker -listen 127.0.0.1:7070 -auth-env DAGOBERT_TOKEN
DAGOBERT_TOKEN=... ./bin/dagobert run -worker ws://127.0.0.1:7070 -worker-auth-env DAGOBERT_TOKEN examples/resilient-pipeline.yaml
```

See [`examples/`](examples/) for complete workflows and `.eval.yaml` suites.

| Name | What it does |
| --- | --- |
| `dagobert validate <workflow.yaml>` | Checks schema, inputs, capabilities, and dependency cycles without running nodes |
| `dagobert plan <workflow.yaml>` | Prints predicted execution waves, cache hits, and conditional branches (`text` or `json`) |
| `dagobert graph <workflow.yaml>` | Exports the workflow graph as `mermaid`, `dot`, or `json` |
| `dagobert run <workflow.yaml>` | Executes the workflow with optional `-cache`, `-checkpoint`, `-resume`, `-outputs-only`, and `-trace` |
| `dagobert eval <suite.yaml>` | Runs mocked offline regression cases with optional `-filter` and `-format json` |
| `dagobert worker` | Serves remote node execution with optional `-listen`, `-concurrency`, `-auth-env`, and `-allow-origin` |

The first ten node types run directly inside `dagobert.wasm` and natively; `http`, `embed`, `llm`, and `shell` run natively or on a worker.

| Name | What it does |
| --- | --- |
| `template` | Substitutes `{{node_id}}`, `{{inputs.key}}`, and `{{vars.key}}` placeholders |
| `json` | Extracts values by JSON Pointer or merges dependency objects |
| `extract` | Pulls structured JSON, fenced blocks, delimited spans, or lines out of text |
| `map` | Filters, sorts, slices, and projects JSON arrays |
| `guard` | Asserts non-empty output, forbidden substrings, byte limits, formats, and JSON Schemas |
| `coalesce` | Picks the first available result across `join: any` branches |
| `rank` | Scores top-K candidates with `cosine`, `dot`, `euclidean`, `bm25`, or `jaccard` |
| `switch` | Maps an input or JSON Pointer value across named cases and a default |
| `chunk` | Splits UTF-8 or Markdown documents by fixed size, sentences, paragraphs, or headings |
| `aggregate` | Reduces branches with `collect`, `concat`, `flatten`, `merge`, `stats`, or majority `vote` |
| `http` | Sends HTTP or HTTPS requests with `env:VAR` header expansion |
| `embed` | Generates normalized `/v1/embeddings` vectors and records token usage |
| `llm` | Streams OpenAI and Anthropic completions, structured JSON outputs, and tool calls |
| `shell` | Runs `sh -c <command>` with direct dependencies passed as JSON on standard input |

## Build from source

Run these in a checkout, or run `make check` and `make test-web` to verify both native and WebAssembly builds.

| Task | Description |
| --- | --- |
| `zig build -Doptimize=ReleaseSafe` | Builds `zig-out/bin/dagobert` |
| `zig build wasm` | Builds standalone `dagobert.wasm` for browsers and Web Workers |
| `zig build test` | Runs the test suite under ThreadSanitizer |
| `zig build test -Dtest-filter="<name>"` | Runs tests whose name contains `<name>` |
| `zig build run -- <args>` | Builds and runs `dagobert` with `<args>` |

## Security

The `shell` node and `dagobert worker -allow-shell` run arbitrary host commands when given untrusted workflows; leave `-allow-shell` off on shared workers and reference secrets via `api_key_env` or `env:VAR` headers rather than putting keys in YAML.
