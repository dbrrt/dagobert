// End-to-end integration suite for dagobert.wasm, the browser SDK (web/dagobert.js),
// MessagePort Web Workers (web/web-worker.js), and a live loopback `dagobert worker`.
//
// Run with Node 20+:
//   node web/test.mjs

import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import { Dagobert, DagobertError, WorkerPool } from "./dagobert.js";
import { serveWorkerPort } from "./web-worker.js";

const execFileAsync = promisify(execFile);

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, "..");
const wasmPath = path.join(repoRoot, "bin", "dagobert.wasm");
const nativeBinPath = path.join(repoRoot, "bin", "dagobert");

async function loadRuntime() {
  const bytes = await readFile(wasmPath);
  return Dagobert.load(bytes);
}

function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
    srv.on("error", reject);
  });
}

test("validates workflows inside WASM and rejects invalid schemas, cycles, and missing capabilities", async () => {
  const runtime = await loadRuntime();
  const portableYaml = await readFile(
    path.join(repoRoot, "examples", "portable-pipeline.yaml"),
    "utf8",
  );

  const summary = runtime.validate(portableYaml);
  assert.equal(summary.name, "portable-pipeline");
  assert.equal(summary.nodes.length, 6);
  assert.ok(summary.nodes.every((n) => n.execution === "local"));

  // Unknown top-level or node field is rejected per Principle I.
  assert.throws(
    () =>
      runtime.validate(`
name: typo
unexpected: true
nodes:
  - id: a
    type: template
    with:
      template: hi
`),
    DagobertError,
  );

  // Cycles are rejected before running.
  assert.throws(
    () =>
      runtime.validate(`
name: cyclic
nodes:
  - id: a
    type: template
    depends_on: [b]
    with:
      template: hi
  - id: b
    type: template
    depends_on: [a]
    with:
      template: there
`),
    /cycle/i,
  );

  // Missing worker capability is rejected when capabilities are supplied.
  assert.throws(
    () =>
      runtime.validate(
        `
name: needs-llm
nodes:
  - id: ask
    type: llm
    with:
      model: gpt-4o-mini
      prompt: hello
`,
        { capabilities: ["http"] },
      ),
    /requires worker capability "llm"/,
  );
});

test("executes portable-pipeline.yaml zero-hop inside WASM without workers", async () => {
  const runtime = await loadRuntime();
  const portableYaml = await readFile(
    path.join(repoRoot, "examples", "portable-pipeline.yaml"),
    "utf8",
  );

  const events = [];
  const report = await runtime.run(portableYaml, {
    onEvent: (ev) => events.push(ev),
  });

  assert.equal(report.succeeded, true);
  assert.equal(report.failed, 0);
  assert.equal(report.skipped, 0);
  assert.equal(report.canceled, false);

  const byNode = Object.fromEntries(report.results.map((r) => [r.node, r]));
  assert.equal(byNode.project_name.output, "Dagobert");
  assert.match(byNode.summary.output, /^Dagobert verified payload: \{.*\}$/);
  assert.ok(
    events.filter((e) => e.type === "node_succeeded").every((e) => e.execution === "local"),
  );
});

test("multiplexes MessagePort Web Worker tasks, streams chunks, aggregates usage, and resumes checkpoints", async () => {
  const runtime = await loadRuntime();
  const channel = new MessageChannel();

  let workerCalls = 0;
  serveWorkerPort(channel.port1, {
    concurrency: 4,
    handlers: {
      llm: async (req, { emitChunk }) => {
        workerCalls += 1;
        const prompt = req.inputs[0]?.output ?? String(req.with.prompt ?? "");
        emitChunk("Zig ");
        emitChunk("WASM ");
        emitChunk("orchestrated");
        return {
          output: `Zig WASM orchestrated (${prompt})`,
          usage: { model: String(req.with.model), input_tokens: 14, output_tokens: 6 },
        };
      },
    },
  });

  const pool = new WorkerPool();
  await pool.attachPort(channel.port2);

  const workflowYaml = `
name: hybrid-messageport
nodes:
  - id: prompt
    type: template
    with:
      template: "Topic={{vars.topic}}"
      vars:
        topic: sans-io
  - id: generate
    type: llm
    depends_on: [prompt]
    with:
      model: mock-gpt
      prompt: "{{prompt}}"
  - id: check
    type: guard
    depends_on: [generate]
    with:
      not_empty: true
      contains: "Topic=sans-io"
`;

  const chunks = [];
  let latestCheckpoint = [];
  try {
    const report = await runtime.run(workflowYaml, {
      pool,
      onEvent: (ev) => {
        if (ev.type === "node_chunk") chunks.push(ev.delta);
      },
      onCheckpoint: (cp) => {
        latestCheckpoint = cp;
      },
    });

    assert.equal(report.succeeded, true);
    assert.deepEqual(chunks, ["Zig ", "WASM ", "orchestrated"]);
    assert.equal(report.totalInputTokens, 14);
    assert.equal(report.totalOutputTokens, 6);
    assert.equal(workerCalls, 1);
    assert.equal(latestCheckpoint.length, 3);

    // Resume from partial checkpoint (first two nodes succeeded): worker should NOT be called again!
    const partialCheckpoint = latestCheckpoint.filter((r) => r.node !== "check");
    const resumed = await runtime.run(workflowYaml, {
      pool,
      resumeFrom: partialCheckpoint,
    });
    assert.equal(resumed.succeeded, true);
    assert.equal(workerCalls, 1);
    assert.equal(resumed.totalInputTokens, 14);
    assert.equal(resumed.totalOutputTokens, 6);
  } finally {
    pool.close();
    channel.port1.close();
  }
});

test("propagates AbortSignal cancelation to in-flight MessagePort worker tasks", async () => {
  const runtime = await loadRuntime();
  const channel = new MessageChannel();

  let workerAborted = false;
  let notifyStarted;
  const startedPromise = new Promise((resolve) => {
    notifyStarted = resolve;
  });

  serveWorkerPort(channel.port1, {
    concurrency: 2,
    handlers: {
      slow_task: async (_req, { signal }) => {
        notifyStarted();
        await new Promise((resolve) => {
          signal.addEventListener(
            "abort",
            () => {
              workerAborted = true;
              resolve();
            },
            { once: true },
          );
        });
        return "unreachable";
      },
    },
  });

  const pool = new WorkerPool();
  await pool.attachPort(channel.port2);
  const controller = new AbortController();

  try {
    const runPromise = runtime.run(
      `
name: cancel-demo
nodes:
  - id: hang
    type: slow_task
  - id: after
    type: template
    depends_on: [hang]
    with:
      template: "{{hang}}"
`,
      { pool, signal: controller.signal },
    );

    await startedPromise;
    controller.abort();
    const report = await runPromise;

    // Wait one tick for MessagePort cancel delivery.
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(report.canceled, true);
    assert.equal(report.succeeded, false);
    assert.equal(workerAborted, true);
    const byNode = Object.fromEntries(report.results.map((r) => [r.node, r]));
    assert.equal(byNode.hang.status, "failed");
    assert.equal(byNode.hang.error, "canceled");
    assert.equal(byNode.after.status, "skipped");
  } finally {
    pool.close();
    channel.port1.close();
  }
});

test("orchestrates hybrid WASM + live native `dagobert worker` over multiplexed WebSocket", async () => {
  const runtime = await loadRuntime();
  const port = await getFreePort();

  const child = spawn(
    nativeBinPath,
    ["worker", "-listen", `127.0.0.1:${port}`, "-concurrency", "4", "--allow-shell"],
    { stdio: ["ignore", "pipe", "pipe"] },
  );

  // Wait until the worker binds and accepts WebSocket connections.
  const pool = new WorkerPool();
  const url = `ws://127.0.0.1:${port}`;
  let connected = false;
  for (let attempt = 0; attempt < 40; attempt += 1) {
    try {
      await pool.connectWebSocket(url, { connectTimeoutMs: 500 });
      connected = true;
      break;
    } catch {
      await new Promise((r) => setTimeout(r, 50));
    }
  }
  assert.equal(connected, true, `failed to connect to native dagobert worker at ${url}`);

  try {
    for (const builtin of [
      "template",
      "json",
      "guard",
      "coalesce",
      "rank",
      "switch",
      "chunk",
      "aggregate",
      "extract",
      "map",
      "llm",
      "shell",
    ]) {
      assert.ok(pool.capabilities().includes(builtin), `expected worker capability "${builtin}"`);
    }

    const hybridYaml = `
name: wasm-plus-native-ws
nodes:
  - id: seed
    type: template
    with:
      template: "hello from wasm"
  - id: upper_a
    type: shell
    depends_on: [seed]
    with:
      command: "tr '[:lower:]' '[:upper:]'"
  - id: upper_b
    type: shell
    depends_on: [seed]
    with:
      command: "wc -c | tr -d '[:space:]'"
  - id: extract
    type: json
    depends_on: [upper_a]
    with:
      from: upper_a
      pointer: /SEED
  - id: report
    type: template
    depends_on: [extract, upper_b]
    with:
      template: "{{extract}} (bytes={{upper_b}})"
  - id: verify
    type: guard
    depends_on: [report]
    with:
      contains: "HELLO FROM WASM"
`;

    const report = await runtime.run(hybridYaml, { pool, concurrency: 4 });
    assert.equal(report.succeeded, true);
    const byNode = Object.fromEntries(report.results.map((r) => [r.node, r]));
    assert.equal(byNode.extract.output, "HELLO FROM WASM");
    assert.match(byNode.verify.output, /^HELLO FROM WASM \(bytes=\d+\)$/);

    // Also verify `rank` and `switch` execute remotely on `dagobert worker` when excluded from localTypes.
    const remoteRankSwitch = await runtime.run(
      `
name: remote-rank-switch
nodes:
  - id: route
    type: switch
    with:
      on: "wasm"
      cases:
        wasm: "webassembly zero hop"
      default: "other"
  - id: top_hit
    type: rank
    depends_on: [route]
    with:
      metric: bm25
      query_from: route
      top_k: 1
      output_format: top
      candidates:
        - { id: c1, text: "postgres relational database" }
        - { id: c2, text: "webassembly zero hop scheduler" }
outputs:
  winner:
    node: top_hit
    pointer: /id
`,
      {
        pool,
        localTypes: ["template", "json", "guard", "coalesce"],
      },
    );
    assert.equal(remoteRankSwitch.succeeded, true);
    assert.equal(remoteRankSwitch.outputs.winner, "c2");

    // Verify `chunk` and `aggregate` also execute remotely on `dagobert worker` when excluded from localTypes.
    const remoteChunkAgg = await runtime.run(
      `
name: remote-chunk-aggregate
nodes:
  - id: doc
    type: template
    with:
      template: "# Intro\\nAlpha paragraph.\\n\\n## Details\\nBeta paragraph."
  - id: parts
    type: chunk
    depends_on: [doc]
    with:
      from: doc
      strategy: markdown
      max_chars: 120
      id_prefix: md
  - id: combined
    type: aggregate
    depends_on: [parts]
    with:
      op: stats
      from: parts
      value_pointer: /end
outputs:
  chunk_count:
    node: combined
    pointer: /count
`,
      {
        pool,
        localTypes: ["template", "json", "guard", "coalesce", "rank", "switch"],
      },
    );
    assert.equal(remoteChunkAgg.succeeded, true);
    assert.equal(remoteChunkAgg.outputs.chunk_count, "2");

    // Verify `extract` and `map` also execute remotely on `dagobert worker` when excluded from localTypes.
    const remoteExtractMap = await runtime.run(
      `
name: remote-extract-map
nodes:
  - id: prose
    type: template
    with:
      template: 'Note: [{"id":"svc-b","p":2},{"id":"svc-a","p":1},{"id":"web","p":1}] end.'
  - id: items
    type: extract
    depends_on: [prose]
    with:
      from: prose
      mode: json
  - id: top_svc
    type: map
    depends_on: [items]
    with:
      from: items
      where:
        pointer: /id
        starts_with: "svc-"
      sort_by:
        pointer: /p
        order: asc
      template: "{{item.id}}:P{{item.p}}"
      join_separator: ","
outputs:
  summary: top_svc
`,
      {
        pool,
        localTypes: ["template", "json", "guard", "coalesce", "rank", "switch", "chunk", "aggregate"],
      },
    );
    assert.equal(remoteExtractMap.succeeded, true);
    assert.equal(remoteExtractMap.outputs.summary, "svc-a:P1,svc-b:P2");
  } finally {
    pool.close();
    child.kill("SIGTERM");
    await new Promise((resolve) => child.once("exit", resolve));
  }
});

test("validates resilient-pipeline.yaml and drives WASM retry backoff, timeout_ms, and token accumulation", async () => {
  const runtime = await loadRuntime();
  const resilientYaml = await readFile(
    path.join(repoRoot, "examples", "resilient-pipeline.yaml"),
    "utf8",
  );
  const summary = runtime.validate(resilientYaml, { capabilities: ["llm"] });
  assert.equal(summary.name, "resilient-pipeline");
  const analyzeSummary = summary.nodes.find((n) => n.id === "analyze");
  assert.equal(analyzeSummary.timeout_ms, 15000);
  assert.equal(analyzeSummary.max_attempts, 3);

  const channel = new MessageChannel();
  let calls = 0;
  serveWorkerPort(channel.port1, {
    concurrency: 2,
    handlers: {
      flaky: async () => {
        calls += 1;
        if (calls === 1) {
          // Hang past timeout_ms (35ms) on first attempt!
          await new Promise((r) => setTimeout(r, 150));
          return "too-late";
        }
        if (calls === 2) {
          return {
            failure: "upstream 503 unavailable",
            usage: { model: "mock-haiku", input_tokens: 10, output_tokens: 2 },
          };
        }
        return {
          output: '{"ok":true}',
          usage: { model: "mock-haiku", input_tokens: 10, output_tokens: 8 },
        };
      },
    },
  });

  const pool = new WorkerPool();
  await pool.attachPort(channel.port2);
  const retryEvents = [];

  try {
    const report = await runtime.run(
      `
name: retry-and-timeout
nodes:
  - id: call
    type: flaky
    timeout_ms: 35
    retry:
      max_attempts: 3
      backoff_ms: 15
      max_backoff_ms: 40
  - id: check
    type: guard
    depends_on: [call]
    with:
      format: json_object
`,
      {
        pool,
        onEvent: (ev) => {
          if (ev.type === "node_retrying") retryEvents.push(ev);
        },
      },
    );

    assert.equal(report.succeeded, true);
    assert.equal(calls, 3);
    assert.equal(retryEvents.length, 2);
    assert.equal(retryEvents[0].reason, "timed out after 35ms");
    assert.equal(retryEvents[0].delayMs, 15);
    assert.equal(retryEvents[1].reason, "upstream 503 unavailable");
    assert.equal(retryEvents[1].delayMs, 30);

    const byNode = Object.fromEntries(report.results.map((r) => [r.node, r]));
    assert.equal(byNode.call.attempts, 3);
    assert.equal(report.totalInputTokens, 20);
    assert.equal(report.totalOutputTokens, 10);
  } finally {
    pool.close();
    channel.port1.close();
  }
});

test("enforces bearer token authentication on native `dagobert worker -auth-env` over WebSocket", async () => {
  const runtime = await loadRuntime();
  const port = await getFreePort();
  const secretToken = "dagobert-test-secret-token-174";

  const child = spawn(
    nativeBinPath,
    [
      "worker",
      "-listen",
      `127.0.0.1:${port}`,
      "-concurrency",
      "2",
      "-auth-env",
      "DAGOBERT_TEST_WORKER_TOKEN",
      "--allow-shell",
    ],
    {
      stdio: ["ignore", "pipe", "pipe"],
      env: { ...process.env, DAGOBERT_TEST_WORKER_TOKEN: secretToken },
    },
  );

  const url = `ws://127.0.0.1:${port}`;
  // Wait for TCP port to bind before testing unauthenticated rejection.
  for (let attempt = 0; attempt < 40; attempt += 1) {
    const listening = await new Promise((resolve) => {
      const sock = net.connect(port, "127.0.0.1", () => {
        sock.destroy();
        resolve(true);
      });
      sock.on("error", () => resolve(false));
    });
    if (listening) break;
    await new Promise((r) => setTimeout(r, 40));
  }

  const pool = new WorkerPool();
  try {
    await assert.rejects(
      () => pool.connectWebSocket(url, { connectTimeoutMs: 1000 }),
      DagobertError,
    );
    await assert.rejects(
      () => pool.connectWebSocket(url, { token: "wrong-token", connectTimeoutMs: 1000 }),
      DagobertError,
    );

    await pool.connectWebSocket(url, { token: secretToken, connectTimeoutMs: 1500 });
    assert.ok(pool.capabilities().includes("shell"));

    const report = await runtime.run(
      `
name: authed-ws-run
nodes:
  - id: echo
    type: shell
    with:
      command: "printf 'authed-ok'"
`,
      { pool },
    );
    assert.equal(report.succeeded, true);
    assert.equal(report.results[0].output, "authed-ok");
  } finally {
    pool.close();
    child.kill("SIGTERM");
    await new Promise((resolve) => child.once("exit", resolve));
  }
});

test("persists atomic incremental CLI checkpoints and resumes without re-running completed nodes", async () => {
  const tmpDir = await mkdtemp(path.join(os.tmpdir(), "dagobert-cp-"));
  const counterFile = path.join(tmpDir, "count.txt");
  const flagFile = path.join(tmpDir, "ready.txt");
  const cpFile = path.join(tmpDir, "run.cp.json");
  const wfFile = path.join(tmpDir, "wf.yaml");

  await writeFile(
    wfFile,
    `name: incremental-cp-test
nodes:
  - id: step_one
    type: shell
    with:
      command: "echo x >> '${counterFile}' && printf 'first-done'"
  - id: gate
    type: shell
    depends_on: [step_one]
    with:
      command: "test -f '${flagFile}' && printf 'gate-open'"
`,
    "utf8",
  );

  try {
    // First run: `step_one` succeeds and is checkpointed atomically before `gate` fails!
    await assert.rejects(() =>
      execFileAsync(nativeBinPath, ["run", "-checkpoint", cpFile, wfFile]),
    );

    const savedCp = JSON.parse(await readFile(cpFile, "utf8"));
    assert.equal(savedCp.length, 1);
    assert.equal(savedCp[0].node, "step_one");
    assert.equal(savedCp[0].output, "first-done");

    // Unblock `gate` and resume from checkpoint: `step_one` must NOT execute a second time.
    await writeFile(flagFile, "ok", "utf8");
    const { stdout } = await execFileAsync(nativeBinPath, [
      "run",
      "-resume",
      cpFile,
      "-checkpoint",
      cpFile,
      wfFile,
    ]);
    const results = JSON.parse(stdout);
    assert.equal(results.length, 2);
    assert.equal(results[0].node, "step_one");
    assert.equal(results[0].output, "first-done");
    assert.equal(results[1].node, "gate");
    assert.equal(results[1].output, "gate-open");

    const countLines = (await readFile(counterFile, "utf8")).trim().split("\n");
    assert.equal(countLines.length, 1);
  } finally {
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test("validates typed workflow inputs upfront and propagates workflowInputs to WASM templates and workers", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: parameterized-pipeline
inputs:
  topic:
    type: string
    required: true
  max_items:
    type: integer
    default: 3
  verbose:
    type: boolean
    default: false
nodes:
  - id: brief
    type: template
    with:
      template: "Topic={{inputs.topic}} (max={{inputs.max_items}}, verbose={{inputs.verbose}})"
  - id: worker_step
    type: inspect_inputs
    depends_on: [brief]
    with:
      label: check
`;

  const summary = runtime.validate(wfYaml, {
    capabilities: ["inspect_inputs"],
    inputs: { topic: "Zig 0.16" },
  });
  assert.equal(summary.inputs.length, 3);
  assert.equal(summary.inputs[0].name, "topic");
  assert.equal(summary.inputs[0].required, true);

  // Missing required input, unknown input, and type mismatch are rejected upfront.
  assert.throws(
    () => runtime.validate(wfYaml, { capabilities: ["inspect_inputs"], inputs: {} }),
    /missing required workflow input "topic"/,
  );
  assert.throws(
    () =>
      runtime.validate(wfYaml, {
        capabilities: ["inspect_inputs"],
        inputs: { topic: "ok", bogus: 1 },
      }),
    /unknown workflow input "bogus"/,
  );
  assert.throws(
    () =>
      runtime.validate(wfYaml, {
        capabilities: ["inspect_inputs"],
        inputs: { topic: "ok", max_items: "not-an-int" },
      }),
    /integer/,
  );

  // Undeclared {{inputs.missing}} placeholder is rejected before running any node.
  assert.throws(
    () =>
      runtime.validate(`
name: bad-ref
inputs:
  topic: { type: string }
nodes:
  - id: a
    type: template
    with:
      template: "{{inputs.missing}}"
`),
    /unknown template input "\{\{inputs\.missing\}\}"/,
  );

  const channel = new MessageChannel();
  serveWorkerPort(channel.port1, {
    handlers: {
      inspect_inputs: async (req) => {
        const wfMap = Object.fromEntries(req.workflowInputs.map((i) => [i.node, i.output]));
        return `${req.inputs[0].output} | worker_topic=${wfMap.topic}:${wfMap.max_items}`;
      },
    },
  });
  const pool = new WorkerPool();
  await pool.attachPort(channel.port2);

  try {
    const report = await runtime.run(wfYaml, {
      pool,
      inputs: { topic: "WASM DAG", max_items: 7, verbose: true },
    });
    assert.equal(report.succeeded, true);
    const byNode = Object.fromEntries(report.results.map((r) => [r.node, r]));
    assert.equal(
      byNode.worker_step.output,
      "Topic=WASM DAG (max=7, verbose=true) | worker_topic=WASM DAG:7",
    );
  } finally {
    pool.close();
    channel.port1.close();
  }
});

test("routes conditional branches with when, join:any, and zero-hop coalesce while propagating real failures", async () => {
  const runtime = await loadRuntime();
  const routerYaml = `
name: wasm-conditional-router
inputs:
  payload:
    type: json
    default:
      route: fast
      user: ada
nodes:
  - id: seed
    type: template
    with:
      template: "{{inputs.payload}}"
  - id: fast_path
    type: template
    depends_on: [seed]
    when:
      node: seed
      pointer: /route
      equals: fast
    with:
      template: '{"handled_by":"fast","seed":{{seed}}}'
  - id: deep_path
    type: worker_branch
    depends_on: [seed]
    when:
      node: seed
      pointer: /route
      equals: deep
  - id: merged
    type: coalesce
    depends_on: [deep_path, fast_path]
    join: any
    with:
      prefer: [deep_path, fast_path]
      format: json
`;

  let workerInvocations = 0;
  const skippedEvents = [];
  const report = await runtime.run(routerYaml, {
    handlers: {
      worker_branch: async () => {
        workerInvocations += 1;
        return '{"handled_by":"deep"}';
      },
    },
    onEvent: (ev) => {
      if (ev.type === "node_skipped") skippedEvents.push(ev);
    },
  });

  // Untaken worker_branch never executes, run succeeds cleanly, and coalesce runs zero-hop in WASM!
  assert.equal(report.succeeded, true);
  assert.equal(workerInvocations, 0);
  assert.equal(report.skipped, 1);
  assert.equal(report.conditionSkipped, 1);
  assert.equal(skippedEvents.length, 1);
  assert.equal(skippedEvents[0].node, "deep_path");

  const byNode = Object.fromEntries(report.results.map((r) => [r.node, r]));
  const mergedVal = JSON.parse(byNode.merged.output);
  assert.equal(mergedVal.source, "fast_path");
  assert.equal(mergedVal.value.handled_by, "fast");

  // When deep route is taken and fails, join:any MUST NOT mask the failure!
  const failReport = await runtime.run(routerYaml, {
    inputs: { payload: { route: "deep", user: "ada" } },
    handlers: {
      worker_branch: async () => ({ failure: "boom on deep branch" }),
    },
  });
  assert.equal(failReport.succeeded, false);
  assert.equal(failReport.failed, 1);
  const failByNode = Object.fromEntries(failReport.results.map((r) => [r.node, r]));
  assert.equal(failByNode.deep_path.status, "failed");
  assert.equal(failByNode.merged.status, "skipped");
});

test("exports Mermaid/DOT/JSON DAGs via runtime.graph & CLI `dagobert graph`, and writes Chrome Trace JSON via `-trace`", async () => {
  const runtime = await loadRuntime();
  const routerExamplePath = path.join(repoRoot, "examples", "conditional-router.yaml");
  const routerExampleYaml = await readFile(routerExamplePath, "utf8");

  // 1. WASM runtime.graph() across mermaid, dot, and json
  const wasmMermaid = runtime.graph(routerExampleYaml, {
    format: "mermaid",
    capabilities: ["llm"],
  });
  assert.ok(wasmMermaid.startsWith("flowchart TD\n"));
  assert.ok(wasmMermaid.includes("classify/route == fast"));
  assert.ok(wasmMermaid.includes("join:any"));

  const wasmDot = runtime.graph(routerExampleYaml, {
    format: "dot",
    capabilities: ["llm"],
  });
  assert.ok(wasmDot.startsWith('digraph "conditional-router"'));

  const wasmJson = JSON.parse(
    runtime.graph(routerExampleYaml, { format: "json", capabilities: ["llm"] }),
  );
  assert.equal(wasmJson.name, "conditional-router");
  assert.equal(wasmJson.inputs.length, 3);
  assert.equal(wasmJson.nodes.length, 6);

  // 2. CLI `dagobert validate` & `dagobert graph` on examples/conditional-router.yaml
  const { stdout: valOut } = await execFileAsync(nativeBinPath, [
    "validate",
    "-input",
    "query=Inspect order #42",
    routerExamplePath,
  ]);
  assert.match(valOut, /conditional-router: valid \(6 nodes\)/);

  const { stdout: cliMermaid } = await execFileAsync(nativeBinPath, [
    "graph",
    "-format",
    "mermaid",
    routerExamplePath,
  ]);
  assert.equal(cliMermaid, wasmMermaid);

  const { stdout: cliJsonRaw } = await execFileAsync(nativeBinPath, [
    "graph",
    "-format=json",
    routerExamplePath,
  ]);
  assert.equal(JSON.parse(cliJsonRaw).nodes.length, 6);

  // 3. CLI `dagobert run -input ... -trace <trace.json>` writes atomic Chrome Trace Event JSON
  const tmpDir = await mkdtemp(path.join(os.tmpdir(), "dagobert-trace-"));
  const wfFile = path.join(tmpDir, "traced.yaml");
  const traceFile = path.join(tmpDir, "run.trace.json");

  await writeFile(
    wfFile,
    `name: cli-traced-router
inputs:
  tier:
    type: string
    default: fast
nodes:
  - id: fast_node
    type: template
    when:
      input: tier
      equals: fast
    with:
      template: "fast-result"
  - id: slow_node
    type: template
    when:
      input: tier
      equals: slow
    with:
      template: "slow-result"
  - id: join_node
    type: coalesce
    depends_on: [fast_node, slow_node]
    join: any
    with:
      prefer: [fast_node, slow_node]
`,
    "utf8",
  );

  try {
    const { stdout: runOut } = await execFileAsync(nativeBinPath, [
      "run",
      "-input",
      "tier=fast",
      "-trace",
      traceFile,
      wfFile,
    ]);
    const results = JSON.parse(runOut);
    assert.equal(results.length, 3);
    assert.equal(results[2].output, "fast-result");

    const traceDoc = JSON.parse(await readFile(traceFile, "utf8"));
    assert.equal(traceDoc.displayTimeUnit, "ms");
    assert.ok(Array.isArray(traceDoc.traceEvents));
    assert.ok(traceDoc.traceEvents.some((e) => e.ph === "M" && e.name === "thread_name"));
    assert.ok(
      traceDoc.traceEvents.some(
        (e) => e.ph === "X" && e.cat === "node" && e.name === "fast_node" && e.args.status === "succeeded",
      ),
    );
    assert.ok(
      traceDoc.traceEvents.some(
        (e) => e.ph === "i" && e.cat === "skip" && e.args.node === "slow_node",
      ),
    );
    assert.ok(
      traceDoc.traceEvents.some(
        (e) =>
          e.ph === "X" &&
          e.cat === "workflow" &&
          e.args.status === "succeeded" &&
          e.args.condition_skipped === 1,
      ),
    );
  } finally {
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test("resolves declared workflow outputs (pointers, defaults, optional) and SHA-256 cache:true hits in WASM", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: wasm-outputs-and-cache
inputs:
  topic:
    type: string
    default: zig
  skip_opt:
    type: boolean
    default: true
nodes:
  - id: ask
    type: llm
    cache: true
    with:
      model: mock-gpt
      prompt: "Explain {{inputs.topic}}"
  - id: opt_branch
    type: template
    when:
      input: skip_opt
      equals: false
    with:
      template: '{"note":"present"}'
  - id: wrap
    type: template
    depends_on: [ask]
    cache: true
    with:
      template: "Wrapped={{ask}}"
outputs:
  answer:
    node: ask
    pointer: /answer
  missing_with_default:
    node: ask
    pointer: /nonexistent
    default: "fallback-val"
  skipped_with_default:
    node: opt_branch
    default: "branch-default"
  skipped_optional:
    node: opt_branch
    optional: true
  wrapped: wrap
`;

  // Rejects declared output referencing an unknown node or malformed RFC 6901 pointer.
  assert.throws(
    () =>
      runtime.validate(`
name: bad-out
nodes:
  - id: a
    type: template
    with: { template: ok }
outputs:
  broken: unknown_node
`),
    /unknown node "unknown_node"/,
  );
  assert.throws(
    () =>
      runtime.validate(`
name: bad-ptr
nodes:
  - id: a
    type: template
    with: { template: ok }
outputs:
  broken:
    node: a
    pointer: no-leading-slash
`),
    /RFC 6901/,
  );

  const val = runtime.validate(wfYaml, { capabilities: ["llm"] });
  assert.equal(val.outputs.length, 5);
  assert.equal(val.nodes.find((n) => n.id === "ask").cache, true);

  let llmCalls = 0;
  const sessionCache = { version: 1, entries: [] };
  const handlers = {
    llm: async (req) => {
      llmCalls += 1;
      const wfTopic = req.workflowInputs.find((i) => i.node === "topic")?.output ?? "";
      return {
        output: JSON.stringify({ answer: `Summary(${wfTopic})#${llmCalls}` }),
        usage: { model: "mock-gpt", input_tokens: 18, output_tokens: 7 },
      };
    },
  };

  // Run 1: empty cache -> worker executes once, outputs resolve, cache store is populated in place.
  const r1 = await runtime.run(wfYaml, { handlers, cache: sessionCache });
  assert.equal(r1.succeeded, true);
  assert.equal(llmCalls, 1);
  assert.equal(r1.cached, 0);
  assert.equal(r1.totalInputTokens, 18);
  assert.equal(r1.outputs.answer, "Summary(zig)#1");
  assert.equal(r1.outputs.missing_with_default, "fallback-val");
  assert.equal(r1.outputs.skipped_with_default, "branch-default");
  assert.equal("skipped_optional" in r1.outputs, false);
  assert.equal(sessionCache.entries.length, 2);

  // Run 2: identical inputs + warm sessionCache -> zero worker dispatches, 0 tokens billed!
  const cachedEvents = [];
  const r2 = await runtime.run(wfYaml, {
    handlers,
    cache: sessionCache,
    onEvent: (ev) => {
      if (ev.type === "node_cached") cachedEvents.push(ev.node);
    },
  });
  assert.equal(r2.succeeded, true);
  assert.equal(llmCalls, 1);
  assert.equal(r2.cached, 2);
  assert.equal(r2.totalInputTokens, 0);
  assert.deepEqual(cachedEvents, ["ask", "wrap"]);
  assert.equal(r2.outputs.answer, "Summary(zig)#1");

  // Run 3: changing `topic` invalidates the SHA-256 key and dispatches the worker cleanly.
  const r3 = await runtime.run(wfYaml, {
    handlers,
    inputs: { topic: "wasm" },
    cache: sessionCache,
  });
  assert.equal(r3.succeeded, true);
  assert.equal(llmCalls, 2);
  assert.equal(r3.cached, 0);
  assert.equal(r3.outputs.answer, "Summary(wasm)#2");
  assert.equal(sessionCache.entries.length, 4);
});

test("executes zero-hop rank (cosine vector + BM25 lexical) and switch inside WASM, including examples/semantic-rag.yaml", async () => {
  const runtime = await loadRuntime();

  // 1. Standalone zero-hop switch + vector cosine rank + lexical BM25 rank
  const pipelineYaml = `
name: rank-and-switch-zero-hop
inputs:
  intent: { type: string, default: billing }
  vec_query:
    type: json
    default: { embedding: [0.95, 0.25, 0.05] }
nodes:
  - id: q_embed
    type: template
    with:
      template: "{{inputs.vec_query}}"
  - id: route_json
    type: template
    with:
      template: '{"category":"{{inputs.intent}}"}'
  - id: policy
    type: switch
    depends_on: [route_json]
    with:
      from: route_json
      pointer: /category
      cases:
        billing: { queue: "finance", priority: 1 }
        outage: { queue: "sre", priority: 0 }
      default: { queue: "general", priority: 2 }
      format: json
  - id: vec_rank
    type: rank
    depends_on: [q_embed]
    with:
      metric: cosine
      query_from: q_embed
      top_k: 2
      min_score: 0.5
      output_format: results
      candidates:
        - { id: v1, vector: [0.05, 0.10, 0.99], text: "unrelated" }
        - { id: v2, vector: [0.96, 0.24, 0.04], text: "exact vector match" }
        - { id: v3, vector: [0.80, 0.55, 0.10], text: "close vector match" }
outputs:
  queue:
    node: policy
    pointer: /value/queue
  matched_flag:
    node: policy
    pointer: /matched
  matched_case:
    node: policy
    pointer: /case
  best_vec:
    node: vec_rank
    pointer: /0/id
`;

  const rep = await runtime.run(pipelineYaml);
  assert.equal(rep.succeeded, true);
  assert.equal(rep.outputs.queue, "finance");
  assert.equal(rep.outputs.matched_flag, "true");
  assert.equal(rep.outputs.matched_case, "billing");
  assert.equal(rep.outputs.best_vec, "v2");
  const vecMatches = JSON.parse(rep.results.find((r) => r.node === "vec_rank").output);
  assert.equal(vecMatches.length, 2);
  assert.equal(vecMatches[0].id, "v2");
  assert.equal(vecMatches[1].id, "v3");

  // 2. Execute examples/semantic-rag.yaml zero-hop in lexical mode and hybrid in vector mode!
  const ragYaml = await readFile(path.join(repoRoot, "examples", "semantic-rag.yaml"), "utf8");
  const ragLexical = await runtime.run(ragYaml, {
    capabilities: ["embed", "llm"],
    inputs: {
      query: "How does dagobert plan predict cached waves?",
      audience: "executive",
      mode: "lexical",
    },
  });
  assert.equal(ragLexical.succeeded, true);
  assert.equal(ragLexical.outputs.top_doc_id, "doc-plan");
  assert.equal(ragLexical.outputs.mode, "lexical");
  assert.match(ragLexical.outputs.guidance, /SHA-256 memoization/);

  const ragVector = await runtime.run(ragYaml, {
    inputs: {
      query: "How are secrets protected?",
      audience: "engineer",
      mode: "vector",
    },
    handlers: {
      embed: async () => JSON.stringify([0.14, 0.21, 0.95, 0.20]),
      llm: async () => '{"mode":"vector","answer":"Secrets stay strictly in env vars."}',
    },
  });
  assert.equal(ragVector.succeeded, true);
  assert.equal(ragVector.outputs.top_doc_id, "doc-security");
  assert.equal(ragVector.outputs.mode, "vector");
});

test("computes dry-run wave plans via runtime.plan() and exports sanitized Chrome traces via runtime.run({ trace: true })", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: wasm-plan-and-trace
inputs:
  mode: { type: string, default: fast }
  secret_note: { type: string, default: "NEVER_LEAK_INPUT_4242" }
nodes:
  - id: seed_node
    type: template
    with:
      template: "seed-ok"
  - id: cached_node
    type: switch
    cache: true
    with:
      on: "{{inputs.mode}}"
      cases:
        fast: "FAST_CFG"
        deep: "DEEP_CFG"
  - id: skipped_branch
    type: template
    when:
      input: mode
      equals: deep
    with:
      template: "unused"
  - id: worker_call
    type: ask_worker
    depends_on: [seed_node, cached_node]
    retry:
      max_attempts: 2
      backoff_ms: 15
    with:
      prompt: "{{inputs.secret_note}}|{{cached_node}}"
  - id: runtime_cond
    type: template
    depends_on: [worker_call]
    when:
      node: worker_call
      pointer: /ok
      equals: true
    with:
      template: "final-ok"
outputs:
  cfg: cached_node
`;

  const cacheStore = { version: 1, entries: [] };
  let attempts = 0;

  // Run 1 with trace: true and cacheStore to populate `cached_node` and record retry + skip + worker duration
  const run1 = await runtime.run(wfYaml, {
    cache: cacheStore,
    trace: true,
    handlers: {
      ask_worker: async () => {
        attempts += 1;
        await new Promise((r) => setTimeout(r, 12));
        if (attempts === 1) return { failure: "temporary 503" };
        return {
          output: '{"ok":true,"secret":"NEVER_LEAK_OUTPUT_9898"}',
          usage: { model: "sim-worker", input_tokens: 21, output_tokens: 9 },
        };
      },
    },
  });
  assert.equal(run1.succeeded, true);
  assert.ok(run1.trace);
  assert.equal(run1.trace.displayTimeUnit, "ms");
  const rawTrace = JSON.stringify(run1.trace);
  assert.equal(rawTrace.includes("NEVER_LEAK_INPUT_4242"), false);
  assert.equal(rawTrace.includes("NEVER_LEAK_OUTPUT_9898"), false);
  assert.ok(run1.trace.traceEvents.some((e) => e.cat === "retry" && e.args.backoff_ms === 15));
  assert.ok(run1.trace.traceEvents.some((e) => e.cat === "skip" && e.args.node === "skipped_branch"));
  assert.ok(
    run1.trace.traceEvents.some(
      (e) =>
        e.cat === "node" &&
        e.name === "worker_call" &&
        e.args.status === "succeeded" &&
        e.dur >= 5000 &&
        e.args.input_tokens === 21,
    ),
  );
  assert.ok(run1.trace.traceEvents.some((e) => e.cat === "workflow" && e.args.status === "succeeded"));

  // Dry-run runtime.plan() now statically predicts `seeded`, `cached`, `skip_condition`, `run`, and `conditional`!
  const planJson = runtime.plan(wfYaml, {
    capabilities: ["ask_worker"],
    resumeFrom: [{ node: "seed_node", status: "succeeded", output: "seed-ok" }],
    cache: cacheStore,
  });
  assert.equal(planJson.name, "wasm-plan-and-trace");
  assert.equal(planJson.summary.total_nodes, 5);
  assert.equal(planJson.summary.total_waves, 3);
  assert.equal(planJson.summary.seeded, 1);
  assert.equal(planJson.summary.cached, 1);
  assert.equal(planJson.summary.skip_condition, 1);
  assert.equal(planJson.summary.run, 1);
  assert.equal(planJson.summary.conditional, 1);
  const byId = Object.fromEntries(planJson.nodes.map((n) => [n.id, n]));
  assert.equal(byId.seed_node.action, "seeded");
  assert.equal(byId.cached_node.action, "cached");
  assert.equal(byId.skipped_branch.action, "skip_condition");
  assert.equal(byId.worker_call.action, "run");
  assert.equal(byId.runtime_cond.action, "conditional");

  const planText = runtime.plan(wfYaml, {
    format: "text",
    capabilities: ["ask_worker"],
    cache: cacheStore,
  });
  assert.match(planText, /Workflow: wasm-plan-and-trace/);
  assert.match(planText, /\[CACHED\] cached_node/);
  assert.match(planText, /\[SKIP\] skipped_branch/);
  assert.match(planText, /\[COND\] runtime_cond/);
});

test("executes CLI `dagobert plan` and `dagobert run -cache -outputs -outputs-only` end-to-end", async () => {
  const tmpDir = await mkdtemp(path.join(os.tmpdir(), "dagobert-cache-plan-"));
  const wfFile = path.join(tmpDir, "cached-cli.yaml");
  const countFile = path.join(tmpDir, "invocations.txt");
  const cacheFile = path.join(tmpDir, "memo.cache.json");
  const outFile = path.join(tmpDir, "projected.outputs.json");

  await writeFile(
    wfFile,
    `name: cli-cache-outputs
inputs:
  env:
    type: string
    default: prod
nodes:
  - id: label
    type: switch
    cache: true
    with:
      on: "{{inputs.env}}"
      cases:
        prod: "PRODUCTION"
        dev: "DEVELOPMENT"
  - id: compute
    type: shell
    depends_on: [label]
    cache: true
    with:
      command: "echo hit >> '${countFile}' && printf '{\\"tier\\":\\"live\\",\\"runs\\":1}'"
outputs:
  banner: label
  tier:
    node: compute
    pointer: /tier
`,
    "utf8",
  );

  try {
    // 1. Cold `dagobert plan -format json` predicts 2 `run` actions.
    const { stdout: coldPlanRaw } = await execFileAsync(nativeBinPath, [
      "plan",
      "-format",
      "json",
      wfFile,
    ]);
    const coldPlan = JSON.parse(coldPlanRaw);
    assert.equal(coldPlan.summary.run, 2);
    assert.equal(coldPlan.summary.cached, 0);

    // 2. Run 1 executes `shell` once, writes atomic cacheFile + outFile, and prints outputs-only JSON.
    const { stdout: run1Out } = await execFileAsync(nativeBinPath, [
      "run",
      "-cache",
      cacheFile,
      "-outputs",
      outFile,
      "-outputs-only",
      wfFile,
    ]);
    const out1 = JSON.parse(run1Out);
    assert.deepEqual(out1, { banner: "PRODUCTION", tier: "live" });
    assert.deepEqual(JSON.parse(await readFile(outFile, "utf8")), out1);
    assert.equal((await readFile(countFile, "utf8")).trim().split("\n").length, 1);

    // 3. Warm `dagobert plan -cache <cacheFile>` predicts `label` (root) as `cached`, and `dagobert run -cache` skips `shell`!
    const { stdout: warmPlanText } = await execFileAsync(nativeBinPath, [
      "plan",
      "-cache",
      cacheFile,
      wfFile,
    ]);
    assert.match(warmPlanText, /\[CACHED\] label/);
    assert.match(warmPlanText, /\[CACHED\] compute/);

    const { stdout: run2Out } = await execFileAsync(nativeBinPath, [
      "run",
      "-cache",
      cacheFile,
      "-outputs-only",
      wfFile,
    ]);
    assert.deepEqual(JSON.parse(run2Out), { banner: "PRODUCTION", tier: "live" });
    // Shell command must NOT have executed a second time!
    assert.equal((await readFile(countFile, "utf8")).trim().split("\n").length, 1);

    // 4. Also verify CLI `dagobert validate` & `dagobert plan` on examples/semantic-rag.yaml
    const ragPath = path.join(repoRoot, "examples", "semantic-rag.yaml");
    const { stdout: ragPlanJson } = await execFileAsync(nativeBinPath, [
      "plan",
      "-format=json",
      "-input",
      "query=WASM zero-hop rank",
      ragPath,
    ]);
    const ragPlan = JSON.parse(ragPlanJson);
    assert.equal(ragPlan.name, "semantic-rag");
    assert.equal(ragPlan.summary.total_nodes, 9);
    assert.equal(ragPlan.summary.skip_condition, 3);
    assert.equal(ragPlan.outputs.length, 5);
  } finally {
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test("evaluates numeric when predicates (gt, gte, lt, lte) at runtime and statically in runtime.plan() & runtime.graph()", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: numeric-when-wasm
inputs:
  threshold:
    type: number
    default: 0.75
  score_json:
    type: json
    default: { score: 0.82 }
nodes:
  - id: high_input
    type: template
    when:
      input: threshold
      gte: 0.75
    with:
      template: "high-threshold"
  - id: low_input
    type: template
    when:
      input: threshold
      lt: 0.75
    with:
      template: "low-threshold"
  - id: metric
    type: template
    with:
      template: "{{inputs.score_json}}"
  - id: above_gt
    type: template
    depends_on: [metric]
    when:
      node: metric
      pointer: /score
      gt: 0.80
    with:
      template: "above-0.80"
  - id: at_or_below_lte
    type: template
    depends_on: [metric]
    when:
      node: metric
      pointer: /score
      lte: 0.80
    with:
      template: "lte-0.80"
  - id: chosen
    type: coalesce
    depends_on: [above_gt, at_or_below_lte]
    join: any
    with:
      prefer: [above_gt, at_or_below_lte]
outputs:
  tier: high_input
  result: chosen
`;

  // Static dry-run plan resolves numeric `when.input` (`high_input` -> run, `low_input` -> skip_condition).
  const planHigh = runtime.plan(wfYaml, { inputs: { threshold: 0.75 } });
  const planById = Object.fromEntries(planHigh.nodes.map((n) => [n.id, n]));
  assert.equal(planById.high_input.action, "run");
  assert.equal(planById.low_input.action, "skip_condition");
  assert.equal(planById.above_gt.action, "conditional");

  const planLow = runtime.plan(wfYaml, { inputs: { threshold: 0.5 } });
  const planLowById = Object.fromEntries(planLow.nodes.map((n) => [n.id, n]));
  assert.equal(planLowById.high_input.action, "skip_condition");
  assert.equal(planLowById.low_input.action, "run");

  // Mermaid and JSON graph exports expose numeric operators cleanly.
  const mermaid = runtime.graph(wfYaml, { format: "mermaid" });
  assert.match(mermaid, /metric\/score &gt; 0\.8/);
  const graphJson = JSON.parse(runtime.graph(wfYaml, { format: "json" }));
  const gtNode = graphJson.nodes.find((n) => n.id === "above_gt");
  assert.equal(gtNode.when.op, "gt");
  assert.equal(gtNode.when.summary, "metric/score > 0.8");

  // Runtime execution takes `above_gt` when score=0.82 and `at_or_below_lte` when score=0.80.
  const r1 = await runtime.run(wfYaml);
  assert.equal(r1.succeeded, true);
  assert.equal(r1.outputs.tier, "high-threshold");
  assert.equal(r1.outputs.result, "above-0.80");

  const r2 = await runtime.run(wfYaml, {
    inputs: { threshold: 0.9, score_json: { score: 0.8 } },
  });
  assert.equal(r2.succeeded, true);
  assert.equal(r2.outputs.result, "lte-0.80");
});

test("enforces workflow budget: token ceilings in WASM, halts downstream dispatches, and exempts SHA-256 cache hits", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: wasm-budget-guard
budget:
  max_input_tokens: 100
  max_output_tokens: 80
  max_total_tokens: 120
inputs:
  prompt:
    type: string
    default: "first"
nodes:
  - id: step_a
    type: llm
    cache: true
    with:
      model: mock-gpt
      prompt: "{{inputs.prompt}}"
  - id: step_b
    type: llm
    depends_on: [step_a]
    with:
      model: mock-gpt
      prompt: "Followup {{step_a}}"
`;

  const val = runtime.validate(wfYaml, { capabilities: ["llm"] });
  assert.deepEqual(val.budget, {
    max_input_tokens: 100,
    max_output_tokens: 80,
    max_total_tokens: 120,
  });
  const planObj = runtime.plan(wfYaml, { capabilities: ["llm"] });
  assert.deepEqual(planObj.budget, val.budget);

  // 1. Over-budget run: step_a consumes 90 + 45 = 135 > max_total_tokens (120) -> step_b must NEVER execute!
  let stepBCalls = 0;
  const budgetEvents = [];
  const overReport = await runtime.run(wfYaml, {
    onEvent: (ev) => {
      if (ev.type === "budget_exceeded") budgetEvents.push(ev.reason);
    },
    handlers: {
      llm: async (req) => {
        if (req.nodeId === "step_b") stepBCalls += 1;
        return {
          output: "step-a-heavy",
          usage: { model: "mock-gpt", input_tokens: 90, output_tokens: 45 },
        };
      },
    },
  });
  assert.equal(overReport.succeeded, false);
  assert.match(overReport.budgetExceeded, /max_total_tokens/);
  assert.equal(budgetEvents.length, 1);
  assert.equal(stepBCalls, 0);
  const overById = Object.fromEntries(overReport.results.map((r) => [r.node, r]));
  assert.equal(overById.step_a.status, "succeeded");
  assert.equal(overById.step_b.status, "skipped");

  // 2. Cache-hit zero-token exemption: run 1 consumes 50+20=70 on step_a and 30+15=45 on step_b (115 <= 120).
  //    On run 2 with warm cache, step_a is a SHA-256 cache hit (0 tokens!), so even if step_b now consumes 80+30=110,
  //    cumulative run tokens stay at 110 <= 120 and the workflow succeeds!
  const cacheStore = { version: 1, entries: [] };
  let stepBHeavy = false;
  const handlers = {
    llm: async (req) => {
      if (req.nodeId === "step_a") {
        return {
          output: "cached-a",
          usage: { model: "mock-gpt", input_tokens: 50, output_tokens: 20 },
        };
      }
      return {
        output: "live-b",
        usage: stepBHeavy
          ? { model: "mock-gpt", input_tokens: 80, output_tokens: 30 }
          : { model: "mock-gpt", input_tokens: 30, output_tokens: 15 },
      };
    },
  };

  const run1 = await runtime.run(wfYaml, { handlers, cache: cacheStore });
  assert.equal(run1.succeeded, true);
  assert.equal(run1.budgetExceeded, null);
  assert.equal(run1.totalInputTokens + run1.totalOutputTokens, 115);

  stepBHeavy = true;
  const run2 = await runtime.run(wfYaml, { handlers, cache: cacheStore });
  assert.equal(run2.succeeded, true);
  assert.equal(run2.cached, 1);
  assert.equal(run2.budgetExceeded, null);
  assert.equal(run2.totalInputTokens + run2.totalOutputTokens, 110);
});

test("validates recursive JSON Schema in guard nodes and rejects undeclared guard.with.from references upfront", async () => {
  const runtime = await loadRuntime();

  // Upfront validation rejects guard.with.from referencing a node not in depends_on.
  assert.throws(
    () =>
      runtime.validate(`
name: bad-guard-from
nodes:
  - id: a
    type: template
    with: { template: '{"x":1}' }
  - id: b
    type: guard
    with:
      from: a
      schema:
        type: object
`),
    /from.*depends_on|unknown/i,
  );

  const schemaWf = `
name: wasm-recursive-schema-guard
inputs:
  payload:
    type: json
nodes:
  - id: emit
    type: template
    with:
      template: "{{inputs.payload}}"
  - id: check
    type: guard
    depends_on: [emit]
    with:
      from: emit
      schema:
        type: object
        required: [status, score, tags]
        additionalProperties: false
        properties:
          status:
            type: string
            enum: [ok, fallback]
          score:
            type: number
            minimum: 0
            maximum: 1
          tags:
            type: array
            minItems: 1
            maxItems: 3
            items:
              type: string
              minLength: 2
`;

  const passRun = await runtime.run(schemaWf, {
    inputs: {
      payload: { status: "ok", score: 0.91, tags: ["zig", "wasm"] },
    },
  });
  assert.equal(passRun.succeeded, true);

  const failRun = await runtime.run(schemaWf, {
    inputs: {
      payload: { status: "ok", score: 1.5, tags: ["zig"] },
    },
  });
  assert.equal(failRun.succeeded, false);
  const checkRes = failRun.results.find((r) => r.node === "check");
  assert.equal(checkRes.status, "failed");
  assert.match(checkRes.error, /\/score|maximum/);
});

test("executes zero-hop chunk -> rank and multi-branch aggregate (flatten + dedupe_pointer, stats, vote) inside WASM", async () => {
  const runtime = await loadRuntime();

  const pipelineYaml = `
name: wasm-chunk-rank-aggregate
nodes:
  - id: markdown_doc
    type: template
    with:
      template: |
        # Guide
        ## Memory Safety
        ThreadSanitizer verifies Scheduler.zig single-owner state transitions.

        ## WASM Portability
        \`\`\`zig
        export fn dagobert_eval() u32 { return 1; }
        \`\`\`
        Portable chunk and aggregate run zero-hop in WebAssembly linear memory.
  - id: md_chunks
    type: chunk
    depends_on: [markdown_doc]
    with:
      from: markdown_doc
      strategy: markdown
      max_chars: 260
      id_prefix: doc
  - id: fixed_chunks
    type: chunk
    depends_on: [markdown_doc]
    with:
      from: markdown_doc
      strategy: fixed
      max_chars: 90
      overlap: 20
      id_prefix: fx
  - id: bm25_hits
    type: rank
    depends_on: [md_chunks]
    with:
      metric: bm25
      query: "WebAssembly zero-hop chunk aggregate"
      candidates_from: md_chunks
      top_k: 2
      output_format: results
  - id: jaccard_hits
    type: rank
    depends_on: [md_chunks]
    with:
      metric: jaccard
      query: "WebAssembly zero-hop chunk"
      candidates_from: md_chunks
      top_k: 2
      output_format: results
  - id: deduped
    type: aggregate
    depends_on: [bm25_hits, jaccard_hits]
    with:
      op: flatten
      sources: [bm25_hits, jaccard_hits]
      dedupe_pointer: /id
  - id: metrics
    type: aggregate
    depends_on: [deduped]
    with:
      op: stats
      from: deduped
      value_pointer: /score
  - id: judge_a
    type: template
    with: { template: '{"verdict":"approve"}' }
  - id: judge_b
    type: template
    with: { template: '{"verdict":"reject"}' }
  - id: judge_c
    type: template
    with: { template: '{"verdict":"approve"}' }
  - id: consensus
    type: aggregate
    depends_on: [judge_a, judge_b, judge_c]
    with:
      op: vote
      sources: [judge_a, judge_b, judge_c]
      value_pointer: /verdict
outputs:
  best_chunk:
    node: deduped
    pointer: /0/id
  best_heading:
    node: deduped
    pointer: /0/item/heading
  unique_count:
    node: metrics
    pointer: /count
  verdict:
    node: consensus
    pointer: /winner
  verdict_count:
    node: consensus
    pointer: /count
`;

  const report = await runtime.run(pipelineYaml);
  assert.equal(report.succeeded, true);
  assert.equal(report.outputs.best_chunk, "doc-2");
  assert.equal(report.outputs.best_heading, "Guide > WASM Portability");
  assert.equal(report.outputs.unique_count, "2");
  assert.equal(report.outputs.verdict, "approve");
  assert.equal(report.outputs.verdict_count, "2");

  const fixedArr = JSON.parse(report.results.find((r) => r.node === "fixed_chunks").output);
  assert.ok(fixedArr.length >= 3);
  assert.equal(fixedArr[1].start, fixedArr[0].end - 20);
});

test("runs offline evaluation suites via runtime.eval() in WASM and CLI `dagobert eval` (json, text, exit code 1 on failure)", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: eval-target
budget:
  max_total_tokens: 100
inputs:
  topic:
    type: string
    default: zig
nodes:
  - id: ask
    type: llm
    cache: true
    with:
      model: gpt-4o-mini
      prompt: "Summarize {{inputs.topic}}"
  - id: check
    type: guard
    depends_on: [ask]
    with:
      from: ask
      schema:
        type: object
        required: [summary, score]
        properties:
          summary: { type: string }
          score: { type: number }
outputs:
  summary:
    node: check
    pointer: /summary
  score:
    node: check
    pointer: /score
`;

  const passingSuite = `
name: wasm-eval-pass
workflow: wf.yaml
share_cache: true
cases:
  - name: mocked-first-call
    inputs:
      topic: budgets
    mocks:
      ask:
        output:
          summary: "Budgets enforce deterministic ceilings"
          score: 0.95
        usage:
          input_tokens: 40
          output_tokens: 20
    expect:
      succeeded: true
      budget_exceeded: false
      max_total_tokens: 70
      node_status:
        ask: succeeded
        check: succeeded
      outputs:
        summary:
          contains: "deterministic"
        score:
          gte: 0.9
  - name: shared-cache-second-call
    inputs:
      topic: budgets
    mocks:
      ask:
        failure: "should be bypassed by shared SHA-256 cache"
    expect:
      succeeded: true
      max_total_tokens: 0
      outputs:
        score:
          gte: 0.9
`;

  // 1. WASM runtime.eval() structured JSON & human-readable text formats
  const wasmReport = runtime.eval(wfYaml, passingSuite);
  assert.equal(wasmReport.passed, true);
  assert.equal(wasmReport.passed_cases, 2);
  assert.equal(wasmReport.failed_cases, 0);
  assert.equal(wasmReport.cases[0].total_tokens, 60);
  assert.equal(wasmReport.cases[1].total_tokens, 0);
  assert.equal(wasmReport.cases[1].cached, 1);

  const wasmText = runtime.eval(wfYaml, passingSuite, { format: "text" });
  assert.match(wasmText, /eval suite: wasm-eval-pass/);
  assert.match(wasmText, /\[PASS\] mocked-first-call/);
  assert.match(wasmText, /2\/2 passed/);

  // Failing expectation returns structured report with passed === false (not throwing).
  const failingSuite = `
name: wasm-eval-fail
cases:
  - name: wrong-score
    mocks:
      ask:
        output: { summary: "low", score: 0.3 }
    expect:
      succeeded: true
      outputs:
        score:
          gte: 0.9
`;
  const wasmFail = runtime.eval(wfYaml, failingSuite);
  assert.equal(wasmFail.passed, false);
  assert.equal(wasmFail.failed_cases, 1);
  assert.equal(wasmFail.cases[0].failures[0].kind, "output");
  assert.equal(wasmFail.cases[0].failures[0].target, "score");

  // Unmocked non-portable worker node in WASM throws DagobertError upfront.
  assert.throws(
    () =>
      runtime.eval(
        wfYaml,
        `
name: missing-mock
cases:
  - name: unmocked
    expect:
      succeeded: true
`,
      ),
    DagobertError,
  );

  // 2. CLI `dagobert eval` (-format json, -format text, and non-zero exit code on failing assertion)
  const tmpDir = await mkdtemp(path.join(os.tmpdir(), "dagobert-eval-cli-"));
  const wfFile = path.join(tmpDir, "wf.yaml");
  const passFile = path.join(tmpDir, "pass.eval.yaml");
  const failFile = path.join(tmpDir, "fail.eval.yaml");

  await writeFile(wfFile, wfYaml, "utf8");
  await writeFile(passFile, passingSuite, "utf8");
  await writeFile(failFile, `workflow: wf.yaml\n${failingSuite}`, "utf8");

  try {
    const { stdout: cliJsonOut } = await execFileAsync(nativeBinPath, [
      "eval",
      "-format",
      "json",
      passFile,
    ]);
    const cliReport = JSON.parse(cliJsonOut);
    assert.equal(cliReport.passed, true);
    assert.equal(cliReport.passed_cases, 2);

    const { stdout: cliTextOut } = await execFileAsync(nativeBinPath, [
      "eval",
      "-format",
      "text",
      passFile,
    ]);
    assert.match(cliTextOut, /2\/2 passed/);

    // Failing suite exits with code 1 while still emitting the JSON report on stdout!
    let failedExit = null;
    try {
      await execFileAsync(nativeBinPath, ["eval", "-format=json", failFile]);
    } catch (err) {
      failedExit = err;
    }
    assert.ok(failedExit, "expected dagobert eval to exit non-zero on failing expectations");
    assert.equal(failedExit.code, 1);
    const failedCliReport = JSON.parse(failedExit.stdout);
    assert.equal(failedCliReport.passed, false);
    assert.equal(failedCliReport.failed_cases, 1);
  } finally {
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test("validates, plans, runs offline, and evaluates examples/hybrid-chunk-rag.{yaml,eval.yaml} across WASM and CLI", async () => {
  const runtime = await loadRuntime();
  const wfPath = path.join(repoRoot, "examples", "hybrid-chunk-rag.yaml");
  const suitePath = path.join(repoRoot, "examples", "hybrid-chunk-rag.eval.yaml");
  const wfYaml = await readFile(wfPath, "utf8");
  const suiteYaml = await readFile(suitePath, "utf8");

  // 1. WASM zero-key offline execution + full 4-case runtime.eval() suite
  const wasmRun = await runtime.run(wfYaml, {
    capabilities: ["llm"],
    inputs: {
      query: "How does heading-aware markdown chunking work?",
      audience: "engineer",
      mode: "offline",
    },
  });
  assert.equal(wasmRun.succeeded, true);
  assert.equal(wasmRun.outputs.status, "grounded");
  assert.equal(wasmRun.outputs.top_chunk_id, "sec-2");
  assert.match(wasmRun.outputs.answer, /Document Chunking/);

  const wasmEval = runtime.eval(wfYaml, suiteYaml);
  assert.equal(wasmEval.passed, true);
  assert.equal(wasmEval.total_cases, 4);
  assert.equal(wasmEval.passed_cases, 4);

  // 2. CLI validate, plan, offline run -outputs-only, and eval on examples/hybrid-chunk-rag.{yaml,eval.yaml}
  const { stdout: valOut } = await execFileAsync(nativeBinPath, [
    "validate",
    "-input",
    "query=token budgets",
    wfPath,
  ]);
  assert.match(valOut, /hybrid-chunk-rag: valid \(15 nodes\)/);

  const { stdout: runOut } = await execFileAsync(nativeBinPath, [
    "run",
    "-outputs-only",
    "-input",
    "query=How do token budgets halt pending dispatches?",
    wfPath,
  ]);
  const projected = JSON.parse(runOut);
  assert.equal(projected.status, "grounded");
  assert.equal(projected.top_chunk_id, "sec-1");

  const { stdout: evalOut } = await execFileAsync(nativeBinPath, [
    "eval",
    "-format",
    "json",
    suitePath,
  ]);
  const cliEval = JSON.parse(evalOut);
  assert.equal(cliEval.passed, true);
  assert.equal(cliEval.passed_cases, 4);
});

test("evaluates extended when predicates (starts_with, ends_with, is_empty) in runtime.plan() and runtime.run()", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: extended-when-predicates
inputs:
  route_key:
    type: string
    default: "svc-payments.yaml"
  blank_note:
    type: string
    default: ""
nodes:
  - id: prefix_match
    type: template
    when:
      input: route_key
      starts_with: "svc-"
    with:
      template: "prefix-ok"
  - id: suffix_mismatch
    type: template
    when:
      input: route_key
      ends_with: ".json"
    with:
      template: "should-skip"
  - id: blank_input_branch
    type: template
    when:
      input: blank_note
      is_empty: true
    with:
      template: '{"items":[],"meta":{"tag":"prod-v2"},"non_empty":["x"]}'
  - id: empty_array_branch
    type: template
    depends_on: [blank_input_branch]
    when:
      node: blank_input_branch
      pointer: /items
      is_empty: true
    with:
      template: "array-empty"
  - id: non_empty_array_branch
    type: template
    depends_on: [blank_input_branch]
    when:
      node: blank_input_branch
      pointer: /non_empty
      is_empty: false
    with:
      template: "array-populated"
  - id: suffix_node_branch
    type: template
    depends_on: [blank_input_branch]
    when:
      node: blank_input_branch
      pointer: /meta/tag
      ends_with: "-v2"
    with:
      template: "tag-v2"
outputs:
  prefix: prefix_match
  empty_arr: empty_array_branch
  pop_arr: non_empty_array_branch
  tag: suffix_node_branch
`;

  const planObj = runtime.plan(wfYaml);
  const planById = Object.fromEntries(planObj.waves.flatMap((w) => w.nodes).map((n) => [n.id, n]));
  assert.equal(planById.prefix_match.action, "run");
  assert.equal(planById.suffix_mismatch.action, "skip_condition");
  assert.equal(planById.blank_input_branch.action, "run");
  assert.equal(planById.empty_array_branch.action, "conditional");

  const graphMermaid = runtime.graph(wfYaml, { format: "mermaid" });
  assert.match(graphMermaid, /starts_with/);
  assert.match(graphMermaid, /ends_with/);
  assert.match(graphMermaid, /is_empty/);

  const report = await runtime.run(wfYaml);
  assert.equal(report.succeeded, true);
  assert.equal(report.conditionSkipped, 1);
  assert.equal(report.outputs.prefix, "prefix-ok");
  assert.equal(report.outputs.empty_arr, "array-empty");
  assert.equal(report.outputs.pop_arr, "array-populated");
  assert.equal(report.outputs.tag, "tag-v2");
});

test("recovers failing nodes via on_error: fallback after retries without caching degraded fallback outputs", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: wasm-fallback-non-caching
nodes:
  - id: unstable_api
    type: remote_api
    cache: true
    retry:
      max_attempts: 2
      backoff_ms: 10
      max_backoff_ms: 20
    on_error:
      policy: fallback
      fallback:
        status: degraded
        items: ["fallback-item"]
    with:
      endpoint: "/v1/items"
  - id: local_guard
    type: guard
    depends_on: [unstable_api]
    on_error:
      policy: fallback
      fallback: '{"status":"guard-recovered","items":["safe"]}'
    with:
      from: unstable_api
      contains: '"status"'
  - id: first_item
    type: json
    depends_on: [local_guard]
    with:
      from: local_guard
      pointer: /items/0
outputs:
  status:
    node: local_guard
    pointer: /status
  item: first_item
`;

  const val = runtime.validate(wfYaml, { capabilities: ["remote_api"] });
  assert.equal(val.nodes.find((n) => n.id === "unstable_api").on_error, "fallback");

  const sharedCache = { version: 1, entries: [] };
  let shouldFail = true;
  let calls = 0;
  const handlers = {
    remote_api: async () => {
      calls += 1;
      if (shouldFail) {
        return { failure: "503 upstream gateway timeout" };
      }
      return { output: JSON.stringify({ status: "healthy", items: ["live-item"] }) };
    },
  };

  // Run 1: worker fails both retry attempts -> recovers via on_error.fallback, does NOT write to Cache!
  const run1 = await runtime.run(wfYaml, {
    handlers,
    cache: sharedCache,
    trace: true,
  });
  assert.equal(run1.succeeded, true);
  assert.equal(run1.fallbacksUsed, 1);
  assert.equal(calls, 2);
  assert.equal(run1.outputs.status, "degraded");
  assert.equal(run1.outputs.item, "fallback-item");
  const apiRes1 = run1.results.find((r) => r.node === "unstable_api");
  assert.equal(apiRes1.status, "succeeded");
  assert.equal(apiRes1.fallback_used, true);
  assert.match(apiRes1.error, /503 upstream gateway timeout/);
  assert.equal(sharedCache.entries.length, 0, "fallback-recovered outputs must never poison Cache");

  // Run 2: upstream recovers -> because Run 1 did NOT cache the fallback, worker is called and now populates Cache!
  shouldFail = false;
  const run2 = await runtime.run(wfYaml, {
    handlers,
    cache: sharedCache,
  });
  assert.equal(run2.succeeded, true);
  assert.equal(run2.fallbacksUsed, 0);
  assert.equal(calls, 3);
  assert.equal(run2.outputs.status, "healthy");
  assert.equal(run2.outputs.item, "live-item");
  assert.equal(sharedCache.entries.length, 1);

  // Run 3: warm cache serves the healthy output with zero worker calls.
  const run3 = await runtime.run(wfYaml, {
    handlers,
    cache: sharedCache,
  });
  assert.equal(run3.succeeded, true);
  assert.equal(run3.cached, 1);
  assert.equal(calls, 3);
  assert.equal(run3.outputs.item, "live-item");
});

test("enforces workflow budget.max_duration_ms across WASM runtime.run() and CLI without triggering on_error fallback", async () => {
  const runtime = await loadRuntime();
  const wfYaml = `
name: wasm-deadline-budget
budget:
  max_total_tokens: 1000
  max_duration_ms: 60
nodes:
  - id: slow_step
    type: slow_worker
    on_error:
      policy: fallback
      fallback: "must-not-mask-budget-deadline"
  - id: after_slow
    type: template
    depends_on: [slow_step]
    with:
      template: "done={{slow_step}}"
`;

  const val = runtime.validate(wfYaml, { capabilities: ["slow_worker"] });
  assert.equal(val.budget.max_duration_ms, 60);

  const planText = runtime.plan(wfYaml, { format: "text", capabilities: ["slow_worker"] });
  assert.match(planText, /max_duration_ms=60/);

  let workerCanceled = false;
  let resolveWorkerCanceled;
  const workerCanceledPromise = new Promise((resolve) => {
    resolveWorkerCanceled = resolve;
  });
  const events = [];
  const channel = new MessageChannel();
  serveWorkerPort(channel.port1, {
    concurrency: 2,
    handlers: {
      slow_worker: async (_req, { signal }) => {
        await new Promise((resolve, reject) => {
          const t = setTimeout(resolve, 1500);
          signal.addEventListener(
            "abort",
            () => {
              clearTimeout(t);
              workerCanceled = true;
              resolveWorkerCanceled();
              reject(new Error("aborted by deadline"));
            },
            { once: true },
          );
        });
        return { output: "too-late" };
      },
    },
  });
  const pool = new WorkerPool();
  await pool.attachPort(channel.port2);

  try {
    const report = await runtime.run(wfYaml, {
      pool,
      onEvent: (ev) => events.push(ev),
    });
    // Wait for asynchronous MessagePort cancel frame delivery to port1.
    await Promise.race([
      workerCanceledPromise,
      new Promise((_, reject) => setTimeout(() => reject(new Error("timed out waiting for worker cancel")), 500)),
    ]);
    assert.equal(report.succeeded, false);
    assert.equal(report.fallbacksUsed, 0, "on_error fallback must not mask max_duration_ms budget trips");
    assert.match(report.budgetExceeded ?? "", /max_duration_ms budget exceeded/);
    assert.ok(events.some((e) => e.type === "budget_exceeded"));
    assert.equal(workerCanceled, true);
    const slowRes = report.results.find((r) => r.node === "slow_step");
    assert.notEqual(slowRes.fallback_used, true);
    const afterRes = report.results.find((r) => r.node === "after_slow");
    assert.equal(afterRes.status, "skipped");
  } finally {
    pool.close();
    channel.port1.close();
  }

  // CLI `dagobert run` also enforces budget.max_duration_ms promptly against a slow shell command.
  const tmpDir = await mkdtemp(path.join(os.tmpdir(), "dagobert-deadline-cli-"));
  const cliWfPath = path.join(tmpDir, "deadline.yaml");
  await writeFile(
    cliWfPath,
    `name: cli-deadline
budget:
  max_duration_ms: 80
nodes:
  - id: hang
    type: shell
    on_error:
      policy: fallback
      fallback: "should-not-recover"
    with:
      command: "sleep 2"
`,
    "utf8",
  );
  try {
    const t0 = performance.now();
    let failedCli = null;
    try {
      await execFileAsync(nativeBinPath, ["run", cliWfPath]);
    } catch (err) {
      failedCli = err;
    }
    const elapsedMs = performance.now() - t0;
    assert.ok(failedCli, "expected CLI run to fail when max_duration_ms expires");
    assert.ok(elapsedMs < 1500, `expected CLI deadline to interrupt sleep 2 promptly (took ${elapsedMs.toFixed(0)}ms)`);
    assert.match(failedCli.stderr ?? "", /max_duration_ms budget exceeded/);
    const cliResults = JSON.parse(failedCli.stdout);
    assert.equal(cliResults.length, 1);
    assert.equal(cliResults[0].node, "hang");
    assert.equal(cliResults[0].status, "failed");
    assert.notEqual(cliResults[0].fallback_used, true);
  } finally {
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test("executes zero-hop portable extract (json, fenced, between, lines) and map (where, sort_by, select, template) inside WASM without workers", async () => {
  const runtime = await loadRuntime();
  const pipelineYaml = `
name: wasm-extract-and-map
nodes:
  - id: llm_prose
    type: template
    with:
      template: |
        Analysis complete! Ignore inline brace {not: json} and inspect the payload:
        {"team":"core","tickets":[
          {"id":"T-3","service":"svc-router","score":0.91,"note":" brace } and \\"quote\\" safe "},
          {"id":"T-1","service":"svc-auth","score":0.98,"note":"rotate keys"},
          {"id":"T-2","service":"ui-docs","score":0.99,"note":"typo"},
          {"id":"T-4","service":"svc-cache","score":0.40,"note":"low score"},
          {"id":"T-5","service":"svc-worker","score":0.85,"note":"pool tune"}
        ]}

        \`\`\`sql
        SELECT id FROM tickets WHERE priority = 1;
        \`\`\`

        \`\`\`sh
        dagobert eval suite.eval.yaml
        \`\`\`

        <summary>Two urgent service tickets identified.</summary>
        - bullet alpha
        - bullet beta
  - id: extracted_json
    type: extract
    depends_on: [llm_prose]
    with:
      from: llm_prose
      mode: json
  - id: sql_block
    type: extract
    depends_on: [llm_prose]
    with:
      from: llm_prose
      mode: fenced
      language: sql
  - id: summary_tag
    type: extract
    depends_on: [llm_prose]
    with:
      from: llm_prose
      mode: between
      start_delimiter: "<summary>"
      end_delimiter: "</summary>"
  - id: bullets
    type: extract
    depends_on: [llm_prose]
    with:
      from: llm_prose
      mode: lines
      prefix: "- "
      strip_prefix: true
      all: true
  - id: top_svc_tickets
    type: map
    depends_on: [extracted_json]
    with:
      from: extracted_json
      pointer: /tickets
      where:
        - pointer: /service
          starts_with: "svc-"
        - pointer: /score
          gte: 0.8
      sort_by:
        pointer: /score
        order: desc
      offset: 0
      limit: 2
      select:
        id: /id
        svc: /service
        score: /score
  - id: formatted_digest
    type: map
    depends_on: [top_svc_tickets]
    with:
      from: top_svc_tickets
      template: "#{{index}} {{item.id}}@{{item.svc}} ({{item.score}})"
      join_separator: " | "
outputs:
  sql: sql_block
  summary: summary_tag
  bullets: bullets
  digest: formatted_digest
  first_id:
    node: top_svc_tickets
    pointer: /0/id
`;

  // Validate with capabilities: [] to prove extract & map require zero external workers.
  const val = runtime.validate(pipelineYaml, { capabilities: [] });
  assert.equal(val.nodes.find((n) => n.id === "extracted_json").execution, "local");
  assert.equal(val.nodes.find((n) => n.id === "top_svc_tickets").execution, "local");

  const report = await runtime.run(pipelineYaml);
  assert.equal(report.succeeded, true);
  assert.equal(report.outputs.sql, "SELECT id FROM tickets WHERE priority = 1;");
  assert.equal(report.outputs.summary, "Two urgent service tickets identified.");
  assert.deepEqual(JSON.parse(report.outputs.bullets), ["bullet alpha", "bullet beta"]);
  assert.equal(report.outputs.first_id, "T-1");
  assert.equal(report.outputs.digest, "#0 T-1@svc-auth (0.98) | #1 T-3@svc-router (0.91)");
});

test("supports suite defaults, Cartesian matrix sweeps, simulated duration_ms, node_fallback, and substring filter across runtime.eval() and CLI `dagobert eval -filter`", async () => {
  const runtime = await loadRuntime();
  const wfPath = path.join(repoRoot, "examples", "resilient-extract-map.yaml");
  const suitePath = path.join(repoRoot, "examples", "resilient-extract-map.eval.yaml");
  const wfYaml = await readFile(wfPath, "utf8");
  const suiteYaml = await readFile(suitePath, "utf8");

  // 1. WASM validate, plan, zero-key offline run, and full 8-case expanded matrix eval suite
  const val = runtime.validate(wfYaml, {
    capabilities: ["llm"],
    inputs: { incident: "WASM latency check", mode: "offline" },
  });
  assert.equal(val.name, "resilient-extract-map");
  assert.equal(val.budget.max_duration_ms, 10000);
  assert.equal(val.nodes.find((n) => n.id === "llm_triage").on_error, "fallback");

  const wasmOfflineRun = await runtime.run(wfYaml, {
    capabilities: ["llm"],
    inputs: { incident: "WASM latency check", mode: "offline" },
  });
  assert.equal(wasmOfflineRun.succeeded, true);
  assert.equal(wasmOfflineRun.outputs.source, "offline-notes");
  assert.equal(wasmOfflineRun.outputs.top_action_id, "ACT-102");
  assert.equal(wasmOfflineRun.outputs.urgent_count, "2");

  const fullWasmEval = runtime.eval(wfYaml, suiteYaml);
  assert.equal(fullWasmEval.passed, true);
  assert.equal(fullWasmEval.total_cases, 8);
  assert.equal(fullWasmEval.passed_cases, 8);
  assert.equal(fullWasmEval.fallbacks_used, 1);

  // Substring filter selects only matching expanded matrix cases while still validating the full suite upfront.
  const filteredWasmEval = runtime.eval(wfYaml, suiteYaml, { filter: "service=svc-auth" });
  assert.equal(filteredWasmEval.passed, true);
  assert.equal(filteredWasmEval.total_cases, 2);
  assert.deepEqual(
    filteredWasmEval.cases.map((c) => c.name),
    [
      "matrix-llm-prose-sweep [service=svc-auth, priority=1]",
      "matrix-llm-prose-sweep [service=svc-auth, priority=2]",
    ],
  );

  // Filter matching zero cases returns passed: true, total_cases: 0 cleanly.
  const zeroMatchEval = runtime.eval(wfYaml, suiteYaml, { filter: "nonexistent-case-substring" });
  assert.equal(zeroMatchEval.passed, true);
  assert.equal(zeroMatchEval.total_cases, 0);

  // 2. CLI validate, plan, graph, offline run -outputs-only, full eval, and `eval -filter` parity
  const { stdout: cliValOut } = await execFileAsync(nativeBinPath, [
    "validate",
    "-input",
    "incident=CLI check",
    wfPath,
  ]);
  assert.match(cliValOut, /resilient-extract-map: valid \(12 nodes\)/);

  const { stdout: cliPlanOut } = await execFileAsync(nativeBinPath, [
    "plan",
    "-format",
    "json",
    "-input",
    "incident=CLI check",
    wfPath,
  ]);
  const cliPlan = JSON.parse(cliPlanOut);
  assert.equal(cliPlan.budget.max_duration_ms, 10000);
  assert.equal(cliPlan.summary.local_nodes, 11);
  assert.equal(cliPlan.summary.worker_nodes, 1);

  const { stdout: cliRunOut } = await execFileAsync(nativeBinPath, [
    "run",
    "-outputs-only",
    "-input",
    "incident=CLI check",
    wfPath,
  ]);
  const cliOutputs = JSON.parse(cliRunOut);
  assert.equal(cliOutputs.source, "offline-notes");
  assert.equal(cliOutputs.top_action_id, "ACT-102");

  const { stdout: cliFullEvalOut } = await execFileAsync(nativeBinPath, [
    "eval",
    "-format",
    "json",
    suitePath,
  ]);
  const cliFullEval = JSON.parse(cliFullEvalOut);
  assert.equal(cliFullEval.passed, true);
  assert.equal(cliFullEval.total_cases, 8);
  assert.equal(cliFullEval.fallbacks_used, 1);

  const { stdout: cliFilteredOut } = await execFileAsync(nativeBinPath, [
    "eval",
    "-format=json",
    "-filter",
    "service=svc-gateway",
    suitePath,
  ]);
  const cliFiltered = JSON.parse(cliFilteredOut);
  assert.equal(cliFiltered.passed, true);
  assert.equal(cliFiltered.total_cases, 2);
  assert.deepEqual(
    cliFiltered.cases.map((c) => c.name),
    [
      "matrix-llm-prose-sweep [service=svc-gateway, priority=1]",
      "matrix-llm-prose-sweep [service=svc-gateway, priority=2]",
    ],
  );
});

