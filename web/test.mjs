// End-to-end integration suite for dagobert.wasm, the browser SDK (web/dagobert.js),
// MessagePort Web Workers (web/web-worker.js), and a live loopback `dagobert worker`.
//
// Run with Node 20+:
//   node web/test.mjs

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";
import net from "node:net";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { Dagobert, DagobertError, WorkerPool } from "./dagobert.js";
import { serveWorkerPort } from "./web-worker.js";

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
    assert.ok(pool.capabilities().includes("shell"));
    assert.ok(pool.capabilities().includes("llm"));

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
  } finally {
    pool.close();
    child.kill("SIGTERM");
    await new Promise((resolve) => child.once("exit", resolve));
  }
});
