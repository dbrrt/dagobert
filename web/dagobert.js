// Standalone browser & worker runtime for dagobert.wasm.
// Zero external dependencies; runs in browsers, Web Workers, edge workers, and Node 20+.

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export class DagobertError extends Error {
  constructor(message) {
    super(message);
    this.name = "DagobertError";
  }
}

/**
 * Wraps a compiled `dagobert.wasm` instance and orchestrates hybrid execution
 * across zero-hop in-WASM nodes and low-latency worker pools.
 */
export class Dagobert {
  #exports;

  constructor(instance) {
    this.#exports = instance.exports;
    if (typeof this.#exports._initialize === "function") {
      this.#exports._initialize();
    }
    const abi = this.#exports.dagobert_abi_version();
    if (abi !== 1) {
      throw new DagobertError(`Unsupported dagobert.wasm ABI version: ${abi}`);
    }
  }

  /**
   * Loads `dagobert.wasm` from a URL, Response, BufferSource, or WebAssembly.Module.
   */
  static async load(source) {
    if (source instanceof WebAssembly.Module) {
      const instance = await WebAssembly.instantiate(source, {});
      return new Dagobert(instance);
    }
    if (typeof source === "string" || (typeof URL !== "undefined" && source instanceof URL)) {
      const response = await fetch(source);
      if (!response.ok) {
        throw new DagobertError(`Failed to fetch WASM (${response.status})`);
      }
      source = response;
    }
    if (typeof Response !== "undefined" && source instanceof Response) {
      if (typeof WebAssembly.instantiateStreaming === "function") {
        try {
          const { instance } = await WebAssembly.instantiateStreaming(source.clone(), {});
          return new Dagobert(instance);
        } catch {
          // Fall back if server omitted application/wasm MIME type.
        }
      }
      const bytes = await source.arrayBuffer();
      const { instance } = await WebAssembly.instantiate(bytes, {});
      return new Dagobert(instance);
    }
    const { instance } = await WebAssembly.instantiate(source, {});
    return new Dagobert(instance);
  }

  #writeBytes(bytes) {
    if (bytes.byteLength === 0) return { ptr: 0, len: 0 };
    const ptr = this.#exports.dagobert_alloc(bytes.byteLength);
    if (!ptr) throw new DagobertError("WASM out of memory");
    new Uint8Array(this.#exports.memory.buffer, ptr, bytes.byteLength).set(bytes);
    return { ptr, len: bytes.byteLength };
  }

  #freeBytes(slice) {
    if (slice.ptr && slice.len > 0) {
      this.#exports.dagobert_free(slice.ptr, slice.len);
    }
  }

  #readOutputJson() {
    const ptr = this.#exports.dagobert_output_ptr();
    const len = this.#exports.dagobert_output_len();
    if (!ptr || len === 0) return null;
    const text = decoder.decode(new Uint8Array(this.#exports.memory.buffer, ptr, len));
    return JSON.parse(text);
  }

  #withEncoded(str, fn) {
    const slice = this.#writeBytes(encoder.encode(str));
    try {
      return fn(slice);
    } finally {
      this.#freeBytes(slice);
    }
  }

  /**
   * Validates a YAML workflow, DAG structure, and node configurations inside WASM
   * without side effects. Optionally checks against a list of worker capabilities.
   */
  validate(yaml, options = {}) {
    const capsJson = options.capabilities ? JSON.stringify(options.capabilities) : "";
    return this.#withEncoded(yaml, (y) =>
      this.#withEncoded(capsJson, (c) => {
        const ok = this.#exports.dagobert_validate(y.ptr, y.len, c.ptr, c.len);
        const payload = this.#readOutputJson();
        if (!ok || !payload?.ok) {
          throw new DagobertError(payload?.error ?? "Workflow validation failed");
        }
        return {
          name: payload.name,
          nodes: payload.nodes,
          order: payload.order,
        };
      }),
    );
  }

  /**
   * Executes a YAML workflow, running portable nodes (`template`, `json`, `guard`)
   * synchronously inside WASM and dispatching external nodes through `WorkerPool`.
   */
  async run(yaml, options = {}) {
    let pool = options.pool ?? null;
    if (!pool && options.handlers) {
      pool = new WorkerPool();
      for (const [nodeType, handler] of Object.entries(options.handlers)) {
        pool.registerHandler(nodeType, handler);
      }
    }

    const sessionOpts = {
      concurrency: options.concurrency ?? 4,
    };
    if (options.localTypes) {
      sessionOpts.local_types = options.localTypes;
    }
    if (options.capabilities) {
      sessionOpts.capabilities = options.capabilities;
    } else if (pool) {
      sessionOpts.capabilities = pool.capabilities();
    }
    if (options.resumeFrom) {
      sessionOpts.resume_from = options.resumeFrom;
    }

    const emit = typeof options.onEvent === "function" ? options.onEvent : null;
    const optsStr = JSON.stringify(sessionOpts);

    const handle = this.#withEncoded(yaml, (y) =>
      this.#withEncoded(optsStr, (o) => this.#exports.dagobert_session_new(y.ptr, y.len, o.ptr, o.len)),
    );
    const created = this.#readOutputJson();
    if (!handle || !created?.ok) {
      throw new DagobertError(created?.error ?? "Failed to create workflow session");
    }

    const inFlightTransports = new Map();
    let aborted = false;

    try {
      return await new Promise((resolve, reject) => {
        let settled = false;

        const finishRun = () => {
          if (settled) return;
          const ok = this.#exports.dagobert_session_report(handle);
          const report = this.#readOutputJson();
          settled = true;
          cleanupAbort();
          if (!ok || !report?.ok) {
            reject(new DagobertError(report?.error ?? "Failed to finalize report"));
            return;
          }
          resolve({
            succeeded: report.succeeded,
            failed: report.failed,
            skipped: report.skipped,
            canceled: report.canceled,
            totalInputTokens: report.total_input_tokens,
            totalOutputTokens: report.total_output_tokens,
            results: report.results,
          });
        };

        const emitCheckpoint = () => {
          if (!emit && typeof options.onCheckpoint !== "function") return;
          if (this.#exports.dagobert_session_checkpoint(handle)) {
            const cp = this.#readOutputJson()?.checkpoint ?? [];
            if (typeof options.onCheckpoint === "function") options.onCheckpoint(cp);
            if (emit) emit({ type: "checkpoint", checkpoint: cp });
          }
        };

        const onAbort = () => {
          if (aborted || settled) return;
          aborted = true;
          const ok = this.#exports.dagobert_session_cancel(handle);
          const cancelRes = this.#readOutputJson();
          if (ok && cancelRes?.cancel_ids) {
            for (const reqId of cancelRes.cancel_ids) {
              const transport = inFlightTransports.get(reqId);
              inFlightTransports.delete(reqId);
              if (transport) transport.cancel(reqId);
            }
          }
          finishRun();
        };

        const cleanupAbort = () => {
          if (options.signal) {
            options.signal.removeEventListener("abort", onAbort);
          }
        };

        if (options.signal) {
          if (options.signal.aborted) {
            onAbort();
            return;
          }
          options.signal.addEventListener("abort", onAbort, { once: true });
        }

        const pump = () => {
          if (settled || aborted) return;
          const ok = this.#exports.dagobert_session_step(handle);
          const step = this.#readOutputJson();
          if (!ok || !step?.ok) {
            settled = true;
            cleanupAbort();
            reject(new DagobertError(step?.error ?? "Scheduler step failed"));
            return;
          }

          if (step.local_completed?.length > 0) {
            for (const res of step.local_completed) {
              if (emit) {
                emit({
                  type: res.status === "succeeded" ? "node_succeeded" : "node_failed",
                  node: res.node,
                  execution: "local",
                  result: res,
                });
              }
            }
            emitCheckpoint();
          }

          for (const submitMsg of step.dispatch) {
            if (!pool) {
              handleWorkerResult({
                type: "result",
                id: submitMsg.id,
                failure: `No worker pool configured for node "${submitMsg.node_id}" (${submitMsg.node_type})`,
                duration_ms: 0,
              });
              continue;
            }

            if (emit) {
              emit({
                type: "node_started",
                id: submitMsg.id,
                node: submitMsg.node_id,
                nodeType: submitMsg.node_type,
                execution: "worker",
              });
            }

            let chosen = null;
            try {
              chosen = pool.selectWorker(submitMsg.node_type);
            } catch (err) {
              handleWorkerResult({
                type: "result",
                id: submitMsg.id,
                failure: err instanceof Error ? err.message : String(err),
                duration_ms: 0,
              });
              continue;
            }

            inFlightTransports.set(submitMsg.id, chosen);
            chosen
              .submit(submitMsg, (delta) => {
                if (!aborted && emit) {
                  emit({
                    type: "node_chunk",
                    id: submitMsg.id,
                    node: submitMsg.node_id,
                    delta,
                  });
                }
              })
              .then((resultMsg) => {
                inFlightTransports.delete(submitMsg.id);
                handleWorkerResult(resultMsg);
              })
              .catch((err) => {
                inFlightTransports.delete(submitMsg.id);
                handleWorkerResult({
                  type: "result",
                  id: submitMsg.id,
                  failure: err instanceof Error ? err.message : String(err),
                  duration_ms: 0,
                });
              });
          }

          if (step.done) {
            finishRun();
          }
        };

        const handleWorkerResult = (resultMsg) => {
          if (settled || aborted) return;
          const wire = JSON.stringify(resultMsg);
          const ok = this.#withEncoded(wire, (r) =>
            this.#exports.dagobert_session_complete(handle, r.ptr, r.len),
          );
          const completed = this.#readOutputJson();
          if (!ok || !completed?.ok) {
            settled = true;
            cleanupAbort();
            reject(new DagobertError(completed?.error ?? "Failed to apply worker result"));
            return;
          }
          if (emit) {
            const res = completed.result;
            emit({
              type: res.status === "succeeded" ? "node_succeeded" : "node_failed",
              node: res.node,
              execution: "worker",
              result: res,
            });
          }
          if (completed.result?.status === "succeeded") {
            emitCheckpoint();
          }
          pump();
        };

        pump();
      });
    } finally {
      this.#exports.dagobert_session_free(handle);
    }
  }
}

/**
 * Routes tasks across local Web Workers (`MessagePort`), remote persistent
 * `WebSocket` workers, and inline JS async handlers using least-loaded selection.
 */
export class WorkerPool {
  #workers = new Set();
  #inline = new InlineWorkerTransport();

  constructor() {
    this.#workers.add(this.#inline);
  }

  registerHandler(nodeType, handler) {
    this.#inline.register(nodeType, handler);
    return this;
  }

  async connectWebSocket(url, options = {}) {
    const transport = await WebSocketWorkerTransport.connect(url, options);
    this.#workers.add(transport);
    return transport;
  }

  async attachPort(portOrWorker, options = {}) {
    const transport = await MessagePortWorkerTransport.connect(portOrWorker, options);
    this.#workers.add(transport);
    return transport;
  }

  capabilities() {
    const set = new Set();
    for (const w of this.#workers) {
      if (!w.isOpen()) continue;
      for (const cap of w.capabilities) set.add(cap);
    }
    return Array.from(set);
  }

  selectWorker(nodeType) {
    let best = null;
    let bestScore = -Infinity;
    for (const w of this.#workers) {
      if (!w.isOpen() || !w.supports(nodeType)) continue;
      const available = w.concurrency - w.inFlight;
      if (available > bestScore) {
        bestScore = available;
        best = w;
      }
    }
    if (!best) {
      throw new DagobertError(`No connected worker supports node type "${nodeType}"`);
    }
    return best;
  }

  close() {
    for (const w of this.#workers) {
      w.close();
    }
  }
}

class InlineWorkerTransport {
  #handlers = new Map();
  #active = new Map();
  concurrency = 16;

  get capabilities() {
    return Array.from(this.#handlers.keys());
  }

  get inFlight() {
    return this.#active.size;
  }

  isOpen() {
    return this.#handlers.size > 0;
  }

  supports(nodeType) {
    return this.#handlers.has(nodeType);
  }

  register(nodeType, fn) {
    this.#handlers.set(nodeType, fn);
  }

  async submit(submitMsg, onChunk) {
    const fn = this.#handlers.get(submitMsg.node_type);
    if (!fn) {
      return {
        type: "result",
        id: submitMsg.id,
        failure: `Unknown inline handler "${submitMsg.node_type}"`,
        duration_ms: 0,
      };
    }
    const controller = new AbortController();
    this.#active.set(submitMsg.id, controller);
    const start = performance.now();
    try {
      const out = await fn(
        {
          id: submitMsg.id,
          nodeId: submitMsg.node_id,
          with: submitMsg.with ?? {},
          inputs: submitMsg.inputs ?? [],
        },
        {
          signal: controller.signal,
          emitChunk: (delta) => {
            if (delta && onChunk) onChunk(String(delta));
          },
        },
      );
      if (controller.signal.aborted) {
        return {
          type: "result",
          id: submitMsg.id,
          failure: "canceled",
          duration_ms: Math.max(0, Math.round(performance.now() - start)),
        };
      }
      const normalized = typeof out === "string" ? { output: out } : (out ?? {});
      const msg = {
        type: "result",
        id: submitMsg.id,
        duration_ms: Math.max(0, Math.round(performance.now() - start)),
      };
      if (normalized.output) msg.output = String(normalized.output);
      if (normalized.failure) msg.failure = String(normalized.failure);
      if (normalized.usage) msg.usage = normalized.usage;
      return msg;
    } catch (err) {
      return {
        type: "result",
        id: submitMsg.id,
        failure: controller.signal.aborted
          ? "canceled"
          : err instanceof Error
            ? err.message
            : String(err),
        duration_ms: Math.max(0, Math.round(performance.now() - start)),
      };
    } finally {
      this.#active.delete(submitMsg.id);
    }
  }

  cancel(id) {
    const controller = this.#active.get(id);
    if (controller) controller.abort();
  }

  close() {
    for (const controller of this.#active.values()) controller.abort();
    this.#active.clear();
  }
}

export class WebSocketWorkerTransport {
  #ws;
  #pending = new Map();
  #open = false;
  capabilities = [];
  concurrency = 1;

  constructor(ws) {
    this.#ws = ws;
  }

  static connect(url, options = {}) {
    const WS = options.WebSocket ?? globalThis.WebSocket;
    if (!WS) throw new DagobertError("Global WebSocket API is not available");

    return new Promise((resolve, reject) => {
      const ws = new WS(url);
      const transport = new WebSocketWorkerTransport(ws);
      let readyResolved = false;

      const timeoutMs = options.connectTimeoutMs ?? 5000;
      const timer = setTimeout(() => {
        if (!readyResolved) {
          readyResolved = true;
          try {
            ws.close();
          } catch {}
          reject(new DagobertError(`Timed out connecting to worker ${url}`));
        }
      }, timeoutMs);

      ws.addEventListener("open", () => {
        transport.#open = true;
      });

      ws.addEventListener("message", (ev) => {
        const raw = typeof ev.data === "string" ? ev.data : decoder.decode(ev.data);
        let msg;
        try {
          msg = JSON.parse(raw);
        } catch {
          return;
        }

        if (msg.type === "ready") {
          transport.capabilities = Array.isArray(msg.capabilities) ? msg.capabilities : [];
          transport.concurrency = typeof msg.concurrency === "number" ? msg.concurrency : 1;
          if (!readyResolved) {
            readyResolved = true;
            clearTimeout(timer);
            resolve(transport);
          }
          return;
        }

        transport.#handleFrame(msg);
      });

      ws.addEventListener("error", () => {
        if (!readyResolved) {
          readyResolved = true;
          clearTimeout(timer);
          reject(new DagobertError(`WebSocket error connecting to ${url}`));
        }
      });

      ws.addEventListener("close", () => {
        transport.#open = false;
        if (!readyResolved) {
          readyResolved = true;
          clearTimeout(timer);
          reject(new DagobertError(`Worker WebSocket closed before ready (${url})`));
        }
        transport.#failAll("worker WebSocket connection closed");
      });
    });
  }

  get inFlight() {
    return this.#pending.size;
  }

  isOpen() {
    return this.#open;
  }

  supports(nodeType) {
    return this.capabilities.includes(nodeType);
  }

  submit(submitMsg, onChunk) {
    if (!this.#open) {
      return Promise.reject(new DagobertError("Worker WebSocket is not open"));
    }
    return new Promise((resolve, reject) => {
      this.#pending.set(submitMsg.id, { resolve, reject, onChunk });
      this.#ws.send(JSON.stringify(submitMsg));
    });
  }

  cancel(id) {
    if (this.#open) {
      try {
        this.#ws.send(JSON.stringify({ type: "cancel", id }));
      } catch {}
    }
  }

  close() {
    this.#open = false;
    try {
      this.#ws.close();
    } catch {}
    this.#failAll("worker closed");
  }

  #handleFrame(msg) {
    if (msg.type === "chunk") {
      const entry = this.#pending.get(msg.id);
      if (entry?.onChunk && typeof msg.delta === "string") {
        entry.onChunk(msg.delta);
      }
      return;
    }
    if (msg.type === "result") {
      const entry = this.#pending.get(msg.id);
      if (entry) {
        this.#pending.delete(msg.id);
        entry.resolve(msg);
      }
      return;
    }
    if (msg.type === "error" && msg.id) {
      const entry = this.#pending.get(msg.id);
      if (entry) {
        this.#pending.delete(msg.id);
        entry.resolve({
          type: "result",
          id: msg.id,
          failure: msg.message ?? "worker protocol error",
          duration_ms: 0,
        });
      }
    }
  }

  #failAll(reason) {
    for (const [id, entry] of this.#pending.entries()) {
      entry.resolve({
        type: "result",
        id,
        failure: reason,
        duration_ms: 0,
      });
    }
    this.#pending.clear();
  }
}

export class MessagePortWorkerTransport {
  #port;
  #pending = new Map();
  #open = true;
  capabilities = [];
  concurrency = 1;

  constructor(port) {
    this.#port = port;
  }

  static connect(portOrWorker, options = {}) {
    return new Promise((resolve, reject) => {
      const transport = new MessagePortWorkerTransport(portOrWorker);
      let readyResolved = false;

      const timeoutMs = options.connectTimeoutMs ?? 3000;
      const timer = setTimeout(() => {
        if (!readyResolved) {
          readyResolved = true;
          reject(new DagobertError("Timed out waiting for Web Worker ready message"));
        }
      }, timeoutMs);

      const onMessage = (ev) => {
        const msg = ev && typeof ev === "object" && "data" in ev ? ev.data : ev;
        if (!msg || typeof msg !== "object") return;

        if (msg.type === "ready") {
          transport.capabilities = Array.isArray(msg.capabilities) ? msg.capabilities : [];
          transport.concurrency = typeof msg.concurrency === "number" ? msg.concurrency : 1;
          if (!readyResolved) {
            readyResolved = true;
            clearTimeout(timer);
            resolve(transport);
          }
          return;
        }
        transport.#handleFrame(msg);
      };

      if (typeof portOrWorker.addEventListener === "function") {
        portOrWorker.addEventListener("message", onMessage);
      } else if (typeof portOrWorker.on === "function") {
        portOrWorker.on("message", onMessage);
      } else {
        portOrWorker.onmessage = onMessage;
      }

      if (typeof portOrWorker.start === "function") {
        portOrWorker.start();
      }
      portOrWorker.postMessage({ type: "hello", protocol: 1 });
    });
  }

  get inFlight() {
    return this.#pending.size;
  }

  isOpen() {
    return this.#open;
  }

  supports(nodeType) {
    return this.capabilities.includes(nodeType);
  }

  submit(submitMsg, onChunk) {
    if (!this.#open) {
      return Promise.reject(new DagobertError("MessagePort worker is closed"));
    }
    return new Promise((resolve, reject) => {
      this.#pending.set(submitMsg.id, { resolve, reject, onChunk });
      this.#port.postMessage(submitMsg);
    });
  }

  cancel(id) {
    if (this.#open) {
      this.#port.postMessage({ type: "cancel", id });
    }
  }

  close() {
    this.#open = false;
    if (typeof this.#port.terminate === "function") {
      this.#port.terminate();
    } else if (typeof this.#port.close === "function") {
      this.#port.close();
    }
    for (const [id, entry] of this.#pending.entries()) {
      entry.resolve({ type: "result", id, failure: "worker closed", duration_ms: 0 });
    }
    this.#pending.clear();
  }

  #handleFrame(msg) {
    if (msg.type === "chunk") {
      const entry = this.#pending.get(msg.id);
      if (entry?.onChunk && typeof msg.delta === "string") {
        entry.onChunk(msg.delta);
      }
      return;
    }
    if (msg.type === "result") {
      const entry = this.#pending.get(msg.id);
      if (entry) {
        this.#pending.delete(msg.id);
        entry.resolve(msg);
      }
    }
  }
}
