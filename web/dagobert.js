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
   * without side effects. Optionally checks against worker capabilities and/or inputs.
   */
  validate(yaml, options = {}) {
    let optsJson = "";
    if (Array.isArray(options)) {
      optsJson = JSON.stringify(options);
    } else if (options && (options.capabilities !== undefined || options.inputs !== undefined)) {
      const wireOpts = {};
      if (options.capabilities !== undefined) wireOpts.capabilities = options.capabilities;
      if (options.inputs !== undefined) wireOpts.inputs = options.inputs;
      optsJson = JSON.stringify(wireOpts);
    }
    return this.#withEncoded(yaml, (y) =>
      this.#withEncoded(optsJson, (c) => {
        const ok = this.#exports.dagobert_validate(y.ptr, y.len, c.ptr, c.len);
        const payload = this.#readOutputJson();
        if (!ok || !payload?.ok) {
          throw new DagobertError(payload?.error ?? "Workflow validation failed");
        }
        return {
          name: payload.name,
          budget: payload.budget ?? null,
          inputs: payload.inputs ?? [],
          outputs: payload.outputs ?? [],
          nodes: payload.nodes,
          order: payload.order,
        };
      }),
    );
  }

  /**
   * Validates a YAML workflow and exports its static DAG graph in `"mermaid"` (default),
   * `"dot"`, or `"json"` format without side effects.
   */
  graph(yaml, options = {}) {
    if (typeof this.#exports.dagobert_graph !== "function") {
      throw new DagobertError("dagobert.wasm is missing dagobert_graph");
    }
    let optsStr = "";
    if (typeof options === "string") {
      optsStr = options;
    } else if (options && (options.format !== undefined || options.capabilities !== undefined)) {
      const wireOpts = {};
      if (options.format !== undefined) wireOpts.format = options.format;
      if (options.capabilities !== undefined) wireOpts.capabilities = options.capabilities;
      optsStr = JSON.stringify(wireOpts);
    }
    return this.#withEncoded(yaml, (y) =>
      this.#withEncoded(optsStr, (o) => {
        const ok = this.#exports.dagobert_graph(y.ptr, y.len, o.ptr, o.len);
        const payload = this.#readOutputJson();
        if (!ok || !payload?.ok) {
          throw new DagobertError(payload?.error ?? "Workflow graph export failed");
        }
        return payload.output;
      }),
    );
  }

  /**
   * Validates a YAML workflow and computes a zero-side-effect topological wave
   * execution plan (`"json"` object by default, or `"text"` report when `format === "text"`),
   * predicting `run`, `seeded`, `cached`, `skip_condition`, and `conditional` node actions.
   */
  plan(yaml, options = {}) {
    if (typeof this.#exports.dagobert_plan !== "function") {
      throw new DagobertError("dagobert.wasm is missing dagobert_plan");
    }
    let optsStr = "";
    if (typeof options === "string") {
      optsStr = options;
    } else if (options && typeof options === "object") {
      const wireOpts = {};
      if (options.format !== undefined) wireOpts.format = options.format;
      if (options.capabilities !== undefined) wireOpts.capabilities = options.capabilities;
      if (options.localTypes !== undefined) wireOpts.local_types = options.localTypes;
      if (options.inputs !== undefined) wireOpts.inputs = options.inputs;
      if (options.resumeFrom !== undefined) wireOpts.resume_from = options.resumeFrom;
      if (options.cache !== undefined && options.cache !== false) wireOpts.cache = options.cache;
      if (Object.keys(wireOpts).length > 0) {
        optsStr = JSON.stringify(wireOpts);
      }
    }
    return this.#withEncoded(yaml, (y) =>
      this.#withEncoded(optsStr, (o) => {
        const ok = this.#exports.dagobert_plan(y.ptr, y.len, o.ptr, o.len);
        const payload = this.#readOutputJson();
        if (!ok || !payload?.ok) {
          throw new DagobertError(payload?.error ?? "Workflow execution plan failed");
        }
        return payload.format === "text" ? payload.output : payload.plan;
      }),
    );
  }

  /**
   * Evaluates a declarative `.eval.yaml` offline test suite against a workflow YAML
   * inside WASM using portable zero-hop built-ins and deterministic node `mocks`.
   * Returns a structured `EvalSuiteReport` object by default, or a formatted `"text"`
   * summary when `options === "text"` or `options?.format === "text"`.
   */
  eval(workflowYaml, suiteYaml, options = {}) {
    if (typeof this.#exports.dagobert_eval !== "function") {
      throw new DagobertError("dagobert.wasm is missing dagobert_eval");
    }
    let optsStr = "";
    if (typeof options === "string") {
      optsStr = options;
    } else if (options && typeof options === "object") {
      const wireOpts = {};
      if (options.format !== undefined) wireOpts.format = options.format;
      if (options.filter !== undefined && options.filter !== null) wireOpts.filter = options.filter;
      if (Object.keys(wireOpts).length > 0) {
        optsStr = JSON.stringify(wireOpts);
      }
    }
    return this.#withEncoded(workflowYaml, (w) =>
      this.#withEncoded(suiteYaml, (s) =>
        this.#withEncoded(optsStr, (o) => {
          const ok = this.#exports.dagobert_eval(w.ptr, w.len, s.ptr, s.len, o.ptr, o.len);
          const payload = this.#readOutputJson();
          if (!ok || !payload?.ok) {
            throw new DagobertError(payload?.error ?? "Workflow evaluation failed");
          }
          return payload.format === "text" ? payload.output : payload.report;
        }),
      ),
    );
  }

  /**
   * Executes a YAML workflow, running portable nodes (`template`, `json`, `guard`, `coalesce`,
   * `rank`, `switch`, `chunk`, `aggregate`, `extract`, `map`) synchronously inside WASM and dispatching external
   * nodes through `WorkerPool`.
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
    if (options.inputs !== undefined && options.inputs !== null) {
      sessionOpts.inputs = options.inputs;
    }
    const cacheEnabled = Boolean(options.cache);
    const mutableCacheStore =
      options.cache && typeof options.cache === "object" && !Array.isArray(options.cache)
        ? options.cache
        : null;
    if (options.cache !== undefined && options.cache !== null && options.cache !== false) {
      sessionOpts.cache = options.cache;
    }
    const traceEnabled = Boolean(options.trace);
    if (traceEnabled) {
      sessionOpts.trace = true;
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
    const retryTimers = new Set();
    let deadlineTimer = null;
    const runStartMs = performance.now();
    let aborted = false;
    let budgetExceededEmitted = false;

    const clearRetryTimers = () => {
      if (deadlineTimer !== null) {
        clearTimeout(deadlineTimer);
        deadlineTimer = null;
      }
      for (const t of retryTimers) clearTimeout(t);
      retryTimers.clear();
    };

    const cancelInFlightIds = (cancelIds) => {
      if (!cancelIds || cancelIds.length === 0) return;
      for (const reqId of cancelIds) {
        const transport = inFlightTransports.get(reqId);
        inFlightTransports.delete(reqId);
        if (transport) transport.cancel(reqId);
      }
    };

    const maybeEmitBudgetExceeded = (reason) => {
      if (!reason || budgetExceededEmitted) return;
      budgetExceededEmitted = true;
      clearRetryTimers();
      if (emit) emit({ type: "budget_exceeded", reason });
    };

    try {
      return await new Promise((resolve, reject) => {
        let settled = false;

        const finishRun = () => {
          if (settled) return;
          clearRetryTimers();
          const ok = this.#exports.dagobert_session_report(handle);
          const report = this.#readOutputJson();
          settled = true;
          cleanupAbort();
          if (!ok || !report?.ok) {
            reject(new DagobertError(report?.error ?? "Failed to finalize report"));
            return;
          }
          let cacheSnapshot = undefined;
          if (cacheEnabled && typeof this.#exports.dagobert_session_cache === "function") {
            const cacheOk = this.#exports.dagobert_session_cache(handle);
            const cachePayload = this.#readOutputJson();
            if (cacheOk && cachePayload?.ok) {
              cacheSnapshot = {
                version: cachePayload.version ?? 1,
                entries: cachePayload.entries ?? [],
              };
              if (mutableCacheStore) {
                mutableCacheStore.version = cacheSnapshot.version;
                mutableCacheStore.entries = cacheSnapshot.entries;
              }
            }
          }
          let traceSnapshot = undefined;
          if (traceEnabled && typeof this.#exports.dagobert_session_trace === "function") {
            const traceOk = this.#exports.dagobert_session_trace(handle);
            const tracePayload = this.#readOutputJson();
            if (traceOk && tracePayload?.ok) {
              traceSnapshot = {
                displayTimeUnit: tracePayload.displayTimeUnit ?? "ms",
                traceEvents: tracePayload.traceEvents ?? [],
              };
            }
          }
          const finalReport = {
            succeeded: report.succeeded,
            failed: report.failed,
            skipped: report.skipped,
            conditionSkipped: report.condition_skipped ?? 0,
            cached: report.cached ?? 0,
            fallbacksUsed: report.fallbacks_used ?? 0,
            canceled: report.canceled,
            budgetExceeded: report.budget_exceeded ?? null,
            totalInputTokens: report.total_input_tokens,
            totalOutputTokens: report.total_output_tokens,
            outputs: report.outputs ?? {},
            results: report.results,
          };
          if (cacheSnapshot !== undefined) {
            finalReport.cache = cacheSnapshot;
          }
          if (traceSnapshot !== undefined) {
            finalReport.trace = traceSnapshot;
          }
          resolve(finalReport);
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
          clearRetryTimers();
          const ok = this.#exports.dagobert_session_cancel(handle);
          const cancelRes = this.#readOutputJson();
          if (ok && cancelRes?.cancel_ids) {
            cancelInFlightIds(cancelRes.cancel_ids);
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

        const scheduleRetry = (retryInfo) => {
          if (settled || aborted) return;
          const delayMs = Math.max(0, Number(retryInfo.delay_ms ?? 0));
          if (emit) {
            emit({
              type: "node_retrying",
              index: retryInfo.index,
              node: retryInfo.node,
              attempt: retryInfo.attempt,
              maxAttempts: retryInfo.max_attempts,
              delayMs,
              reason: retryInfo.reason,
            });
          }
          const timer = setTimeout(() => {
            retryTimers.delete(timer);
            if (settled || aborted) return;
            if (typeof this.#exports.dagobert_session_wake_retry !== "function") {
              settled = true;
              clearRetryTimers();
              cleanupAbort();
              reject(new DagobertError("dagobert.wasm is missing dagobert_session_wake_retry"));
              return;
            }
            const woke = this.#exports.dagobert_session_wake_retry(handle, retryInfo.index);
            const wokePayload = this.#readOutputJson();
            if (!woke || !wokePayload?.ok) {
              settled = true;
              clearRetryTimers();
              cleanupAbort();
              reject(new DagobertError(wokePayload?.error ?? "Failed to wake retry timer"));
              return;
            }
            if (wokePayload.budget_exceeded) {
              maybeEmitBudgetExceeded(wokePayload.budget_exceeded);
            }
            pump();
          }, delayMs);
          retryTimers.add(timer);
        };

        const pump = () => {
          if (settled || aborted) return;
          const ok = this.#exports.dagobert_session_step(handle);
          const step = this.#readOutputJson();
          if (!ok || !step?.ok) {
            settled = true;
            clearRetryTimers();
            cleanupAbort();
            reject(new DagobertError(step?.error ?? "Scheduler step failed"));
            return;
          }

          if (step.cached_completed?.length > 0) {
            for (const res of step.cached_completed) {
              if (emit) {
                emit({
                  type: "node_cached",
                  node: res.node,
                  result: res,
                });
              }
            }
            emitCheckpoint();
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

          if (step.skipped_nodes?.length > 0 && emit) {
            for (const sk of step.skipped_nodes) {
              emit({
                type: "node_skipped",
                node: sk.node,
                reason: sk.reason,
              });
            }
          }

          if (step.scheduled_retries?.length > 0) {
            for (const retryInfo of step.scheduled_retries) {
              scheduleRetry(retryInfo);
            }
          }

          if (step.budget_exceeded) {
            maybeEmitBudgetExceeded(step.budget_exceeded);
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
            clearRetryTimers();
            cleanupAbort();
            reject(new DagobertError(completed?.error ?? "Failed to apply worker result"));
            return;
          }
          if (completed.cancel_ids?.length > 0) {
            cancelInFlightIds(completed.cancel_ids);
          }
          if (completed.skipped_nodes?.length > 0 && emit) {
            for (const sk of completed.skipped_nodes) {
              emit({
                type: "node_skipped",
                node: sk.node,
                reason: sk.reason,
              });
            }
          }
          if (completed.retry) {
            scheduleRetry(completed.retry);
            pump();
            return;
          }
          if (emit && completed.result) {
            const res = completed.result;
            emit({
              type: res.status === "succeeded" ? "node_succeeded" : "node_failed",
              node: res.node,
              execution: "worker",
              result: res,
            });
          }
          if (completed.budget_exceeded) {
            maybeEmitBudgetExceeded(completed.budget_exceeded);
          }
          if (completed.result?.status === "succeeded") {
            emitCheckpoint();
          }
          pump();
        };

        const maxDurationMs = created.budget?.max_duration_ms;
        if (
          typeof maxDurationMs === "number" &&
          maxDurationMs > 0 &&
          typeof this.#exports.dagobert_session_note_elapsed === "function"
        ) {
          deadlineTimer = setTimeout(() => {
            deadlineTimer = null;
            if (settled || aborted) return;
            const elapsed = Math.min(
              0xffffffff,
              Math.max(maxDurationMs + 1, Math.round(performance.now() - runStartMs)),
            );
            const ok = this.#exports.dagobert_session_note_elapsed(handle, elapsed >>> 0);
            const payload = this.#readOutputJson();
            if (!ok || !payload?.ok) return;
            if (payload.cancel_ids?.length > 0) {
              cancelInFlightIds(payload.cancel_ids);
            }
            if (payload.skipped_nodes?.length > 0 && emit) {
              for (const sk of payload.skipped_nodes) {
                emit({
                  type: "node_skipped",
                  node: sk.node,
                  reason: sk.reason,
                });
              }
            }
            if (payload.budget_exceeded) {
              maybeEmitBudgetExceeded(payload.budget_exceeded);
            }
            if (payload.done) {
              finishRun();
            }
          }, maxDurationMs + 1);
        }

        pump();
      });
    } finally {
      clearRetryTimers();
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
    const timeoutMs =
      typeof submitMsg.timeout_ms === "number" && submitMsg.timeout_ms > 0
        ? submitMsg.timeout_ms
        : null;
    const timeoutReason = timeoutMs !== null ? `timed out after ${timeoutMs}ms` : null;
    let timedOut = false;
    let timer = null;

    const taskPromise = Promise.resolve().then(() =>
      fn(
        {
          id: submitMsg.id,
          nodeId: submitMsg.node_id,
          with: submitMsg.with ?? {},
          inputs: submitMsg.inputs ?? [],
          workflowInputs: submitMsg.workflow_inputs ?? [],
        },
        {
          signal: controller.signal,
          emitChunk: (delta) => {
            if (!controller.signal.aborted && delta && onChunk) onChunk(String(delta));
          },
        },
      ),
    );
    taskPromise.catch(() => {});

    try {
      const out = await (timeoutMs !== null
        ? Promise.race([
            taskPromise,
            new Promise((_, rejectTimeout) => {
              timer = setTimeout(() => {
                timedOut = true;
                controller.abort();
                rejectTimeout(new Error(timeoutReason));
              }, timeoutMs);
            }),
          ])
        : taskPromise);

      if (timedOut) {
        return {
          type: "result",
          id: submitMsg.id,
          failure: timeoutReason,
          duration_ms: Math.max(0, Math.round(performance.now() - start)),
        };
      }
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
        failure: timedOut
          ? timeoutReason
          : controller.signal.aborted
            ? "canceled"
            : err instanceof Error
              ? err.message
              : String(err),
        duration_ms: Math.max(0, Math.round(performance.now() - start)),
      };
    } finally {
      if (timer !== null) clearTimeout(timer);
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

    const token =
      typeof options.token === "string" && options.token.length > 0 ? options.token : null;
    const protocols = token ? ["dagobert.v1", `bearer.${token}`] : ["dagobert.v1"];

    return new Promise((resolve, reject) => {
      const ws = new WS(url, protocols);
      const transport = new WebSocketWorkerTransport(ws);
      let readyResolved = false;

      const timeoutMs = options.connectTimeoutMs ?? options.timeoutMs ?? 5000;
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
      const timeoutMs =
        typeof submitMsg.timeout_ms === "number" && submitMsg.timeout_ms > 0
          ? submitMsg.timeout_ms
          : null;
      let timer = null;
      if (timeoutMs !== null) {
        const start = performance.now();
        timer = setTimeout(() => {
          const entry = this.#pending.get(submitMsg.id);
          if (!entry) return;
          this.#pending.delete(submitMsg.id);
          this.cancel(submitMsg.id);
          entry.resolve({
            type: "result",
            id: submitMsg.id,
            failure: `timed out after ${timeoutMs}ms`,
            duration_ms: Math.max(0, Math.round(performance.now() - start)),
          });
        }, timeoutMs + 250);
      }
      this.#pending.set(submitMsg.id, { resolve, reject, onChunk, timer });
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
        if (entry.timer) clearTimeout(entry.timer);
        this.#pending.delete(msg.id);
        entry.resolve(msg);
      }
      return;
    }
    if (msg.type === "error" && msg.id) {
      const entry = this.#pending.get(msg.id);
      if (entry) {
        if (entry.timer) clearTimeout(entry.timer);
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
      if (entry.timer) clearTimeout(entry.timer);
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
      const timeoutMs =
        typeof submitMsg.timeout_ms === "number" && submitMsg.timeout_ms > 0
          ? submitMsg.timeout_ms
          : null;
      let timer = null;
      if (timeoutMs !== null) {
        const start = performance.now();
        timer = setTimeout(() => {
          const entry = this.#pending.get(submitMsg.id);
          if (!entry) return;
          this.#pending.delete(submitMsg.id);
          this.cancel(submitMsg.id);
          entry.resolve({
            type: "result",
            id: submitMsg.id,
            failure: `timed out after ${timeoutMs}ms`,
            duration_ms: Math.max(0, Math.round(performance.now() - start)),
          });
        }, timeoutMs + 250);
      }
      this.#pending.set(submitMsg.id, { resolve, reject, onChunk, timer });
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
      if (entry.timer) clearTimeout(entry.timer);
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
        if (entry.timer) clearTimeout(entry.timer);
        this.#pending.delete(msg.id);
        entry.resolve(msg);
      }
    }
  }
}
