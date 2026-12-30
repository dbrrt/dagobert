// Web Worker / MessagePort protocol server for browser-local Dagobert workers.
//
// Example inside a browser Worker (`worker.js`):
//   import { serveWorkerPort } from "./web-worker.js";
//   serveWorkerPort(self, {
//     concurrency: 4,
//     handlers: {
//       embed: async ({ with: cfg, inputs }, { signal, emitChunk }) => { ... },
//     },
//   });

export function serveWorkerPort(port, options = {}) {
  const concurrency = options.concurrency ?? 4;
  const handlers = new Map(Object.entries(options.handlers ?? {}));
  const active = new Map();

  const send = (msg) => {
    port.postMessage(msg);
  };

  const sendReady = () => {
    send({
      type: "ready",
      protocol: 1,
      capabilities: Array.from(handlers.keys()),
      concurrency,
    });
  };

  const onMessage = async (ev) => {
    const msg = ev && typeof ev === "object" && "data" in ev ? ev.data : ev;
    if (!msg || typeof msg !== "object") return;

    if (msg.type === "hello") {
      sendReady();
      return;
    }

    if (msg.type === "ping") {
      send({ type: "pong", ts: msg.ts ?? 0 });
      return;
    }

    if (msg.type === "cancel") {
      const ctrl = active.get(msg.id);
      if (ctrl) ctrl.abort();
      return;
    }

    if (msg.type === "submit") {
      const handler = handlers.get(msg.node_type);
      if (!handler) {
        send({
          type: "result",
          id: msg.id,
          failure: `unknown node type "${msg.node_type}"`,
          duration_ms: 0,
        });
        return;
      }

      send({ type: "ack", id: msg.id });

      const controller = new AbortController();
      active.set(msg.id, controller);
      const start = performance.now();

      try {
        const res = await handler(
          {
            id: msg.id,
            nodeId: msg.node_id,
            with: msg.with ?? {},
            inputs: msg.inputs ?? [],
          },
          {
            signal: controller.signal,
            emitChunk: (delta) => {
              if (!controller.signal.aborted && delta) {
                send({ type: "chunk", id: msg.id, delta: String(delta) });
              }
            },
          },
        );

        const duration_ms = Math.max(0, Math.round(performance.now() - start));
        if (controller.signal.aborted) {
          send({ type: "result", id: msg.id, failure: "canceled", duration_ms });
          return;
        }
        const norm = typeof res === "string" ? { output: res } : (res ?? {});
        const outMsg = { type: "result", id: msg.id, duration_ms };
        if (norm.output) outMsg.output = String(norm.output);
        if (norm.failure) outMsg.failure = String(norm.failure);
        if (norm.usage) outMsg.usage = norm.usage;
        send(outMsg);
      } catch (err) {
        const duration_ms = Math.max(0, Math.round(performance.now() - start));
        send({
          type: "result",
          id: msg.id,
          failure: controller.signal.aborted
            ? "canceled"
            : err instanceof Error
              ? err.message
              : String(err),
          duration_ms,
        });
      } finally {
        active.delete(msg.id);
      }
    }
  };

  if (typeof port.addEventListener === "function") {
    port.addEventListener("message", onMessage);
  } else if (typeof port.on === "function") {
    port.on("message", onMessage);
  } else {
    port.onmessage = onMessage;
  }

  if (typeof port.start === "function") {
    port.start();
  }

  return { sendReady };
}
