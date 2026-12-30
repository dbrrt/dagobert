export class DagobertError extends Error {}

export interface Usage {
  model?: string;
  input_tokens?: number;
  output_tokens?: number;
}

export interface NodeResult {
  node: string;
  status: "succeeded" | "failed" | "skipped";
  output?: string;
  error?: string;
  usage?: Usage;
}

export interface Report {
  succeeded: boolean;
  failed: number;
  skipped: number;
  canceled: boolean;
  totalInputTokens: number;
  totalOutputTokens: number;
  results: NodeResult[];
}

export interface NodeSummary {
  id: string;
  type: string;
  depends_on: string[];
  execution: "local" | "worker";
}

export interface ValidationSummary {
  name: string;
  nodes: NodeSummary[];
  order: string[];
}

export type DagobertEvent =
  | { type: "node_started"; id: string; node: string; nodeType: string; execution: "worker" }
  | { type: "node_chunk"; id: string; node: string; delta: string }
  | { type: "node_succeeded"; node: string; execution: "local" | "worker"; result: NodeResult }
  | { type: "node_failed"; node: string; execution: "local" | "worker"; result: NodeResult }
  | { type: "checkpoint"; checkpoint: NodeResult[] };

export interface HandlerRequest {
  id: string;
  nodeId: string;
  with: Record<string, unknown>;
  inputs: Array<{ node: string; output: string }>;
}

export interface HandlerContext {
  signal: AbortSignal;
  emitChunk: (delta: string) => void;
}

export type NodeHandler = (
  request: HandlerRequest,
  context: HandlerContext,
) => Promise<string | { output?: string; failure?: string; usage?: Usage }>;

export interface RunOptions {
  pool?: WorkerPool;
  handlers?: Record<string, NodeHandler>;
  concurrency?: number;
  localTypes?: string[];
  capabilities?: string[];
  resumeFrom?: NodeResult[];
  signal?: AbortSignal;
  onEvent?: (event: DagobertEvent) => void;
  onCheckpoint?: (checkpoint: NodeResult[]) => void;
}

export class Dagobert {
  static load(
    source: string | URL | Response | BufferSource | WebAssembly.Module,
  ): Promise<Dagobert>;
  validate(yaml: string, options?: { capabilities?: string[] }): ValidationSummary;
  run(yaml: string, options?: RunOptions): Promise<Report>;
}

export class WorkerPool {
  constructor();
  registerHandler(nodeType: string, handler: NodeHandler): this;
  connectWebSocket(
    url: string,
    options?: { connectTimeoutMs?: number; WebSocket?: typeof WebSocket },
  ): Promise<WebSocketWorkerTransport>;
  attachPort(
    portOrWorker: MessagePort | Worker,
    options?: { connectTimeoutMs?: number },
  ): Promise<MessagePortWorkerTransport>;
  capabilities(): string[];
  close(): void;
}

export class WebSocketWorkerTransport {
  readonly capabilities: string[];
  readonly concurrency: number;
  readonly inFlight: number;
  isOpen(): boolean;
  close(): void;
}

export class MessagePortWorkerTransport {
  readonly capabilities: string[];
  readonly concurrency: number;
  readonly inFlight: number;
  isOpen(): boolean;
  close(): void;
}
