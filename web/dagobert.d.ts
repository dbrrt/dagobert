export class DagobertError extends Error {}

export interface Usage {
  model?: string;
  input_tokens?: number;
  output_tokens?: number;
}

export interface TokenBudget {
  max_input_tokens?: number;
  max_output_tokens?: number;
  max_total_tokens?: number;
  max_duration_ms?: number;
}

export interface RetryPolicy {
  max_attempts?: number;
  backoff_ms?: number;
  max_backoff_ms?: number;
}

export interface NodeResult {
  node: string;
  status: "succeeded" | "failed" | "skipped";
  output?: string;
  error?: string;
  usage?: Usage;
  attempts?: number;
  cached?: boolean;
  fallback_used?: boolean;
}

export type InputType = "string" | "integer" | "number" | "boolean" | "json";

export interface InputSpec {
  name: string;
  type: InputType;
  required: boolean;
  default?: string | null;
  description?: string;
}

export interface OutputSpec {
  name: string;
  node: string;
  pointer?: string | null;
  default?: string | null;
  optional?: boolean;
  description?: string;
}

export interface CacheEntry {
  key: string;
  node_type: string;
  output: string;
  usage?: Usage;
}

export interface CacheStore {
  version: number;
  entries: CacheEntry[];
}

export interface TraceEventArgs {
  name?: string;
  node?: string;
  type?: string;
  attempt?: number;
  status?: string;
  reason?: string;
  backoff_ms?: number;
  model?: string;
  input_tokens?: number;
  output_tokens?: number;
  failed?: number;
  skipped?: number;
  condition_skipped?: number;
  cached_nodes?: number;
  fallbacks_used?: number;
  cached?: boolean;
  fallback_used?: boolean;
  canceled?: boolean;
  budget_exceeded?: string;
}

export interface TraceEvent {
  name: string;
  cat: string;
  ph: string;
  ts?: number;
  dur?: number;
  s?: string;
  pid: number;
  tid: number;
  args: TraceEventArgs;
}

export interface TraceDocument {
  displayTimeUnit: string;
  traceEvents: TraceEvent[];
}

export interface Report {
  succeeded: boolean;
  failed: number;
  skipped: number;
  conditionSkipped: number;
  cached: number;
  fallbacksUsed: number;
  canceled: boolean;
  budgetExceeded: string | null;
  totalInputTokens: number;
  totalOutputTokens: number;
  outputs: Record<string, string>;
  results: NodeResult[];
  cache?: CacheStore;
  trace?: TraceDocument;
}

export interface NodeSummary {
  id: string;
  type: string;
  depends_on: string[];
  execution: "local" | "worker";
  timeout_ms?: number | null;
  max_attempts?: number;
  retry?: RetryPolicy;
  on_error?: "fail" | "fallback";
  join?: "all" | "any";
  has_when?: boolean;
  cache?: boolean;
}

export interface ValidationSummary {
  name: string;
  budget: TokenBudget | null;
  inputs: InputSpec[];
  outputs: OutputSpec[];
  nodes: NodeSummary[];
  order: string[];
}

export type DagobertEvent =
  | { type: "node_started"; id: string; node: string; nodeType: string; execution: "worker" }
  | { type: "node_chunk"; id: string; node: string; delta: string }
  | {
      type: "node_retrying";
      index: number;
      node: string;
      attempt: number;
      maxAttempts: number;
      delayMs: number;
      reason: string;
    }
  | { type: "node_skipped"; node: string; reason: string }
  | { type: "node_cached"; node: string; result: NodeResult }
  | { type: "node_succeeded"; node: string; execution: "local" | "worker"; result: NodeResult }
  | { type: "node_failed"; node: string; execution: "local" | "worker"; result: NodeResult }
  | { type: "budget_exceeded"; reason: string }
  | { type: "checkpoint"; checkpoint: NodeResult[] };

export interface HandlerRequest {
  id: string;
  nodeId: string;
  with: Record<string, unknown>;
  inputs: Array<{ node: string; output: string }>;
  workflowInputs: Array<{ node: string; output: string }>;
}

export interface HandlerContext {
  signal: AbortSignal;
  emitChunk: (delta: string) => void;
}

export type NodeHandler = (
  request: HandlerRequest,
  context: HandlerContext,
) => Promise<string | { output?: string; failure?: string; usage?: Usage }>;

export interface ValidateOptions {
  capabilities?: string[];
  inputs?: Record<string, unknown>;
}

export type GraphFormat = "mermaid" | "dot" | "json";

export interface GraphOptions {
  format?: GraphFormat;
  capabilities?: string[];
}

export type PlanFormat = "json" | "text";

export type PlannedNodeAction =
  | "run"
  | "seeded"
  | "cached"
  | "skip_condition"
  | "conditional";

export interface PlannedInput {
  name: string;
  type: InputType;
  required: boolean;
  value: string;
}

export interface PlannedOutput {
  name: string;
  node: string;
  pointer?: string | null;
  default?: string | null;
  optional?: boolean;
  description?: string;
  source_action: PlannedNodeAction;
}

export interface PlannedNode {
  id: string;
  type: string;
  wave: number;
  execution: "local" | "worker";
  action: PlannedNodeAction;
  reason?: string | null;
  depends_on: string[];
  join: "all" | "any";
  when?: string | null;
  cache?: boolean;
  cache_key?: string | null;
  timeout_ms?: number | null;
  max_attempts: number;
  on_error?: "fail" | "fallback";
}

export interface ExecutionWave {
  wave: number;
  width: number;
  nodes: PlannedNode[];
}

export interface ExecutionPlanSummary {
  total_nodes: number;
  total_waves: number;
  max_parallelism: number;
  local_nodes: number;
  worker_nodes: number;
  run: number;
  seeded: number;
  cached: number;
  skip_condition: number;
  conditional: number;
}

export interface ExecutionPlan {
  name: string;
  budget: TokenBudget | null;
  summary: ExecutionPlanSummary;
  inputs: PlannedInput[];
  outputs: PlannedOutput[];
  waves: ExecutionWave[];
  nodes: PlannedNode[];
}

export interface PlanOptions {
  format?: PlanFormat;
  capabilities?: string[];
  localTypes?: string[];
  inputs?: Record<string, unknown>;
  resumeFrom?: NodeResult[];
  cache?: boolean | CacheStore | CacheEntry[];
}

/** Built-in node types that execute zero-hop inside `dagobert.wasm` without workers. */
export type PortableNodeType =
  | "template"
  | "json"
  | "guard"
  | "coalesce"
  | "rank"
  | "switch"
  | "chunk"
  | "aggregate"
  | "extract"
  | "map";

export interface RunOptions {
  pool?: WorkerPool;
  handlers?: Record<string, NodeHandler>;
  inputs?: Record<string, unknown>;
  concurrency?: number;
  /** Override which portable built-ins (`template`, `json`, `guard`, `coalesce`, `rank`, `switch`, `chunk`, `aggregate`, `extract`, `map`) run locally in WASM. */
  localTypes?: string[];
  capabilities?: string[];
  resumeFrom?: NodeResult[];
  cache?: boolean | CacheStore | CacheEntry[];
  trace?: boolean;
  signal?: AbortSignal;
  onEvent?: (event: DagobertEvent) => void;
  onCheckpoint?: (checkpoint: NodeResult[]) => void;
}

export type EvalFormat = "json" | "text";

export interface EvalOptions {
  format?: EvalFormat;
  filter?: string;
}

export interface EvalAssertionFailure {
  kind: string;
  target?: string;
  pointer?: string;
  expected: string;
  actual: string;
  message: string;
}

export interface EvalCaseReport {
  name: string;
  passed: boolean;
  succeeded: boolean;
  duration_us: number;
  failed: number;
  skipped: number;
  condition_skipped: number;
  cached: number;
  fallbacks_used: number;
  budget_exceeded: string | null;
  total_input_tokens: number;
  total_output_tokens: number;
  total_tokens: number;
  outputs: Record<string, string>;
  results: NodeResult[];
  failures: EvalAssertionFailure[];
}

export interface EvalSuiteReport {
  suite: string;
  workflow: string;
  share_cache: boolean;
  passed: boolean;
  total_cases: number;
  passed_cases: number;
  failed_cases: number;
  fallbacks_used: number;
  duration_us: number;
  cases: EvalCaseReport[];
}

export class Dagobert {
  static load(
    source: string | URL | Response | BufferSource | WebAssembly.Module,
  ): Promise<Dagobert>;
  validate(yaml: string, options?: string[] | ValidateOptions): ValidationSummary;
  graph(yaml: string, options?: GraphFormat | GraphOptions): string;
  plan(yaml: string, options: "text" | (PlanOptions & { format: "text" })): string;
  plan(yaml: string, options?: "json" | (PlanOptions & { format?: "json" })): ExecutionPlan;
  eval(
    workflowYaml: string,
    suiteYaml: string,
    options: "text" | (EvalOptions & { format: "text" }),
  ): string;
  eval(
    workflowYaml: string,
    suiteYaml: string,
    options?: "json" | (EvalOptions & { format?: "json" }),
  ): EvalSuiteReport;
  run(yaml: string, options?: RunOptions): Promise<Report>;
}

export interface WebSocketConnectOptions {
  token?: string;
  connectTimeoutMs?: number;
  timeoutMs?: number;
  WebSocket?: typeof WebSocket;
}

export class WorkerPool {
  constructor();
  registerHandler(nodeType: string, handler: NodeHandler): this;
  connectWebSocket(
    url: string,
    options?: WebSocketConnectOptions,
  ): Promise<WebSocketWorkerTransport>;
  attachPort(
    portOrWorker: MessagePort | Worker,
    options?: { connectTimeoutMs?: number },
  ): Promise<MessagePortWorkerTransport>;
  capabilities(): string[];
  close(): void;
}

export class WebSocketWorkerTransport {
  static connect(
    url: string,
    options?: WebSocketConnectOptions,
  ): Promise<WebSocketWorkerTransport>;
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
