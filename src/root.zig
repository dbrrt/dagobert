//! Dagobert core orchestration library.
//!
//! Exposes DAG validation, YAML workflow decoding, the deterministic scheduler
//! and execution engine, structured logging, and built-in portable executors.

pub const dag = @import("dag.zig");
pub const yaml = @import("yaml.zig");
pub const workflow = @import("workflow.zig");
pub const Executor = @import("Executor.zig");
pub const Logger = @import("Logger.zig");
pub const Scheduler = @import("Scheduler.zig");
pub const Engine = @import("Engine.zig");
pub const protocol = @import("protocol.zig");
pub const ws = @import("ws.zig");
pub const Worker = @import("Worker.zig");
pub const WorkerClient = @import("WorkerClient.zig");
pub const http_transport = @import("http_transport.zig");
pub const graph_export = @import("graph_export.zig");
pub const plan_export = @import("plan_export.zig");
pub const eval_runner = @import("eval_runner.zig");
pub const Trace = @import("Trace.zig");
pub const Cache = @import("Cache.zig");

pub const executors = struct {
    pub const template = @import("executor/template.zig");
    pub const json = @import("executor/json.zig");
    pub const guard = @import("executor/guard.zig");
    pub const coalesce = @import("executor/coalesce.zig");
    pub const rank = @import("executor/rank.zig");
    pub const @"switch" = @import("executor/switch.zig");
    pub const chunk = @import("executor/chunk.zig");
    pub const aggregate = @import("executor/aggregate.zig");
    pub const extract = @import("executor/extract.zig");
    pub const map = @import("executor/map.zig");
    pub const http = @import("executor/http.zig");
    pub const embed = @import("executor/embed.zig");
    pub const llm = @import("executor/llm.zig");
};
