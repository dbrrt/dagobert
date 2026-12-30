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
pub const http_transport = @import("http_transport.zig");

pub const executors = struct {
    pub const template = @import("executor/template.zig");
    pub const json = @import("executor/json.zig");
    pub const guard = @import("executor/guard.zig");
    pub const http = @import("executor/http.zig");
    pub const llm = @import("executor/llm.zig");
};
