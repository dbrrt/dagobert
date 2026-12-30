//! Runs one node type. This is the extension point for new node types.
//! Implementations must be safe for concurrent use and honour cancelation.

const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const Executor = @This();

ptr: ?*const anyopaque = null,
vtable: *const VTable,

pub const Input = struct {
    /// The direct dependency's ID.
    node: []const u8,
    output: []const u8,
};

/// Optional sink for streaming partial output chunks (e.g. LLM token deltas)
/// while a node is still running.
pub const ChunkSink = struct {
    ptr: ?*anyopaque = null,
    writeFn: *const fn (ptr: ?*anyopaque, delta: []const u8) void,

    pub fn emit(s: ChunkSink, delta: []const u8) void {
        if (delta.len > 0) s.writeFn(s.ptr, delta);
    }
};

/// Model and token counts reported by LLM or remote worker nodes.
pub const Usage = struct {
    model: []const u8 = "",
    input_tokens: ?u64 = null,
    output_tokens: ?u64 = null,

    pub fn isEmpty(u: Usage) bool {
        return u.model.len == 0 and u.input_tokens == null and u.output_tokens == null;
    }

    pub fn jsonStringify(u: Usage, jw: anytype) !void {
        try jw.beginObject();
        if (u.model.len > 0) {
            try jw.objectField("model");
            try jw.write(u.model);
        }
        if (u.input_tokens) |n| {
            try jw.objectField("input_tokens");
            try jw.write(n);
        }
        if (u.output_tokens) |n| {
            try jw.objectField("output_tokens");
            try jw.write(n);
        }
        try jw.endObject();
    }
};

/// What an executor receives for one node.
pub const Request = struct {
    node_id: []const u8,
    with: std.json.ObjectMap = .empty,
    /// One per direct dependency, sorted by node ID.
    inputs: []const Input = &.{},
    /// Optional streaming delta sink.
    on_chunk: ?ChunkSink = null,
};

pub const Outcome = struct {
    output: []const u8 = "",
    /// Set if the node failed: a message for the user.
    failure: ?[]const u8 = null,
    usage: Usage = .{},
};

pub const VTable = struct {
    /// Checks a node's configuration without side effects. Returns a message
    /// describing the problem, or null if there is none.
    validate: *const fn (ptr: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8,
    /// The outcome is allocated in `arena`, which other nodes use at the same
    /// time and which lives until the run ends. Return `error.Canceled`, or an
    /// outcome with a failure, when canceled.
    execute: *const fn (ptr: ?*const anyopaque, arena: Allocator, io: Io, request: Request) ExecuteError!Outcome,
};

pub const ExecuteError = Allocator.Error || Io.Cancelable;

pub fn validate(e: Executor, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return e.vtable.validate(e.ptr, arena, with);
}

pub fn execute(e: Executor, arena: Allocator, io: Io, request: Request) ExecuteError!Outcome {
    return e.vtable.execute(e.ptr, arena, io, request);
}
