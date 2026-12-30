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

/// What an executor receives for one node.
pub const Request = struct {
    node_id: []const u8,
    with: std.json.ObjectMap = .empty,
    /// One per direct dependency, sorted by node ID.
    inputs: []const Input = &.{},
};

pub const Outcome = struct {
    output: []const u8 = "",
    /// Set if the node failed: a message for the user.
    failure: ?[]const u8 = null,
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
