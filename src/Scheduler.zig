//! Deterministic, sans-I/O DAG execution state machine.
//!
//! Owns all scheduling state for one workflow run without spawning threads or
//! performing I/O, so the exact same logic drives both `Engine.run` (via
//! `std.Io`) and browser WASM sessions (via host event callbacks).

const std = @import("std");
const dag = @import("dag.zig");
const Executor = @import("Executor.zig");
const workflow = @import("workflow.zig");
const Allocator = std.mem.Allocator;

const Scheduler = @This();

pub const Status = enum {
    succeeded,
    failed,
    /// Never started: a dependency did not succeed, or the run was canceled.
    skipped,
};

/// The outcome of one node. All strings are valid UTF-8.
pub const Result = struct {
    node: []const u8,
    status: Status,
    output: []const u8 = "",
    @"error": []const u8 = "",
    usage: Executor.Usage = .{},

    /// Omits empty output, error, and usage fields.
    pub fn jsonStringify(r: Result, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("node");
        try jw.write(r.node);
        try jw.objectField("status");
        try jw.write(r.status);
        if (r.output.len > 0) {
            try jw.objectField("output");
            try jw.write(r.output);
        }
        if (r.@"error".len > 0) {
            try jw.objectField("error");
            try jw.write(r.@"error");
        }
        if (!r.usage.isEmpty()) {
            try jw.objectField("usage");
            try jw.write(r.usage);
        }
        try jw.endObject();
    }
};

pub const Report = struct {
    /// In topological order.
    results: []const Result,
    failed: usize = 0,
    skipped: usize = 0,
    canceled: bool = false,
    total_input_tokens: u64 = 0,
    total_output_tokens: u64 = 0,

    pub fn succeeded(r: Report) bool {
        return r.failed + r.skipped == 0 and !r.canceled;
    }
};

/// One ready node popped from `next`, along with its sorted upstream inputs.
pub const Job = struct {
    index: usize,
    node: workflow.Node,
    inputs: []const Executor.Input,
};

wf: workflow.Workflow,
graph: dag.Graph,
concurrency: usize,
results: []?Result,
in_flight: []bool,
waiting: []usize,
ready: std.ArrayList(usize),
next_ready: usize = 0,
running: usize = 0,
canceled: bool = false,

pub fn init(
    arena: Allocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    concurrency: usize,
) Allocator.Error!Scheduler {
    std.debug.assert(concurrency > 0);
    const n = wf.nodes.len;
    const results = try arena.alloc(?Result, n);
    @memset(results, null);
    const in_flight = try arena.alloc(bool, n);
    @memset(in_flight, false);
    const waiting = try arena.alloc(usize, n);
    var ready: std.ArrayList(usize) = try .initCapacity(arena, n);
    for (graph.dependencies, waiting, 0..) |deps, *count, i| {
        count.* = deps.len;
        if (deps.len == 0) ready.appendAssumeCapacity(i);
    }
    return .{
        .wf = wf,
        .graph = graph,
        .concurrency = concurrency,
        .results = results,
        .in_flight = in_flight,
        .waiting = waiting,
        .ready = ready,
    };
}

/// Seeds already-succeeded nodes from a previous checkpoint before any node has
/// started. Failed or skipped entries in `prior` are ignored so they can run
/// again. Rejects unknown/duplicate node IDs or causally impossible states.
pub fn resumeFrom(
    s: *Scheduler,
    arena: Allocator,
    prior: []const Result,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }!void {
    std.debug.assert(s.running == 0 and s.next_ready == 0);
    var index_of: std.StringHashMapUnmanaged(usize) = .empty;
    for (s.wf.nodes, 0..) |node, i| try index_of.put(arena, node.id, i);

    var seen = try arena.alloc(bool, s.wf.nodes.len);
    @memset(seen, false);
    const seeded = try arena.alloc(?Result, s.wf.nodes.len);
    @memset(seeded, null);

    for (prior) |entry| {
        const idx = index_of.get(entry.node) orelse {
            diag.* = try std.fmt.allocPrint(arena, "checkpoint references unknown node \"{s}\"", .{entry.node});
            return error.InvalidCheckpoint;
        };
        if (seen[idx]) {
            diag.* = try std.fmt.allocPrint(arena, "checkpoint lists node \"{s}\" more than once", .{entry.node});
            return error.InvalidCheckpoint;
        }
        seen[idx] = true;
        if (entry.status == .succeeded) {
            seeded[idx] = .{
                .node = s.wf.nodes[idx].id,
                .status = .succeeded,
                .output = try toUtf8(arena, entry.output),
                .usage = .{
                    .model = try toUtf8(arena, entry.usage.model),
                    .input_tokens = entry.usage.input_tokens,
                    .output_tokens = entry.usage.output_tokens,
                },
            };
        }
    }

    for (s.graph.order) |idx| {
        if (seeded[idx] == null) continue;
        for (s.graph.dependencies[idx]) |dep| {
            if (seeded[dep] == null) {
                diag.* = try std.fmt.allocPrint(
                    arena,
                    "checkpoint marks node \"{s}\" succeeded, but its dependency \"{s}\" did not succeed",
                    .{ s.wf.nodes[idx].id, s.wf.nodes[dep].id },
                );
                return error.InvalidCheckpoint;
            }
        }
    }

    @memcpy(s.results, seeded);
    s.ready.clearRetainingCapacity();
    for (s.graph.dependencies, s.waiting, 0..) |deps, *count, i| {
        if (s.results[i] != null) {
            count.* = 0;
            continue;
        }
        var pending: usize = 0;
        for (deps) |dep| {
            if (s.results[dep] == null) pending += 1;
        }
        count.* = pending;
        if (pending == 0) s.ready.appendAssumeCapacity(i);
    }
}

/// Returns the next ready node if concurrency allows and the run is not canceled.
pub fn next(s: *Scheduler, arena: Allocator) Allocator.Error!?Job {
    if (s.canceled or s.running >= s.concurrency or s.next_ready >= s.ready.items.len) return null;
    const index = s.ready.items[s.next_ready];
    s.next_ready += 1;

    const deps = s.graph.dependencies[index];
    const inputs = try arena.alloc(Executor.Input, deps.len);
    for (deps, inputs) |dep, *input| {
        input.* = .{ .node = s.wf.nodes[dep].id, .output = s.results[dep].?.output };
    }
    std.mem.sort(Executor.Input, inputs, {}, inputLessThan);

    s.in_flight[index] = true;
    s.running += 1;
    return .{
        .index = index,
        .node = s.wf.nodes[index],
        .inputs = inputs,
    };
}

/// Records the outcome of an in-flight node and unlocks any ready dependents.
pub fn complete(
    s: *Scheduler,
    arena: Allocator,
    index: usize,
    raw: Executor.Outcome,
) Allocator.Error!Result {
    std.debug.assert(s.in_flight[index]);
    s.in_flight[index] = false;
    s.running -= 1;

    const node_id = s.wf.nodes[index].id;
    const output = try toUtf8(arena, raw.output);
    const usage: Executor.Usage = .{
        .model = try toUtf8(arena, raw.usage.model),
        .input_tokens = raw.usage.input_tokens,
        .output_tokens = raw.usage.output_tokens,
    };

    const result: Result = if (raw.failure) |text| .{
        .node = node_id,
        .status = .failed,
        .output = output,
        .@"error" = try toUtf8(arena, text),
        .usage = usage,
    } else .{
        .node = node_id,
        .status = .succeeded,
        .output = output,
        .usage = usage,
    };

    s.results[index] = result;
    if (result.status == .succeeded) {
        for (s.graph.dependents[index]) |dep_idx| {
            s.waiting[dep_idx] -= 1;
            if (s.waiting[dep_idx] == 0) s.ready.appendAssumeCapacity(dep_idx);
        }
    }
    return result;
}

/// Marks the run canceled; no further jobs will be yielded by `next`.
pub fn cancel(s: *Scheduler) void {
    s.canceled = true;
}

/// Fails all remaining in-flight nodes as `"canceled"`, for host environments
/// (such as WASM) where an external abort immediately terminates worker tasks.
pub fn abortInFlight(s: *Scheduler) void {
    s.canceled = true;
    for (s.in_flight, 0..) |*active, i| {
        if (!active.*) continue;
        active.* = false;
        s.running -= 1;
        s.results[i] = .{
            .node = s.wf.nodes[i].id,
            .status = .failed,
            .@"error" = "canceled",
        };
    }
}

/// Returns indices of currently running nodes.
pub fn activeIndices(s: *const Scheduler, arena: Allocator) Allocator.Error![]const usize {
    const out = try arena.alloc(usize, s.running);
    var pos: usize = 0;
    for (s.in_flight, 0..) |active, i| {
        if (active) {
            out[pos] = i;
            pos += 1;
        }
    }
    return out;
}

/// True when no tasks are running and no further tasks can start.
pub fn isDone(s: *const Scheduler) bool {
    if (s.running > 0) return false;
    return s.canceled or s.next_ready >= s.ready.items.len;
}

/// Snapshots all succeeded results so far in topological order.
pub fn checkpoint(s: *const Scheduler, arena: Allocator) Allocator.Error![]const Result {
    var list: std.ArrayList(Result) = .empty;
    for (s.graph.order) |index| {
        if (s.results[index]) |res| {
            if (res.status == .succeeded) try list.append(arena, res);
        }
    }
    return list.items;
}

/// Builds the final topological report once execution finishes.
pub fn finish(s: *const Scheduler, arena: Allocator) Allocator.Error!Report {
    std.debug.assert(s.running == 0);
    const ordered = try arena.alloc(Result, s.wf.nodes.len);
    var report: Report = .{ .results = ordered, .canceled = s.canceled };
    for (s.graph.order, ordered) |index, *out| {
        out.* = s.results[index] orelse .{ .node = s.wf.nodes[index].id, .status = .skipped };
        switch (out.status) {
            .succeeded => {},
            .failed => report.failed += 1,
            .skipped => report.skipped += 1,
        }
        if (out.usage.input_tokens) |n| report.total_input_tokens += n;
        if (out.usage.output_tokens) |n| report.total_output_tokens += n;
    }
    return report;
}

/// Encodes checkpoint results as indented JSON.
pub fn formatCheckpoint(arena: Allocator, results: []const Result) Allocator.Error![]const u8 {
    return std.json.Stringify.valueAlloc(arena, results, .{ .whitespace = .indent_2 });
}

/// Decodes checkpoint JSON produced by `formatCheckpoint` or `dagobert run`.
pub fn parseCheckpoint(
    arena: Allocator,
    json_bytes: []const u8,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }![]const Result {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, json_bytes, .{}) catch {
        diag.* = "checkpoint is not valid JSON";
        return error.InvalidCheckpoint;
    };
    if (parsed != .array) {
        diag.* = "checkpoint root must be a JSON array";
        return error.InvalidCheckpoint;
    }
    const out = try arena.alloc(Result, parsed.array.items.len);
    for (parsed.array.items, out) |item, *res| {
        if (item != .object) {
            diag.* = "checkpoint entry must be a JSON object";
            return error.InvalidCheckpoint;
        }
        res.* = try parseResultObject(arena, item.object, diag);
    }
    return out;
}

fn parseResultObject(
    arena: Allocator,
    obj: std.json.ObjectMap,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }!Result {
    for (obj.keys()) |key| {
        const known = std.mem.eql(u8, key, "node") or
            std.mem.eql(u8, key, "status") or
            std.mem.eql(u8, key, "output") or
            std.mem.eql(u8, key, "error") or
            std.mem.eql(u8, key, "usage");
        if (!known) {
            diag.* = try std.fmt.allocPrint(arena, "checkpoint entry has unknown field \"{s}\"", .{key});
            return error.InvalidCheckpoint;
        }
    }
    const node_val = obj.get("node") orelse {
        diag.* = "checkpoint entry missing \"node\"";
        return error.InvalidCheckpoint;
    };
    if (node_val != .string or node_val.string.len == 0) {
        diag.* = "checkpoint \"node\" must be a non-empty string";
        return error.InvalidCheckpoint;
    }
    const status_val = obj.get("status") orelse {
        diag.* = "checkpoint entry missing \"status\"";
        return error.InvalidCheckpoint;
    };
    if (status_val != .string) {
        diag.* = "checkpoint \"status\" must be a string";
        return error.InvalidCheckpoint;
    }
    const status = std.meta.stringToEnum(Status, status_val.string) orelse {
        diag.* = try std.fmt.allocPrint(arena, "checkpoint has invalid status \"{s}\"", .{status_val.string});
        return error.InvalidCheckpoint;
    };

    var res: Result = .{ .node = node_val.string, .status = status };
    if (obj.get("output")) |v| {
        if (v != .string) {
            diag.* = "checkpoint \"output\" must be a string";
            return error.InvalidCheckpoint;
        }
        res.output = v.string;
    }
    if (obj.get("error")) |v| {
        if (v != .string) {
            diag.* = "checkpoint \"error\" must be a string";
            return error.InvalidCheckpoint;
        }
        res.@"error" = v.string;
    }
    if (obj.get("usage")) |v| {
        if (v != .object) {
            diag.* = "checkpoint \"usage\" must be an object";
            return error.InvalidCheckpoint;
        }
        res.usage = try parseUsageObject(arena, v.object, diag);
    }
    return res;
}

fn parseUsageObject(
    arena: Allocator,
    obj: std.json.ObjectMap,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }!Executor.Usage {
    var usage: Executor.Usage = .{};
    for (obj.keys()) |key| {
        if (std.mem.eql(u8, key, "model")) {
            const v = obj.get(key).?;
            if (v != .string) {
                diag.* = "checkpoint usage \"model\" must be a string";
                return error.InvalidCheckpoint;
            }
            usage.model = v.string;
        } else if (std.mem.eql(u8, key, "input_tokens")) {
            const v = obj.get(key).?;
            if (v != .integer or v.integer < 0) {
                diag.* = "checkpoint usage \"input_tokens\" must be a non-negative integer";
                return error.InvalidCheckpoint;
            }
            usage.input_tokens = @intCast(v.integer);
        } else if (std.mem.eql(u8, key, "output_tokens")) {
            const v = obj.get(key).?;
            if (v != .integer or v.integer < 0) {
                diag.* = "checkpoint usage \"output_tokens\" must be a non-negative integer";
                return error.InvalidCheckpoint;
            }
            usage.output_tokens = @intCast(v.integer);
        } else {
            diag.* = try std.fmt.allocPrint(arena, "checkpoint usage has unknown field \"{s}\"", .{key});
            return error.InvalidCheckpoint;
        }
    }
    return usage;
}

fn inputLessThan(_: void, a: Executor.Input, b: Executor.Input) bool {
    return std.mem.lessThan(u8, a.node, b.node);
}

/// Outputs end up in JSON, which cannot carry arbitrary bytes.
pub fn toUtf8(arena: Allocator, bytes: []const u8) Allocator.Error![]const u8 {
    if (std.unicode.utf8ValidateSlice(bytes)) return bytes;
    return std.fmt.allocPrint(arena, "{f}", .{std.unicode.fmtUtf8(bytes)});
}

const testing = std.testing;

fn makeGraph(arena: Allocator, wf: workflow.Workflow) !dag.Graph {
    const vertices = try arena.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |n, *v| v.* = .{ .id = n.id, .depends_on = n.depends_on };
    var diag: []const u8 = "";
    return dag.Graph.init(arena, vertices, &diag);
}

test "steps diamond graph respecting concurrency and sorted inputs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "diamond",
        .nodes = &.{
            .{ .id = "root", .type = "t" },
            .{ .id = "z_branch", .type = "t", .depends_on = &.{"root"} },
            .{ .id = "a_branch", .type = "t", .depends_on = &.{"root"} },
            .{ .id = "join", .type = "t", .depends_on = &.{ "z_branch", "a_branch" } },
        },
    };
    var sched = try Scheduler.init(a, wf, try makeGraph(a, wf), 1);
    try testing.expect(!sched.isDone());

    const j0 = (try sched.next(a)).?;
    try testing.expectEqualStrings("root", j0.node.id);
    // Concurrency is 1, so no second job yet.
    try testing.expectEqual(null, try sched.next(a));
    _ = try sched.complete(a, j0.index, .{ .output = "r" });

    const j1 = (try sched.next(a)).?;
    try testing.expectEqual(null, try sched.next(a));
    _ = try sched.complete(a, j1.index, .{ .output = "out1" });

    const j2 = (try sched.next(a)).?;
    _ = try sched.complete(a, j2.index, .{ .output = "out2" });

    const j3 = (try sched.next(a)).?;
    try testing.expectEqualStrings("join", j3.node.id);
    try testing.expectEqual(2, j3.inputs.len);
    try testing.expectEqualStrings("a_branch", j3.inputs[0].node);
    try testing.expectEqualStrings("z_branch", j3.inputs[1].node);
    _ = try sched.complete(a, j3.index, .{
        .output = "joined",
        .usage = .{ .model = "gpt-4o", .input_tokens = 10, .output_tokens = 5 },
    });

    try testing.expect(sched.isDone());
    const report = try sched.finish(a);
    try testing.expect(report.succeeded());
    try testing.expectEqual(10, report.total_input_tokens);
    try testing.expectEqual(5, report.total_output_tokens);
}

test "checkpoints succeeded nodes and resumes remaining frontier" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "resume",
        .nodes = &.{
            .{ .id = "fetch", .type = "t" },
            .{ .id = "transform", .type = "t", .depends_on = &.{"fetch"} },
            .{ .id = "publish", .type = "t", .depends_on = &.{"transform"} },
        },
    };
    const graph = try makeGraph(a, wf);

    var first = try Scheduler.init(a, wf, graph, 2);
    const j0 = (try first.next(a)).?;
    _ = try first.complete(a, j0.index, .{
        .output = "raw-payload",
        .usage = .{ .model = "embed-1", .input_tokens = 7, .output_tokens = 0 },
    });
    const j1 = (try first.next(a)).?;
    _ = try first.complete(a, j1.index, .{ .failure = "transient timeout" });

    const saved_json = try formatCheckpoint(a, try first.checkpoint(a));
    var diag: []const u8 = "";
    const restored = try parseCheckpoint(a, saved_json, &diag);
    try testing.expectEqual(1, restored.len);
    try testing.expectEqualStrings("fetch", restored[0].node);

    var resumed = try Scheduler.init(a, wf, graph, 2);
    try resumed.resumeFrom(a, restored, &diag);
    // "fetch" is skipped because it already succeeded; "transform" is immediately ready with fetch's output!
    const next_job = (try resumed.next(a)).?;
    try testing.expectEqualStrings("transform", next_job.node.id);
    try testing.expectEqualStrings("raw-payload", next_job.inputs[0].output);
    _ = try resumed.complete(a, next_job.index, .{ .output = "clean-payload" });

    const last_job = (try resumed.next(a)).?;
    try testing.expectEqualStrings("publish", last_job.node.id);
    try testing.expectEqualStrings("clean-payload", last_job.inputs[0].output);
    _ = try resumed.complete(a, last_job.index, .{ .output = "ok" });

    const report = try resumed.finish(a);
    try testing.expect(report.succeeded());
    try testing.expectEqual(7, report.total_input_tokens);
}

test "rejects invalid checkpoints" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wf: workflow.Workflow = .{
        .name = "x",
        .nodes = &.{
            .{ .id = "parent", .type = "t" },
            .{ .id = "child", .type = "t", .depends_on = &.{"parent"} },
        },
    };
    const graph = try makeGraph(a, wf);
    var diag: []const u8 = "";

    // Causally invalid: child succeeded while parent is absent.
    var s1 = try Scheduler.init(a, wf, graph, 1);
    try testing.expectError(error.InvalidCheckpoint, s1.resumeFrom(a, &.{
        .{ .node = "child", .status = .succeeded, .output = "x" },
    }, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "dependency \"parent\"") != null);

    // Unknown node in checkpoint.
    var s2 = try Scheduler.init(a, wf, graph, 1);
    try testing.expectError(error.InvalidCheckpoint, s2.resumeFrom(a, &.{
        .{ .node = "ghost", .status = .succeeded },
    }, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown node \"ghost\"") != null);

    // Unknown field in JSON.
    try testing.expectError(
        error.InvalidCheckpoint,
        parseCheckpoint(a, "[{\"node\":\"parent\",\"status\":\"succeeded\",\"extra\":1}]", &diag),
    );
}
