//! Schedules workflow nodes in dependency order, using a fixed set of executors.

const std = @import("std");
const dag = @import("dag.zig");
const Executor = @import("Executor.zig");
const Logger = @import("Logger.zig");
const workflow = @import("workflow.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const Engine = @This();

/// Executors by node type.
executors: std.StaticStringMap(Executor),
/// Maximum number of nodes running at once; at least 1.
concurrency: usize,
logger: *Logger,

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

    /// Omits empty output and error.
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
        try jw.endObject();
    }
};

pub const Report = struct {
    /// In topological order.
    results: []const Result,
    failed: usize = 0,
    skipped: usize = 0,
    canceled: bool = false,

    pub fn succeeded(r: Report) bool {
        return r.failed + r.skipped == 0;
    }
};

pub const Error = error{ InvalidWorkflow, OutOfMemory };

/// Checks the graph and every node's configuration without running anything.
/// On `error.InvalidWorkflow`, `diag` explains the problem.
pub fn validate(e: Engine, arena: Allocator, wf: workflow.Workflow, diag: *[]const u8) Error!dag.Graph {
    const vertices = try arena.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |node, *vertex| vertex.* = .{ .id = node.id, .depends_on = node.depends_on };
    const graph = dag.Graph.init(arena, vertices, diag) catch |err| switch (err) {
        error.InvalidGraph => return error.InvalidWorkflow,
        error.OutOfMemory => |oom| return oom,
    };
    for (wf.nodes) |node| {
        const executor = e.executors.get(node.type) orelse {
            diag.* = try std.fmt.allocPrint(arena, "node \"{s}\" has unknown type \"{s}\"", .{ node.id, node.type });
            return error.InvalidWorkflow;
        };
        if (try executor.validate(arena, node.with)) |problem| {
            diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
            return error.InvalidWorkflow;
        }
    }
    return graph;
}

const Completion = struct { index: usize, result: Result };

/// Runs `wf`. A failure skips everything downstream of the failed node while
/// independent branches continue. Canceling the calling task cancels the
/// running nodes and skips the rest; the report is still returned.
///
/// `arena` holds the report and must be thread-safe, as ArenaAllocator is.
pub fn run(e: Engine, arena: Allocator, io: Io, wf: workflow.Workflow, diag: *[]const u8) Error!Report {
    std.debug.assert(e.concurrency > 0);
    const graph = try e.validate(arena, wf, diag);

    // All of this is owned by the calling task; node tasks only send on `done`,
    // which has room for every node so that they never block.
    const results = try arena.alloc(?Result, wf.nodes.len);
    @memset(results, null);
    const waiting = try arena.alloc(usize, wf.nodes.len);
    var ready: std.ArrayList(usize) = try .initCapacity(arena, wf.nodes.len);
    for (graph.dependencies, waiting, 0..) |deps, *count, i| {
        count.* = deps.len;
        if (deps.len == 0) ready.appendAssumeCapacity(i);
    }
    var next_ready: usize = 0;
    var running: usize = 0;
    var canceled = false;

    var done: Io.Queue(Completion) = .init(try arena.alloc(Completion, wf.nodes.len));
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);

    while (true) {
        while (!canceled and running < e.concurrency and next_ready < ready.items.len) {
            const index = ready.items[next_ready];
            const inputs = try arena.alloc(Executor.Input, graph.dependencies[index].len);
            for (graph.dependencies[index], inputs) |dep, *input| {
                input.* = .{ .node = wf.nodes[dep].id, .output = results[dep].?.output };
            }
            std.mem.sort(Executor.Input, inputs, {}, inputLessThan);
            next_ready += 1;
            if (tasks.concurrent(io, runNode, .{ e, arena, io, &done, index, wf.nodes[index], inputs })) {
                running += 1;
            } else |err| switch (err) {
                error.ConcurrencyUnavailable => results[index] = .{
                    .node = wf.nodes[index].id,
                    .status = .failed,
                    .@"error" = "cannot start another task",
                },
            }
        }
        if (running == 0) break;

        const completion = (if (canceled) done.getOneUncancelable(io) else done.getOne(io)) catch |err| switch (err) {
            error.Closed => unreachable,
            error.Canceled => {
                canceled = true;
                tasks.cancel(io);
                continue;
            },
        };
        running -= 1;
        results[completion.index] = completion.result;
        if (completion.result.status != .succeeded) continue;
        for (graph.dependents[completion.index]) |i| {
            waiting[i] -= 1;
            if (waiting[i] == 0) ready.appendAssumeCapacity(i);
        }
    }

    const ordered = try arena.alloc(Result, wf.nodes.len);
    var report: Report = .{ .results = ordered, .canceled = canceled };
    for (graph.order, ordered) |index, *out| {
        out.* = results[index] orelse .{ .node = wf.nodes[index].id, .status = .skipped };
        switch (out.status) {
            .succeeded => {},
            .failed => report.failed += 1,
            .skipped => report.skipped += 1,
        }
    }
    return report;
}

fn inputLessThan(_: void, a: Executor.Input, b: Executor.Input) bool {
    return std.mem.lessThan(u8, a.node, b.node);
}

fn runNode(
    e: Engine,
    arena: Allocator,
    io: Io,
    done: *Io.Queue(Completion),
    index: usize,
    node: workflow.Node,
    inputs: []const Executor.Input,
) void {
    const result = e.execute(arena, io, node, inputs);
    done.putOneUncancelable(io, .{ .index = index, .result = result }) catch unreachable; // Never closed.
}

fn execute(e: Engine, arena: Allocator, io: Io, node: workflow.Node, inputs: []const Executor.Input) Result {
    e.logger.log(io, .INFO, "node started", .{ .node = node.id, .type = node.type });
    const start: Io.Timestamp = .now(io, .awake);
    const executor = e.executors.get(node.type).?; // Checked by validate.

    const outcome: Executor.Outcome = outcome: {
        const raw = executor.execute(arena, io, .{
            .node_id = node.id,
            .with = node.with,
            .inputs = inputs,
        }) catch |err| break :outcome failureFrom(err);
        break :outcome .{
            .output = toUtf8(arena, raw.output) catch |err| break :outcome failureFrom(err),
            .failure = if (raw.failure) |text| toUtf8(arena, text) catch |err| break :outcome failureFrom(err) else null,
        };
    };

    const duration = start.untilNow(io, .awake);
    if (outcome.failure) |message| {
        e.logger.log(io, .ERROR, "node failed", .{
            .node = node.id,
            .type = node.type,
            .duration = duration,
            .@"error" = message,
        });
        return .{ .node = node.id, .status = .failed, .output = outcome.output, .@"error" = message };
    }
    e.logger.log(io, .INFO, "node succeeded", .{ .node = node.id, .type = node.type, .duration = duration });
    return .{ .node = node.id, .status = .succeeded, .output = outcome.output };
}

fn failureFrom(err: Executor.ExecuteError) Executor.Outcome {
    return .{ .failure = switch (err) {
        error.Canceled => "canceled",
        error.OutOfMemory => "out of memory",
    } };
}

/// Outputs end up in JSON, which cannot carry arbitrary bytes.
fn toUtf8(arena: Allocator, bytes: []const u8) Allocator.Error![]const u8 {
    if (std.unicode.utf8ValidateSlice(bytes)) return bytes;
    return std.fmt.allocPrint(arena, "{f}", .{std.unicode.fmtUtf8(bytes)});
}

const testing = std.testing;

/// An executor that calls `func`, with any state the test needs in `context`.
fn Fake(Context: type, func: fn (*Context, Allocator, Io, Executor.Request) Executor.ExecuteError!Executor.Outcome) type {
    return struct {
        fn executor(context: *Context) Executor {
            return .{ .ptr = context, .vtable = &.{ .validate = check, .execute = call } };
        }

        fn check(_: ?*const anyopaque, _: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
            return if (with.contains("invalid")) "invalid config" else null;
        }

        fn call(ptr: ?*const anyopaque, arena: Allocator, io: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            return func(@ptrCast(@alignCast(@constCast(ptr.?))), arena, io, request);
        }
    };
}

fn testEngine(concurrency: usize, executor: Executor) Engine {
    const Static = struct {
        var logger: Logger = .discard;
    };
    return .{
        .executors = std.StaticStringMap(Executor).init([_]struct { []const u8, Executor }{.{ "fake", executor }}, testing.allocator) catch @panic("OOM"),
        .concurrency = concurrency,
        .logger = &Static.logger,
    };
}

fn fakeNode(id: []const u8, depends_on: []const []const u8) workflow.Node {
    return .{ .id = id, .type = "fake", .depends_on = depends_on };
}

fn expectStatus(report: Report, id: []const u8, want: Status) !void {
    for (report.results) |result| {
        if (std.mem.eql(u8, result.node, id)) return testing.expectEqual(want, result.status);
    }
    return error.NodeMissing;
}

test "passes outputs downstream" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const Nothing = struct {};
    var context: Nothing = .{};
    var engine = testEngine(2, Fake(Nothing, struct {
        fn f(_: *Nothing, a: Allocator, _: Io, r: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            if (!std.mem.eql(u8, r.node_id, "d")) return .{ .output = r.node_id };
            return .{ .output = try std.fmt.allocPrint(a, "{s}={s} {s}={s}\xff", .{
                r.inputs[0].node, r.inputs[0].output, r.inputs[1].node, r.inputs[1].output,
            }) };
        }
    }.f).executor(&context));
    defer engine.executors.deinit(testing.allocator);

    var diag: []const u8 = "";
    const report = try engine.run(arena.allocator(), testing.io, .{ .name = "diamond", .nodes = &.{
        fakeNode("a", &.{}), fakeNode("b", &.{"a"}), fakeNode("c", &.{"a"}), fakeNode("d", &.{ "c", "b" }),
    } }, &diag);
    try testing.expect(report.succeeded());
    // Sorted by ID, and with invalid UTF-8 replaced.
    try testing.expectEqualStrings("b=b c=c\u{FFFD}", report.results[3].output);
}

test "a failure skips only what is downstream" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const Nothing = struct {};
    var context: Nothing = .{};
    var engine = testEngine(2, Fake(Nothing, struct {
        fn f(_: *Nothing, _: Allocator, _: Io, r: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            return .{ .failure = if (std.mem.eql(u8, r.node_id, "bad")) "boom" else null };
        }
    }.f).executor(&context));
    defer engine.executors.deinit(testing.allocator);

    var diag: []const u8 = "";
    const report = try engine.run(arena.allocator(), testing.io, .{ .name = "x", .nodes = &.{
        fakeNode("bad", &.{}),   fakeNode("child", &.{"bad"}),         fakeNode("grandchild", &.{"child"}),
        fakeNode("other", &.{}), fakeNode("other-child", &.{"other"}),
    } }, &diag);
    try testing.expect(!report.succeeded());
    try testing.expectEqual(1, report.failed);
    try testing.expectEqual(2, report.skipped);
    try expectStatus(report, "bad", .failed);
    try expectStatus(report, "child", .skipped);
    try expectStatus(report, "grandchild", .skipped);
    try expectStatus(report, "other", .succeeded);
    try expectStatus(report, "other-child", .succeeded);
}

test "respects the concurrency limit" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const Counter = struct { active: std.atomic.Value(u32) = .init(0), peak: std.atomic.Value(u32) = .init(0) };
    var counter: Counter = .{};
    var engine = testEngine(2, Fake(Counter, struct {
        fn f(count: *Counter, _: Allocator, io: Io, _: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            _ = count.peak.fetchMax(count.active.fetchAdd(1, .seq_cst) + 1, .seq_cst);
            defer _ = count.active.fetchSub(1, .seq_cst);
            try io.sleep(.fromMilliseconds(20), .awake);
            return .{};
        }
    }.f).executor(&counter));
    defer engine.executors.deinit(testing.allocator);

    var diag: []const u8 = "";
    const report = try engine.run(arena.allocator(), testing.io, .{ .name = "x", .nodes = &.{
        fakeNode("a", &.{}), fakeNode("b", &.{}), fakeNode("c", &.{}), fakeNode("d", &.{}), fakeNode("e", &.{}),
    } }, &diag);
    try testing.expect(report.succeeded());
    try testing.expectEqual(2, counter.peak.load(.seq_cst));
}

test "cancelation reaches running nodes and skips pending ones" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var started: Io.Event = .unset;
    var engine = testEngine(1, Fake(Io.Event, struct {
        fn f(event: *Io.Event, _: Allocator, node_io: Io, _: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            event.set(node_io);
            try node_io.sleep(.fromSeconds(60), .awake);
            return .{};
        }
    }.f).executor(&started));
    defer engine.executors.deinit(testing.allocator);

    var diag: []const u8 = "";
    const wf: workflow.Workflow = .{ .name = "x", .nodes = &.{ fakeNode("a", &.{}), fakeNode("b", &.{}) } };
    var future = try io.concurrent(run, .{ engine, arena.allocator(), io, wf, &diag });
    started.waitUncancelable(io);
    const report = try future.cancel(io);
    try testing.expect(report.canceled);
    try expectStatus(report, "a", .failed);
    try expectStatus(report, "b", .skipped);
}

test "rejects an invalid workflow before executing anything" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var executed: std.atomic.Value(bool) = .init(false);
    var engine = testEngine(1, Fake(std.atomic.Value(bool), struct {
        fn f(flag: *std.atomic.Value(bool), _: Allocator, _: Io, _: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            flag.store(true, .seq_cst);
            return .{};
        }
    }.f).executor(&executed));
    defer engine.executors.deinit(testing.allocator);

    var with: std.json.ObjectMap = .empty;
    try with.put(arena.allocator(), "invalid", .{ .bool = true });
    const cases = [_]struct { bad: workflow.Node, want: []const u8 }{
        .{ .bad = .{ .id = "b", .type = "nope" }, .want = "node \"b\" has unknown type \"nope\"" },
        .{ .bad = .{ .id = "b", .type = "fake", .with = with }, .want = "node \"b\": invalid config" },
        .{ .bad = fakeNode("b", &.{"x"}), .want = "node \"b\" depends on unknown node \"x\"" },
    };
    for (cases) |case| {
        var diag: []const u8 = "";
        try testing.expectError(error.InvalidWorkflow, engine.run(arena.allocator(), testing.io, .{
            .name = "x",
            .nodes = &.{ fakeNode("a", &.{}), case.bad },
        }, &diag));
        try testing.expectEqualStrings(case.want, diag);
    }
    try testing.expect(!executed.load(.seq_cst));
}
