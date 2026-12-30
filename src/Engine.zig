//! Schedules workflow nodes in dependency order, using a fixed set of executors.

const std = @import("std");
const dag = @import("dag.zig");
const Executor = @import("Executor.zig");
const Logger = @import("Logger.zig");
const Scheduler = @import("Scheduler.zig");
const workflow = @import("workflow.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const Engine = @This();

/// Executors by node type.
executors: std.StaticStringMap(Executor),
/// Maximum number of nodes running at once; at least 1.
concurrency: usize,
logger: *Logger,

pub const Status = Scheduler.Status;
pub const Result = Scheduler.Result;
pub const Report = Scheduler.Report;

pub const RunOptions = struct {
    /// Previously succeeded results to seed before running remaining nodes.
    resume_from: []const Result = &.{},
};

pub const Error = error{ InvalidWorkflow, InvalidCheckpoint, OutOfMemory };

/// Checks the graph and every node's configuration without running anything.
/// On `error.InvalidWorkflow`, `diag` explains the problem.
pub fn validate(e: Engine, arena: Allocator, wf: workflow.Workflow, diag: *[]const u8) error{ InvalidWorkflow, OutOfMemory }!dag.Graph {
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

const NodeCompletion = struct {
    index: usize,
    outcome: Executor.Outcome,
    task_arena: std.heap.ArenaAllocator,
};

/// Runs `wf`. A failure skips everything downstream of the failed node while
/// independent branches continue. Canceling the calling task cancels the
/// running nodes and skips the rest; the report is still returned.
pub fn run(
    e: Engine,
    arena: Allocator,
    io: Io,
    wf: workflow.Workflow,
    diag: *[]const u8,
) error{ InvalidWorkflow, OutOfMemory }!Report {
    return e.runOptions(arena, io, wf, .{}, diag) catch |err| switch (err) {
        error.InvalidCheckpoint => unreachable,
        else => |other| return other,
    };
}

/// Runs `wf` with optional checkpoint resumption.
pub fn runOptions(
    e: Engine,
    arena: Allocator,
    io: Io,
    wf: workflow.Workflow,
    options: RunOptions,
    diag: *[]const u8,
) Error!Report {
    std.debug.assert(e.concurrency > 0);
    const graph = try e.validate(arena, wf, diag);

    // Scheduling state and `arena` belong solely to this task. Each node task
    // allocates in its own `task_arena`, which is copied into `arena` and freed
    // here upon completion.
    var scheduler = try Scheduler.init(arena, wf, graph, e.concurrency);
    if (options.resume_from.len > 0) {
        try scheduler.resumeFrom(arena, options.resume_from, diag);
    }

    var done: Io.Queue(NodeCompletion) = .init(try arena.alloc(NodeCompletion, wf.nodes.len));
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);

    while (true) {
        while (try scheduler.next(arena)) |job| {
            if (tasks.concurrent(io, runNode, .{ e, io, &done, job })) |_| {} else |err| switch (err) {
                error.ConcurrencyUnavailable => {
                    _ = try scheduler.complete(arena, job.index, .{
                        .failure = "cannot start another task",
                    });
                },
            }
        }
        if (scheduler.running == 0) break;

        var completion = (if (scheduler.canceled) done.getOneUncancelable(io) else done.getOne(io)) catch |err| switch (err) {
            error.Closed => unreachable,
            error.Canceled => {
                scheduler.cancel();
                tasks.cancel(io);
                continue;
            },
        };
        defer completion.task_arena.deinit();

        const owned = try cloneOutcome(arena, completion.outcome);
        _ = try scheduler.complete(arena, completion.index, owned);
    }

    return scheduler.finish(arena);
}

fn cloneOutcome(arena: Allocator, raw: Executor.Outcome) Allocator.Error!Executor.Outcome {
    return .{
        .output = if (raw.output.len > 0) try arena.dupe(u8, raw.output) else "",
        .failure = if (raw.failure) |msg| try arena.dupe(u8, msg) else null,
        .usage = .{
            .model = if (raw.usage.model.len > 0) try arena.dupe(u8, raw.usage.model) else "",
            .input_tokens = raw.usage.input_tokens,
            .output_tokens = raw.usage.output_tokens,
        },
    };
}

fn runNode(
    e: Engine,
    io: Io,
    done: *Io.Queue(NodeCompletion),
    job: Scheduler.Job,
) void {
    var task_arena: std.heap.ArenaAllocator = .init(std.heap.smp_allocator);
    const outcome = e.execute(task_arena.allocator(), io, job.node, job.inputs);
    done.putOneUncancelable(io, .{
        .index = job.index,
        .outcome = outcome,
        .task_arena = task_arena,
    }) catch unreachable; // Never closed.
}

fn execute(e: Engine, arena: Allocator, io: Io, node: workflow.Node, inputs: []const Executor.Input) Executor.Outcome {
    e.logger.log(io, .INFO, "node started", .{ .node = node.id, .type = node.type });
    const start: Io.Timestamp = .now(io, .awake);
    const executor = e.executors.get(node.type).?; // Checked by validate.

    const outcome: Executor.Outcome = executor.execute(arena, io, .{
        .node_id = node.id,
        .with = node.with,
        .inputs = inputs,
    }) catch |err| failureFrom(err);

    const duration = start.untilNow(io, .awake);
    if (outcome.failure) |message| {
        logOutcome(e.logger, io, .ERROR, "node failed", node, duration, outcome.usage, message);
        return outcome;
    }
    logOutcome(e.logger, io, .INFO, "node succeeded", node, duration, outcome.usage, null);
    return outcome;
}

fn logOutcome(
    logger: *Logger,
    io: Io,
    level: Logger.Level,
    msg: []const u8,
    node: workflow.Node,
    duration: Io.Duration,
    usage: Executor.Usage,
    err_msg: ?[]const u8,
) void {
    if (err_msg) |message| {
        if (!usage.isEmpty()) {
            logger.log(io, level, msg, .{
                .node = node.id,
                .type = node.type,
                .duration = duration,
                .model = usage.model,
                .input_tokens = usage.input_tokens orelse 0,
                .output_tokens = usage.output_tokens orelse 0,
                .@"error" = message,
            });
        } else {
            logger.log(io, level, msg, .{
                .node = node.id,
                .type = node.type,
                .duration = duration,
                .@"error" = message,
            });
        }
        return;
    }
    if (!usage.isEmpty()) {
        logger.log(io, level, msg, .{
            .node = node.id,
            .type = node.type,
            .duration = duration,
            .model = usage.model,
            .input_tokens = usage.input_tokens orelse 0,
            .output_tokens = usage.output_tokens orelse 0,
        });
    } else {
        logger.log(io, level, msg, .{
            .node = node.id,
            .type = node.type,
            .duration = duration,
        });
    }
}

fn failureFrom(err: Executor.ExecuteError) Executor.Outcome {
    return .{ .failure = switch (err) {
        error.Canceled => "canceled",
        error.OutOfMemory => "out of memory",
    } };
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

test "passes outputs downstream and safely allocates concurrently" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const Nothing = struct {};
    var context: Nothing = .{};
    var engine = testEngine(4, Fake(Nothing, struct {
        fn f(_: *Nothing, a: Allocator, _: Io, r: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            // Allocate in every parallel branch to verify thread-safety under TSan.
            if (!std.mem.eql(u8, r.node_id, "d")) {
                return .{ .output = try std.fmt.allocPrint(a, "{s}", .{r.node_id}) };
            }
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

test "logs usage and resumes from checkpoint without re-running succeeded nodes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var calls: std.atomic.Value(u32) = .init(0);
    var log_buf: [1024]u8 = undefined;
    var log_writer: Io.Writer = .fixed(&log_buf);
    var logger: Logger = .{ .writer = &log_writer };

    var executors = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{.{
            "fake",
            Fake(std.atomic.Value(u32), struct {
                fn f(count: *std.atomic.Value(u32), alloc: Allocator, _: Io, r: Executor.Request) Executor.ExecuteError!Executor.Outcome {
                    _ = count.fetchAdd(1, .seq_cst);
                    return .{
                        .output = try std.fmt.allocPrint(alloc, "done:{s}:{s}", .{ r.node_id, r.inputs[0].output }),
                        .usage = .{ .model = "claude-sonnet", .input_tokens = 12, .output_tokens = 34 },
                    };
                }
            }.f).executor(&calls),
        }},
        testing.allocator,
    );
    defer executors.deinit(testing.allocator);

    const engine: Engine = .{ .executors = executors, .concurrency = 2, .logger = &logger };
    var diag: []const u8 = "";
    const report = try engine.runOptions(a, testing.io, .{
        .name = "resumed",
        .nodes = &.{ fakeNode("first", &.{}), fakeNode("second", &.{"first"}) },
    }, .{
        .resume_from = &.{.{ .node = "first", .status = .succeeded, .output = "cached" }},
    }, &diag);

    try testing.expect(report.succeeded());
    try testing.expectEqual(1, calls.load(.seq_cst));
    try testing.expectEqualStrings("done:second:cached", report.results[1].output);
    try testing.expectEqual(12, report.total_input_tokens);
    try testing.expectEqual(34, report.total_output_tokens);
    try testing.expect(std.mem.indexOf(u8, log_writer.buffered(), "model=claude-sonnet input_tokens=12 output_tokens=34") != null);
}
