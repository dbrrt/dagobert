//! Schedules workflow nodes in dependency order, using a fixed set of executors.

const std = @import("std");
const Cache = @import("Cache.zig");
const dag = @import("dag.zig");
const Executor = @import("Executor.zig");
const Logger = @import("Logger.zig");
const Scheduler = @import("Scheduler.zig");
const Trace = @import("Trace.zig");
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

pub const CheckpointSink = struct {
    ptr: ?*anyopaque = null,
    writeFn: *const fn (ptr: ?*anyopaque, results: []const Result) void,

    pub fn emit(s: CheckpointSink, results: []const Result) void {
        s.writeFn(s.ptr, results);
    }
};

pub const RunOptions = struct {
    /// Runtime workflow input values validated upfront against `wf.inputs`.
    inputs: std.json.ObjectMap = .empty,
    /// Previously succeeded results to seed before running remaining nodes.
    resume_from: []const Result = &.{},
    /// Invoked on the scheduler-owner task after each node succeeds.
    on_checkpoint: ?CheckpointSink = null,
    /// Single-owner Chrome Trace Event timeline collector mutated solely on the scheduler task.
    trace: ?*Trace = null,
    /// Single-owner content-addressed memoization store mutated solely on the scheduler task.
    cache: ?*Cache = null,
    /// Optional deterministic per-node simulated latency (in ms) indexed by `wf.nodes`,
    /// used by `eval_runner` to advance critical-path simulated elapsed time without sleeps.
    simulated_node_duration_ms: ?[]const ?u64 = null,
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
    try workflow.validateWhenCrossRefs(arena, wf, diag);
    try workflow.validateOutputCrossRefs(arena, wf, diag);
    for (wf.nodes) |node| {
        const executor = e.executors.get(node.type) orelse {
            diag.* = try std.fmt.allocPrint(arena, "node \"{s}\" has unknown type \"{s}\"", .{ node.id, node.type });
            return error.InvalidWorkflow;
        };
        if (try executor.validate(arena, node.with)) |problem| {
            diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
            return error.InvalidWorkflow;
        }
        if (try executor.validateReferences(arena, node.with, .{ .inputs = wf.inputs, .depends_on = node.depends_on })) |problem| {
            diag.* = try std.fmt.allocPrint(arena, "node \"{s}\": {s}", .{ node.id, problem });
            return error.InvalidWorkflow;
        }
    }
    return graph;
}

const NodeCompletion = struct {
    index: usize,
    attempt: u32,
    ts_us: u64,
    dur_us: u64,
    outcome: Executor.Outcome,
    task_arena: std.heap.ArenaAllocator,
};

const PendingBackoff = struct {
    active: bool = false,
    attempt: u32 = 0,
    delay_ms: u64 = 0,
    start_us: u64 = 0,
    reason: []const u8 = "",
};

const EngineEvent = union(enum) {
    node_done: NodeCompletion,
    retry_ready: usize,
    deadline_reached: u64,
};

fn elapsedUs(io: Io, start: Io.Timestamp) u64 {
    const ns = start.untilNow(io, .awake).toNanoseconds();
    return @intCast(@max(0, @divTrunc(ns, std.time.ns_per_us)));
}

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
    const workflow_inputs = try workflow.resolveInputsJson(arena, wf.inputs, options.inputs, diag);

    // Scheduling state and `arena` belong solely to this task. Each node task
    // allocates in its own `task_arena`, which is copied into `arena` and freed
    // here upon completion.
    var scheduler = try Scheduler.initWithInputs(arena, wf, graph, e.concurrency, workflow_inputs);
    var budget_logged = false;
    if (options.resume_from.len > 0) {
        try scheduler.resumeFrom(arena, options.resume_from, diag);
        if (scheduler.budget_exceeded) |reason| {
            budget_logged = true;
            e.logger.log(io, .WARN, "workflow budget exceeded", .{
                .workflow = wf.name,
                .reason = reason,
            });
        }
    }

    const run_start: Io.Timestamp = .now(io, .awake);
    const active_cache_keys = try arena.alloc(?[]const u8, wf.nodes.len);
    @memset(active_cache_keys, null);
    var pending_backoffs: []PendingBackoff = &.{};
    if (options.trace) |tr| {
        try tr.recordLaneName(arena, 0, try std.fmt.allocPrint(arena, "workflow: {s}", .{wf.name}));
        for (wf.nodes, 0..) |node, idx| {
            try tr.recordLaneName(
                arena,
                @intCast(idx + 1),
                try std.fmt.allocPrint(arena, "{s} [{s}]", .{ node.id, node.type }),
            );
        }
        pending_backoffs = try arena.alloc(PendingBackoff, wf.nodes.len);
        @memset(pending_backoffs, .{});
    }

    var events: Io.Queue(EngineEvent) = .init(try arena.alloc(EngineEvent, wf.nodes.len + 1));
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);
    if (options.simulated_node_duration_ms == null) {
        if (wf.budget) |b| {
            if (b.max_duration_ms) |limit_ms| {
                if (scheduler.budget_exceeded == null) {
                    if (tasks.concurrent(io, waitDeadlineTimer, .{ io, &events, limit_ms })) |_| {} else |_| {}
                }
            }
        }
    }

    while (true) {
        while (scheduler.takeSkipped()) |sk| {
            e.logger.log(io, .INFO, "node skipped", .{
                .node = sk.node,
                .type = wf.nodes[sk.index].type,
                .reason = sk.reason,
            });
            if (options.trace) |tr| {
                try tr.recordSkip(arena, sk.index, sk.node, wf.nodes[sk.index].type, elapsedUs(io, run_start), sk.reason);
            }
        }
        while (try scheduler.next(arena)) |job| {
            if (job.node.cache) {
                if (options.cache) |cache_store| {
                    const key = try Cache.computeKey(arena, job.node.type, job.node.with, job.inputs, job.workflow_inputs);
                    if (cache_store.get(key)) |hit| {
                        const hit_us = elapsedUs(io, run_start);
                        _ = try scheduler.completeCached(arena, job.index, hit.output, hit.usage.model);
                        if (hit.usage.model.len > 0) {
                            e.logger.log(io, .INFO, "node cached", .{
                                .node = job.node.id,
                                .type = job.node.type,
                                .model = hit.usage.model,
                            });
                        } else {
                            e.logger.log(io, .INFO, "node cached", .{
                                .node = job.node.id,
                                .type = job.node.type,
                            });
                        }
                        if (options.trace) |tr| {
                            try tr.recordCacheHit(arena, job.index, job.node.id, job.node.type, hit_us, hit.usage.model);
                        }
                        if (options.on_checkpoint) |sink| {
                            sink.emit(try scheduler.checkpoint(arena));
                        }
                        while (scheduler.takeSkipped()) |sk| {
                            e.logger.log(io, .INFO, "node skipped", .{
                                .node = sk.node,
                                .type = wf.nodes[sk.index].type,
                                .reason = sk.reason,
                            });
                            if (options.trace) |tr| {
                                try tr.recordSkip(arena, sk.index, sk.node, wf.nodes[sk.index].type, elapsedUs(io, run_start), sk.reason);
                            }
                        }
                        continue;
                    }
                    active_cache_keys[job.index] = key;
                }
            }
            if (tasks.concurrent(io, runNode, .{ e, io, &events, run_start, job })) |_| {} else |err| switch (err) {
                error.ConcurrencyUnavailable => {
                    const fail_us = elapsedUs(io, run_start);
                    _ = try scheduler.completeOutcome(arena, job.index, .{
                        .failure = "cannot start another task",
                    });
                    if (options.trace) |tr| {
                        try tr.recordNodeAttempt(
                            arena,
                            job.index,
                            job.node.id,
                            job.node.type,
                            job.attempt,
                            fail_us,
                            1,
                            "failed",
                            "cannot start another task",
                            .{},
                        );
                    }
                },
            }
        }
        if (scheduler.running == 0 and (scheduler.canceled or scheduler.budget_exceeded != null or scheduler.pending_retries == 0)) break;

        var ev = (if (scheduler.canceled) events.getOneUncancelable(io) else events.getOne(io)) catch |err| switch (err) {
            error.Closed => unreachable,
            error.Canceled => {
                scheduler.cancel();
                tasks.cancel(io);
                continue;
            },
        };

        switch (ev) {
            .retry_ready => |idx| {
                if (options.trace) |tr| {
                    if (pending_backoffs[idx].active) {
                        const pb = pending_backoffs[idx];
                        pending_backoffs[idx].active = false;
                        const now_us = elapsedUs(io, run_start);
                        try tr.recordRetryBackoff(
                            arena,
                            idx,
                            wf.nodes[idx].id,
                            wf.nodes[idx].type,
                            pb.attempt,
                            pb.delay_ms,
                            pb.start_us,
                            now_us -| pb.start_us,
                            pb.reason,
                        );
                    }
                }
                _ = try scheduler.releaseRetry(arena, idx);
            },
            .deadline_reached => |limit_ms| {
                const now_ms = @max(limit_ms +| 1, elapsedUs(io, run_start) / 1000);
                try scheduler.noteElapsedMs(arena, now_ms);
                if (!budget_logged) {
                    if (scheduler.budget_exceeded) |reason| {
                        budget_logged = true;
                        e.logger.log(io, .WARN, "workflow budget exceeded", .{
                            .workflow = wf.name,
                            .reason = reason,
                        });
                        tasks.cancel(io);
                    }
                }
            },
            .node_done => |*completion| {
                defer completion.task_arena.deinit();
                const owned = try cloneOutcome(arena, completion.outcome);
                const node = wf.nodes[completion.index];
                if (options.simulated_node_duration_ms) |sim_durs| {
                    const sim_ms: u64 = if (completion.index < sim_durs.len) (sim_durs[completion.index] orelse 0) else 0;
                    try scheduler.noteSimulatedAttemptMs(arena, completion.index, sim_ms);
                } else {
                    try scheduler.noteElapsedMs(arena, elapsedUs(io, run_start) / 1000);
                }
                const step_completion = try scheduler.completeOutcome(arena, completion.index, owned);
                if (!budget_logged) {
                    if (scheduler.budget_exceeded) |reason| {
                        budget_logged = true;
                        e.logger.log(io, .WARN, "workflow budget exceeded", .{
                            .workflow = wf.name,
                            .reason = reason,
                        });
                        tasks.cancel(io);
                    }
                }
                switch (step_completion) {
                    .finished => |res| {
                        if (res.fallback_used) {
                            e.logger.log(io, .WARN, "node recovered via fallback", .{
                                .node = node.id,
                                .type = node.type,
                                .attempts = res.attempts,
                                .@"error" = res.@"error",
                            });
                        }
                        if (options.trace) |tr| {
                            const status_str = if (res.fallback_used)
                                "fallback"
                            else if (res.status == .succeeded)
                                "succeeded"
                            else if ((scheduler.canceled or scheduler.budget_exceeded != null) and std.mem.eql(u8, res.@"error", "canceled"))
                                "canceled"
                            else
                                "failed";
                            const reason_opt = if (res.fallback_used)
                                res.@"error"
                            else if (res.status == .succeeded)
                                null
                            else
                                res.@"error";
                            try tr.recordNodeAttempt(
                                arena,
                                completion.index,
                                node.id,
                                node.type,
                                completion.attempt,
                                completion.ts_us,
                                completion.dur_us,
                                status_str,
                                reason_opt,
                                owned.usage,
                            );
                        }
                        if (res.status == .succeeded) {
                            if (!res.fallback_used and node.cache) {
                                if (options.cache) |cache_store| {
                                    if (active_cache_keys[completion.index]) |key| {
                                        try cache_store.put(.{
                                            .key = key,
                                            .node_type = node.type,
                                            .output = res.output,
                                            .usage = res.usage,
                                        });
                                    }
                                }
                            }
                            if (options.on_checkpoint) |sink| {
                                sink.emit(try scheduler.checkpoint(arena));
                            }
                        }
                    },
                    .retry => |r| {
                        if (options.trace) |tr| {
                            try tr.recordNodeAttempt(
                                arena,
                                completion.index,
                                node.id,
                                node.type,
                                completion.attempt,
                                completion.ts_us,
                                completion.dur_us,
                                "retrying",
                                r.reason,
                                owned.usage,
                            );
                        }
                        e.logger.log(io, .WARN, "node retrying", .{
                            .node = r.node,
                            .type = wf.nodes[r.index].type,
                            .attempt = r.attempt,
                            .max_attempts = r.max_attempts,
                            .backoff_ms = r.delay_ms,
                            .@"error" = r.reason,
                        });
                        const backoff_start_us = elapsedUs(io, run_start);
                        if (options.simulated_node_duration_ms != null) {
                            scheduler.noteSimulatedRetryDelayMs(r.index, r.delay_ms);
                            if (options.trace) |tr| {
                                try tr.recordRetryBackoff(
                                    arena,
                                    r.index,
                                    r.node,
                                    node.type,
                                    completion.attempt,
                                    r.delay_ms,
                                    backoff_start_us,
                                    @max(@as(u64, 1), r.delay_ms *| 1000),
                                    r.reason,
                                );
                            }
                            _ = try scheduler.releaseRetry(arena, r.index);
                        } else if (r.delay_ms == 0) {
                            if (options.trace) |tr| {
                                try tr.recordRetryBackoff(
                                    arena,
                                    r.index,
                                    r.node,
                                    node.type,
                                    completion.attempt,
                                    0,
                                    backoff_start_us,
                                    1,
                                    r.reason,
                                );
                            }
                            _ = try scheduler.releaseRetry(arena, r.index);
                        } else {
                            if (tasks.concurrent(io, waitRetryTimer, .{ io, &events, r.index, r.delay_ms })) |_| {
                                if (options.trace != null) {
                                    pending_backoffs[r.index] = .{
                                        .active = true,
                                        .attempt = completion.attempt,
                                        .delay_ms = r.delay_ms,
                                        .start_us = backoff_start_us,
                                        .reason = r.reason,
                                    };
                                }
                            } else |_| {
                                if (options.trace) |tr| {
                                    try tr.recordRetryBackoff(
                                        arena,
                                        r.index,
                                        r.node,
                                        node.type,
                                        completion.attempt,
                                        r.delay_ms,
                                        backoff_start_us,
                                        1,
                                        r.reason,
                                    );
                                }
                                _ = try scheduler.releaseRetry(arena, r.index);
                            }
                        }
                    },
                }
            },
        }
    }

    while (scheduler.takeSkipped()) |sk| {
        e.logger.log(io, .INFO, "node skipped", .{
            .node = sk.node,
            .type = wf.nodes[sk.index].type,
            .reason = sk.reason,
        });
        if (options.trace) |tr| {
            try tr.recordSkip(arena, sk.index, sk.node, wf.nodes[sk.index].type, elapsedUs(io, run_start), sk.reason);
        }
    }

    if (options.simulated_node_duration_ms == null and scheduler.budget_exceeded == null) {
        if (wf.budget == null or wf.budget.?.max_duration_ms == null) {
            const final_ms = elapsedUs(io, run_start) / 1000;
            if (final_ms > scheduler.elapsed_ms) scheduler.elapsed_ms = final_ms;
        }
    }
    const report = try scheduler.finish(arena);
    if (options.trace) |tr| {
        const end_us = elapsedUs(io, run_start);
        for (pending_backoffs, 0..) |pb, idx| {
            if (pb.active) {
                try tr.recordRetryBackoff(
                    arena,
                    idx,
                    wf.nodes[idx].id,
                    wf.nodes[idx].type,
                    pb.attempt,
                    pb.delay_ms,
                    pb.start_us,
                    end_us -| pb.start_us,
                    pb.reason,
                );
            }
        }
        for (graph.order) |idx| {
            const st = if (scheduler.results[idx]) |r| r.status else .skipped;
            if (st == .skipped and scheduler.skip_kind[idx] != .condition) {
                const reason = if (scheduler.skip_kind[idx] == .dependency)
                    "upstream dependency failed"
                else if (scheduler.budget_exceeded) |b|
                    b
                else
                    "canceled";
                try tr.recordSkip(arena, idx, wf.nodes[idx].id, wf.nodes[idx].type, end_us, reason);
            }
        }
        try tr.recordWorkflowSpan(arena, wf.name, end_us, report);
    }
    return report;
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

fn waitRetryTimer(io: Io, events: *Io.Queue(EngineEvent), index: usize, delay_ms: u64) void {
    io.sleep(.fromMilliseconds(@intCast(delay_ms)), .awake) catch return;
    events.putOneUncancelable(io, .{ .retry_ready = index }) catch unreachable;
}

fn waitDeadlineTimer(io: Io, events: *Io.Queue(EngineEvent), limit_ms: u64) void {
    io.sleep(.fromMilliseconds(@intCast(limit_ms +| 1)), .awake) catch return;
    events.putOneUncancelable(io, .{ .deadline_reached = limit_ms }) catch unreachable;
}

fn runNode(
    e: Engine,
    io: Io,
    events: *Io.Queue(EngineEvent),
    run_start: Io.Timestamp,
    job: Scheduler.Job,
) void {
    var task_arena: std.heap.ArenaAllocator = .init(std.heap.smp_allocator);
    const ts_us = elapsedUs(io, run_start);
    const attempt_start: Io.Timestamp = .now(io, .awake);
    const outcome = e.execute(task_arena.allocator(), io, job);
    const dur_us = elapsedUs(io, attempt_start);
    events.putOneUncancelable(io, .{ .node_done = .{
        .index = job.index,
        .attempt = job.attempt,
        .ts_us = ts_us,
        .dur_us = dur_us,
        .outcome = outcome,
        .task_arena = task_arena,
    } }) catch unreachable; // Never closed.
}

fn execute(e: Engine, arena: Allocator, io: Io, job: Scheduler.Job) Executor.Outcome {
    const node = job.node;
    if (job.attempt > 1) {
        e.logger.log(io, .INFO, "node started", .{ .node = node.id, .type = node.type, .attempt = job.attempt });
    } else {
        e.logger.log(io, .INFO, "node started", .{ .node = node.id, .type = node.type });
    }
    const start: Io.Timestamp = .now(io, .awake);
    const executor = e.executors.get(node.type).?; // Checked by validate.

    const outcome: Executor.Outcome = executeWithTimeout(executor, arena, io, .{
        .node_id = node.id,
        .with = node.with,
        .inputs = job.inputs,
        .workflow_inputs = job.workflow_inputs,
    }, node.timeout_ms) catch |err| failureFrom(err);

    return finishExecuteLog(e, io, node, start, outcome);
}

fn finishExecuteLog(
    e: Engine,
    io: Io,
    node: workflow.Node,
    start: Io.Timestamp,
    outcome: Executor.Outcome,
) Executor.Outcome {
    const duration = start.untilNow(io, .awake);
    if (outcome.failure) |message| {
        logOutcome(e.logger, io, .ERROR, "node failed", node, duration, outcome.usage, message);
        return outcome;
    }
    logOutcome(e.logger, io, .INFO, "node succeeded", node, duration, outcome.usage, null);
    return outcome;
}

fn executeWithTimeout(
    executor: Executor,
    arena: Allocator,
    io: Io,
    request: Executor.Request,
    timeout_ms: ?u64,
) Executor.ExecuteError!Executor.Outcome {
    const tms = timeout_ms orelse return executor.execute(arena, io, request);

    const Race = union(enum) {
        done: Executor.ExecuteError!Executor.Outcome,
        timeout: Io.Cancelable!void,
    };
    var buffer: [2]Race = undefined;
    var select: Io.Select(Race) = .init(io, &buffer);
    defer select.cancelDiscard();

    select.concurrent(.timeout, sleepTimeout, .{ io, tms }) catch {
        return executor.execute(arena, io, request);
    };
    select.concurrent(.done, Executor.execute, .{ executor, arena, io, request }) catch {
        return .{ .failure = "cannot start task" };
    };

    var finished: ?(Executor.ExecuteError!Executor.Outcome) = null;
    var timed_out = false;
    var ev: ?Race = try select.await();
    while (ev) |r| : (ev = select.cancel()) switch (r) {
        .done => |res| {
            if (!timed_out) finished = res;
        },
        .timeout => |res| {
            if (res) |_| {
                if (finished == null) timed_out = true;
            } else |_| {}
        },
    };

    if (timed_out) {
        return .{ .failure = try std.fmt.allocPrint(arena, "timed out after {d}ms", .{tms}) };
    }
    return finished orelse error.Canceled;
}

fn sleepTimeout(io: Io, ms: u64) Io.Cancelable!void {
    try io.sleep(.fromMilliseconds(@intCast(ms)), .awake);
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
const template_exec = @import("executor/template.zig");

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

test "enforces per-node timeout_ms while sibling branches complete and emits incremental checkpoints" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Nothing = struct {};
    var ctx: Nothing = .{};
    var engine = testEngine(3, Fake(Nothing, struct {
        fn f(_: *Nothing, _: Allocator, io: Io, r: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            if (std.mem.eql(u8, r.node_id, "hung")) {
                try io.sleep(.fromSeconds(60), .awake);
                return .{ .output = "never" };
            }
            return .{ .output = "ok" };
        }
    }.f).executor(&ctx));
    defer engine.executors.deinit(testing.allocator);

    const CpTracker = struct {
        calls: usize = 0,
        last_count: usize = 0,

        fn onCheckpoint(ptr: ?*anyopaque, results: []const Result) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            self.last_count = results.len;
        }
    };
    var tracker: CpTracker = .{};

    var diag: []const u8 = "";
    const report = try engine.runOptions(a, testing.io, .{
        .name = "timeouts",
        .nodes = &.{
            .{ .id = "hung", .type = "fake", .timeout_ms = 20 },
            .{ .id = "after_hung", .type = "fake", .depends_on = &.{"hung"} },
            .{ .id = "fast", .type = "fake" },
            .{ .id = "after_fast", .type = "fake", .depends_on = &.{"fast"} },
        },
    }, .{
        .on_checkpoint = .{ .ptr = &tracker, .writeFn = CpTracker.onCheckpoint },
    }, &diag);

    try testing.expect(!report.succeeded());
    try expectStatus(report, "hung", .failed);
    try expectStatus(report, "after_hung", .skipped);
    try expectStatus(report, "fast", .succeeded);
    try expectStatus(report, "after_fast", .succeeded);
    try testing.expectEqualStrings("timed out after 20ms", report.results[0].@"error");
    try testing.expectEqual(2, tracker.calls);
    try testing.expectEqual(2, tracker.last_count);
}

test "retries transient failures with non-blocking backoff and cancels cleanly mid-backoff" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var flaky_calls: std.atomic.Value(u32) = .init(0);
    var engine = testEngine(2, Fake(std.atomic.Value(u32), struct {
        fn f(counter: *std.atomic.Value(u32), _: Allocator, _: Io, r: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            if (std.mem.eql(u8, r.node_id, "flaky")) {
                const n = counter.fetchAdd(1, .seq_cst) + 1;
                if (n < 3) return .{ .failure = "temporary upstream 503" };
                return .{ .output = "recovered" };
            }
            return .{ .output = "sibling-ok" };
        }
    }.f).executor(&flaky_calls));
    defer engine.executors.deinit(testing.allocator);

    var diag: []const u8 = "";
    const report = try engine.run(a, io, .{
        .name = "retry-ok",
        .nodes = &.{
            .{ .id = "flaky", .type = "fake", .retry = .{ .max_attempts = 3, .backoff_ms = 10 } },
            .{ .id = "sibling", .type = "fake" },
            .{ .id = "join", .type = "fake", .depends_on = &.{ "flaky", "sibling" } },
        },
    }, &diag);
    try testing.expect(report.succeeded());
    try testing.expectEqual(3, flaky_calls.load(.seq_cst));
    try testing.expectEqual(3, report.results[0].attempts);

    // Cancelation while sleeping in retry backoff must return promptly without hanging.
    var fail_once: Io.Event = .unset;
    var engine2 = testEngine(1, Fake(Io.Event, struct {
        fn f(ev: *Io.Event, _: Allocator, task_io: Io, _: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            ev.set(task_io);
            return .{ .failure = "always fails" };
        }
    }.f).executor(&fail_once));
    defer engine2.executors.deinit(testing.allocator);

    const wf_sleep: workflow.Workflow = .{
        .name = "cancel-backoff",
        .nodes = &.{.{
            .id = "slow_retry",
            .type = "fake",
            .retry = .{ .max_attempts = 5, .backoff_ms = 60_000 },
        }},
    };
    var fut = try io.concurrent(run, .{ engine2, a, io, wf_sleep, &diag });
    fail_once.waitUncancelable(io);
    try io.sleep(.fromMilliseconds(10), .awake);
    const canceled_rep = try fut.cancel(io);
    try testing.expect(canceled_rep.canceled);
    try expectStatus(canceled_rep, "slow_retry", .failed);
}

test "validates workflow inputs, when cross-refs, and template input refs upfront and skips untaken branches under TSan" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const State = struct {
        untaken_called: std.atomic.Value(u32) = .init(0),
        flaky_attempts: std.atomic.Value(u32) = .init(0),
    };
    var state: State = .{};

    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{
                "fake",
                Fake(State, struct {
                    fn f(st: *State, exec_a: Allocator, _: Io, r: Executor.Request) Executor.ExecuteError!Executor.Outcome {
                        if (std.mem.eql(u8, r.node_id, "untaken")) {
                            _ = st.untaken_called.fetchAdd(1, .seq_cst);
                            return .{ .output = "BUG" };
                        }
                        if (std.mem.eql(u8, r.node_id, "taken_flaky")) {
                            const n = st.flaky_attempts.fetchAdd(1, .seq_cst) + 1;
                            if (n < 2) return .{ .failure = "transient" };
                            return .{ .output = try std.fmt.allocPrint(exec_a, "branch:{s}", .{r.workflow_inputs[0].output}) };
                        }
                        return .{ .output = "{\"route\":\"taken\"}" };
                    }
                }.f).executor(&state),
            },
            .{ "template", template_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 4, .logger = &logger };
    var diag: []const u8 = "";

    // 1. Rejects when.node not in depends_on upfront.
    const bad_when_node = try workflow.parse(a,
        \\name: bad-when
        \\nodes:
        \\  - id: a
        \\    type: fake
        \\  - id: b
        \\    type: fake
        \\    when: { node: a, equals: ok }
    , &diag);
    try testing.expectError(error.InvalidWorkflow, engine.validate(a, bad_when_node, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "must be listed in depends_on") != null);

    // 2. Rejects when.input not declared in wf.inputs upfront.
    const bad_when_in = try workflow.parse(a,
        \\name: bad-when-in
        \\nodes:
        \\  - id: a
        \\    type: fake
        \\    when: { input: undeclared, equals: x }
    , &diag);
    try testing.expectError(error.InvalidWorkflow, engine.validate(a, bad_when_in, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "not declared in workflow inputs") != null);

    // 3. Rejects undefined {{inputs.missing}} in template upfront.
    const bad_tpl_ref = try workflow.parse(a,
        \\name: bad-tpl
        \\inputs:
        \\  env: { type: string }
        \\nodes:
        \\  - id: t
        \\    type: template
        \\    with:
        \\      template: "Deploy to {{inputs.missing}}"
    , &diag);
    try testing.expectError(error.InvalidWorkflow, engine.validate(a, bad_tpl_ref, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "inputs.missing") != null);

    // 4. Full concurrent run with workflow inputs, when, retry, and join:any.
    const wf = try workflow.parse(a,
        \\name: branch-run
        \\inputs:
        \\  env: { type: string }
        \\nodes:
        \\  - id: route
        \\    type: fake
        \\  - id: untaken
        \\    type: fake
        \\    depends_on: [route]
        \\    when: { node: route, pointer: /route, equals: other }
        \\  - id: taken_flaky
        \\    type: fake
        \\    depends_on: [route]
        \\    when: { node: route, pointer: /route, equals: taken }
        \\    retry: { max_attempts: 2, backoff_ms: 5 }
        \\  - id: summary
        \\    type: template
        \\    depends_on: [untaken, taken_flaky]
        \\    join: any
        \\    with:
        \\      template: "[{{inputs.env}}] {{taken_flaky}}"
    , &diag);

    // Missing required input `env` fails upfront before any executor runs!
    try testing.expectError(error.InvalidWorkflow, engine.runOptions(a, io, wf, .{}, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "missing required workflow input \"env\"") != null);
    try testing.expectEqual(0, state.flaky_attempts.load(.seq_cst));

    var runtime_inputs: std.json.ObjectMap = .empty;
    try runtime_inputs.put(a, "env", .{ .string = "prod" });
    const report = try engine.runOptions(a, io, wf, .{ .inputs = runtime_inputs }, &diag);
    try testing.expect(report.succeeded());
    try testing.expectEqual(0, state.untaken_called.load(.seq_cst));
    try testing.expectEqual(2, state.flaky_attempts.load(.seq_cst));
    try testing.expectEqual(1, report.skipped);
    try testing.expectEqual(1, report.condition_skipped);
    try testing.expectEqualStrings("[prod] branch:prod", report.results[3].output);
}

test "executes diamond conditional router with when, join:any, and coalesce under TSan" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "template", template_exec.executor },
            .{ "coalesce", @import("executor/coalesce.zig").executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 4, .logger = &logger };
    var diag: []const u8 = "";

    // Rejects coalesce prefer referencing a node not in depends_on upfront.
    const bad_coalesce = try workflow.parse(a,
        \\name: bad-coalesce
        \\nodes:
        \\  - id: a
        \\    type: template
        \\    with: { template: "ok" }
        \\  - id: m
        \\    type: coalesce
        \\    depends_on: [a]
        \\    with: { prefer: [a, ghost] }
    , &diag);
    try testing.expectError(error.InvalidWorkflow, engine.validate(a, bad_coalesce, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "must be listed in depends_on") != null);

    const wf = try workflow.parse(a,
        \\name: router
        \\inputs:
        \\  route: { type: string }
        \\nodes:
        \\  - id: alpha
        \\    type: template
        \\    when: { input: route, equals: alpha }
        \\    with: { template: "ALPHA" }
        \\  - id: beta
        \\    type: template
        \\    when: { input: route, equals: beta }
        \\    with: { template: "BETA" }
        \\  - id: merged
        \\    type: coalesce
        \\    depends_on: [alpha, beta]
        \\    join: any
        \\    with:
        \\      prefer: [alpha, beta]
        \\      format: json
    , &diag);

    var in_map: std.json.ObjectMap = .empty;
    try in_map.put(a, "route", .{ .string = "beta" });
    const rep = try engine.runOptions(a, io, wf, .{ .inputs = in_map }, &diag);
    try testing.expect(rep.succeeded());
    try testing.expectEqual(1, rep.condition_skipped);
    try testing.expectEqualStrings("{\"source\":\"beta\",\"value\":\"BETA\"}", rep.results[2].output);
}

test "records Chrome Trace Event timeline across parallel branches, retry backoff, and condition-skips under TSan" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const State = struct {
        flaky_attempts: std.atomic.Value(usize) = .init(0),

        fn run(s: *@This(), _: Allocator, task_io: Io, req: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            if (std.mem.eql(u8, req.node_id, "parallel_a")) {
                task_io.sleep(.fromMilliseconds(4), .awake) catch return error.Canceled;
                return .{
                    .output = "A_SECRET_OUTPUT",
                    .usage = .{ .model = "gpt-4o-mini", .input_tokens = 30, .output_tokens = 12 },
                };
            }
            if (std.mem.eql(u8, req.node_id, "parallel_flaky")) {
                const n = s.flaky_attempts.fetchAdd(1, .seq_cst);
                task_io.sleep(.fromMilliseconds(2), .awake) catch return error.Canceled;
                if (n == 0) return .{ .failure = "HTTP 503 overloaded" };
                return .{
                    .output = "B_SECRET_OUTPUT",
                    .usage = .{ .model = "text-embedding-3-small", .input_tokens = 18 },
                };
            }
            return .{ .output = "ok" };
        }
    };

    var state: State = .{};
    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "fake", Fake(State, State.run).executor(&state) },
            .{ "template", template_exec.executor },
            .{ "coalesce", @import("executor/coalesce.zig").executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 4, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: traced-dag
        \\inputs:
        \\  secret_token: { type: string }
        \\nodes:
        \\  - id: parallel_a
        \\    type: fake
        \\  - id: parallel_flaky
        \\    type: fake
        \\    retry: { max_attempts: 2, backoff_ms: 5 }
        \\  - id: untaken_branch
        \\    type: template
        \\    depends_on: [parallel_a]
        \\    when: { input: secret_token, equals: never }
        \\    with: { template: "{{inputs.secret_token}}" }
        \\  - id: merge
        \\    type: coalesce
        \\    depends_on: [untaken_branch, parallel_flaky]
        \\    join: any
        \\    with: { prefer: [untaken_branch, parallel_flaky] }
    , &diag);

    var in_map: std.json.ObjectMap = .empty;
    try in_map.put(a, "secret_token", .{ .string = "SUPER_SECRET_INPUT_VALUE" });
    var trace: Trace = .empty;
    const report = try engine.runOptions(a, io, wf, .{
        .inputs = in_map,
        .trace = &trace,
    }, &diag);
    try testing.expect(report.succeeded());

    const json = try trace.toJson(a);
    // Must not leak input values or raw node outputs in trace metadata!
    try testing.expect(std.mem.indexOf(u8, json, "SUPER_SECRET_INPUT_VALUE") == null);
    try testing.expect(std.mem.indexOf(u8, json, "A_SECRET_OUTPUT") == null);
    try testing.expect(std.mem.indexOf(u8, json, "B_SECRET_OUTPUT") == null);

    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, json, .{});
    const evs = parsed.object.get("traceEvents").?.array.items;

    var saw_retrying = false;
    var saw_backoff = false;
    var saw_skip = false;
    var saw_workflow = false;
    var saw_tokens = false;
    for (evs) |ev| {
        const cat = ev.object.get("cat").?.string;
        const args = ev.object.get("args").?.object;
        if (std.mem.eql(u8, cat, "node")) {
            const st = args.get("status").?.string;
            if (std.mem.eql(u8, st, "retrying")) saw_retrying = true;
            if (args.get("input_tokens")) |tok| {
                if (tok.integer == 30) saw_tokens = true;
            }
        } else if (std.mem.eql(u8, cat, "retry")) {
            saw_backoff = true;
            try testing.expectEqual(@as(i64, 5), args.get("backoff_ms").?.integer);
        } else if (std.mem.eql(u8, cat, "skip")) {
            saw_skip = true;
            try testing.expectEqualStrings("when condition false", args.get("reason").?.string);
        } else if (std.mem.eql(u8, cat, "workflow")) {
            saw_workflow = true;
            try testing.expectEqualStrings("succeeded", args.get("status").?.string);
            try testing.expectEqual(@as(i64, 48), args.get("input_tokens").?.integer);
            try testing.expectEqual(@as(i64, 12), args.get("output_tokens").?.integer);
            try testing.expectEqual(@as(i64, 1), args.get("condition_skipped").?.integer);
        }
    }
    try testing.expect(saw_retrying);
    try testing.expect(saw_backoff);
    try testing.expect(saw_skip);
    try testing.expect(saw_workflow);
    try testing.expect(saw_tokens);
}

test "memoizes cache:true nodes across runs, invalidates on input change, skips failed nodes, and composes with resume and outputs under TSan" {
    const io = testing.io;
    var setup_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();

    const State = struct {
        embed_calls: std.atomic.Value(u32) = .init(0),
        fail_next: std.atomic.Value(bool) = .init(false),

        fn run(s: *@This(), task_arena: Allocator, _: Io, req: Executor.Request) !Executor.Outcome {
            _ = s.embed_calls.fetchAdd(1, .seq_cst);
            if (s.fail_next.load(.seq_cst)) {
                return .{ .failure = "transient upstream outage" };
            }
            var q: []const u8 = "";
            for (req.workflow_inputs) |wi| {
                if (std.mem.eql(u8, wi.node, "query")) q = wi.output;
            }
            return .{
                .output = try std.fmt.allocPrint(task_arena, "{{\"vec\":\"emb:{s}\"}}", .{q}),
                .usage = .{ .model = "text-embedding-3-small", .input_tokens = 25, .output_tokens = 0 },
            };
        }
    };

    var state: State = .{};
    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "fake_embed", Fake(State, State.run).executor(&state) },
            .{ "template", template_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 4, .logger = &logger };
    var diag: []const u8 = "";

    // Upfront validation rejects outputs referencing nonexistent nodes.
    const bad_out_wf = try workflow.parse(sa,
        \\name: bad-outputs
        \\nodes:
        \\  - id: a
        \\    type: template
        \\    with: { template: "hi" }
        \\outputs:
        \\  broken: ghost
    , &diag);
    try testing.expectError(error.InvalidWorkflow, engine.validate(sa, bad_out_wf, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown node \"ghost\"") != null);

    const wf = try workflow.parse(sa,
        \\name: cached-rag
        \\inputs:
        \\  query: { type: string }
        \\nodes:
        \\  - id: embed
        \\    type: fake_embed
        \\    cache: true
        \\  - id: answer
        \\    type: template
        \\    depends_on: [embed]
        \\    cache: true
        \\    with:
        \\      template: "Result={{embed}}"
        \\outputs:
        \\  vector:
        \\    node: embed
        \\    pointer: /vec
        \\  summary: answer
    , &diag);

    var cache: Cache = .init(testing.allocator);
    defer cache.deinit();

    // 1. Failed node must NOT enter the cache.
    state.fail_next.store(true, .seq_cst);
    {
        var run_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer run_arena.deinit();
        const ra = run_arena.allocator();
        var in_map: std.json.ObjectMap = .empty;
        try in_map.put(ra, "query", .{ .string = "zig" });
        const rep = try engine.runOptions(ra, io, wf, .{ .inputs = in_map, .cache = &cache }, &diag);
        try testing.expect(!rep.succeeded());
        try testing.expectEqual(@as(usize, 0), cache.count());
        try testing.expectEqual(@as(u32, 1), state.embed_calls.load(.seq_cst));
    }

    // 2. Successful run populates cache (entries outlive run_arena!) and projects outputs.
    state.fail_next.store(false, .seq_cst);
    {
        var run_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer run_arena.deinit();
        const ra = run_arena.allocator();
        var in_map: std.json.ObjectMap = .empty;
        try in_map.put(ra, "query", .{ .string = "zig" });
        const rep = try engine.runOptions(ra, io, wf, .{ .inputs = in_map, .cache = &cache }, &diag);
        try testing.expect(rep.succeeded());
        try testing.expectEqual(@as(usize, 0), rep.cached);
        try testing.expectEqual(@as(u64, 25), rep.total_input_tokens);
        try testing.expectEqual(@as(usize, 2), cache.count());
        try testing.expectEqual(@as(u32, 2), state.embed_calls.load(.seq_cst));
        try testing.expectEqual(@as(usize, 2), rep.outputs.len);
        try testing.expectEqualStrings("emb:zig", rep.outputs[0].value);
    }

    // 3. Repeat run with identical inputs hits cache without invoking executors or double-counting tokens.
    {
        var run_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer run_arena.deinit();
        const ra = run_arena.allocator();
        var in_map: std.json.ObjectMap = .empty;
        try in_map.put(ra, "query", .{ .string = "zig" });
        var tr: Trace = .empty;
        const rep = try engine.runOptions(ra, io, wf, .{
            .inputs = in_map,
            .cache = &cache,
            .trace = &tr,
        }, &diag);
        try testing.expect(rep.succeeded());
        try testing.expectEqual(@as(u32, 2), state.embed_calls.load(.seq_cst));
        try testing.expectEqual(@as(usize, 2), rep.cached);
        try testing.expectEqual(@as(u64, 0), rep.total_input_tokens);
        try testing.expect(rep.results[0].cached);
        try testing.expectEqual(@as(u32, 0), rep.results[0].attempts);
        try testing.expectEqualStrings("text-embedding-3-small", rep.results[0].usage.model);
        try testing.expectEqualStrings("emb:zig", rep.outputs[0].value);

        const trace_json = try tr.toJson(ra);
        try testing.expect(std.mem.indexOf(u8, trace_json, "\"cat\":\"cache\"") != null);
        try testing.expect(std.mem.indexOf(u8, trace_json, "\"cached_nodes\":2") != null);
    }

    // 4. Changed input invalidates content-addressed key and re-executes.
    {
        var run_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer run_arena.deinit();
        const ra = run_arena.allocator();
        var in_map: std.json.ObjectMap = .empty;
        try in_map.put(ra, "query", .{ .string = "wasm" });
        const rep = try engine.runOptions(ra, io, wf, .{ .inputs = in_map, .cache = &cache }, &diag);
        try testing.expect(rep.succeeded());
        try testing.expectEqual(@as(u32, 3), state.embed_calls.load(.seq_cst));
        try testing.expectEqual(@as(usize, 0), rep.cached);
        try testing.expectEqual(@as(usize, 4), cache.count());
        try testing.expectEqualStrings("emb:wasm", rep.outputs[0].value);
    }

    // 5. Resume + Cache composition: seeded node from resume_from feeds cached downstream node.
    {
        var run_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer run_arena.deinit();
        const ra = run_arena.allocator();
        var in_map: std.json.ObjectMap = .empty;
        try in_map.put(ra, "query", .{ .string = "wasm" });
        const seeded = [_]Result{.{
            .node = "embed",
            .status = .succeeded,
            .output = "{\"vec\":\"emb:wasm\"}",
            .attempts = 1,
        }};
        const rep = try engine.runOptions(ra, io, wf, .{
            .inputs = in_map,
            .resume_from = &seeded,
            .cache = &cache,
        }, &diag);
        try testing.expect(rep.succeeded());
        try testing.expectEqual(@as(u32, 3), state.embed_calls.load(.seq_cst));
        try testing.expect(!rep.results[0].cached);
        try testing.expect(rep.results[1].cached);
        try testing.expectEqual(@as(usize, 1), rep.cached);
    }
}

test "chains mock embed, rank, switch, template, and declared outputs under TSan" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const rank_exec = @import("executor/rank.zig");
    const switch_exec = @import("executor/switch.zig");

    const EmbedMock = struct {
        fn run(_: *@This(), _: Allocator, _: Io, req: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            for (req.workflow_inputs) |wi| {
                if (std.mem.eql(u8, wi.node, "topic") and std.mem.eql(u8, wi.output, "wasm")) {
                    return .{ .output = "{\"embedding\":[0.0,1.0,0.0]}" };
                }
            }
            return .{ .output = "{\"embedding\":[1.0,0.0,0.0]}" };
        }
    };

    var mock: EmbedMock = .{};
    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "mock_embed", Fake(EmbedMock, EmbedMock.run).executor(&mock) },
            .{ "rank", rank_exec.executor },
            .{ "switch", switch_exec.executor },
            .{ "template", template_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 4, .logger = &logger };
    var diag: []const u8 = "";

    // Upfront cross-ref checks catch missing depends_on for `rank` and `switch`.
    const bad_ref_wf = try workflow.parse(a,
        \\name: bad-rank-deps
        \\nodes:
        \\  - id: q
        \\    type: mock_embed
        \\  - id: r
        \\    type: rank
        \\    with:
        \\      query_from: q
        \\      candidates:
        \\        - { id: a, text: hi, vector: [1.0] }
    , &diag);
    try testing.expectError(error.InvalidWorkflow, engine.validate(a, bad_ref_wf, &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "query_from") != null);

    const wf = try workflow.parse(a,
        \\name: semantic-switch-pipeline
        \\inputs:
        \\  topic: { type: string, default: zig }
        \\  tier: { type: string, default: pro }
        \\nodes:
        \\  - id: route_prompt
        \\    type: switch
        \\    with:
        \\      on: "{{inputs.tier}}"
        \\      cases:
        \\        free: "Brief:"
        \\        pro: "Detailed:"
        \\      default: "Standard:"
        \\  - id: q_vec
        \\    type: mock_embed
        \\  - id: top_doc
        \\    type: rank
        \\    depends_on: [q_vec]
        \\    with:
        \\      metric: cosine
        \\      query_from: q_vec
        \\      candidates:
        \\        - { id: doc_zig, text: "Zig 0.16 sans-IO scheduler", vector: [0.95, 0.05, 0.0] }
        \\        - { id: doc_wasm, text: "Browser WASM zero-hop DAGs", vector: [0.05, 0.95, 0.0] }
        \\      top_k: 1
        \\      output_format: top
        \\  - id: summary
        \\    type: template
        \\    depends_on: [route_prompt, top_doc]
        \\    with:
        \\      template: "{{route_prompt}} {{top_doc}}"
        \\outputs:
        \\  best_id:
        \\    node: top_doc
        \\    pointer: /id
        \\  best_text:
        \\    node: top_doc
        \\    pointer: /text
        \\  rendered: summary
    , &diag);

    var in_map: std.json.ObjectMap = .empty;
    try in_map.put(a, "topic", .{ .string = "wasm" });
    try in_map.put(a, "tier", .{ .string = "pro" });

    const rep = try engine.runOptions(a, io, wf, .{ .inputs = in_map }, &diag);
    try testing.expect(rep.succeeded());
    try testing.expectEqual(@as(usize, 3), rep.outputs.len);
    try testing.expectEqualStrings("doc_wasm", rep.outputs[0].value);
    try testing.expectEqualStrings("Browser WASM zero-hop DAGs", rep.outputs[1].value);
    try testing.expect(std.mem.startsWith(u8, rep.outputs[2].value, "Detailed: "));
}

test "Engine enforces workflow token budget mid-run, exempts cache hits, and records trace" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const MockLlm = struct {
        fn exec(_: *@This(), exec_arena: Allocator, _: Io, req: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            const tokens_val = req.with.get("tokens") orelse return .{ .output = "ok" };
            const n: u64 = @intCast(tokens_val.integer);
            return .{
                .output = try std.fmt.allocPrint(exec_arena, "out-{s}", .{req.node_id}),
                .usage = .{
                    .model = "mock-gpt",
                    .input_tokens = n,
                    .output_tokens = n,
                },
            };
        }
    };

    var mock: MockLlm = .{};
    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "mock_llm", Fake(MockLlm, MockLlm.exec).executor(&mock) },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 2, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: budget-guardrail
        \\budget:
        \\  max_total_tokens: 100
        \\nodes:
        \\  - id: step1
        \\    type: mock_llm
        \\    cache: true
        \\    with:
        \\      tokens: 60
        \\  - id: step2
        \\    type: mock_llm
        \\    depends_on: [step1]
        \\    with:
        \\      tokens: 30
    , &diag);

    var cache_store: Cache = .init(testing.allocator);
    defer cache_store.deinit();

    // First run: step1 spends 120 tokens (> 100), tripping budget before step2 starts.
    var trace1: Trace = .empty;
    const rep1 = try engine.runOptions(a, io, wf, .{
        .cache = &cache_store,
        .trace = &trace1,
    }, &diag);
    try testing.expect(!rep1.succeeded());
    try testing.expect(rep1.budget_exceeded != null);
    try testing.expect(std.mem.indexOf(u8, rep1.budget_exceeded.?, "max_total_tokens budget exceeded (120 > 100)") != null);
    try testing.expectEqual(@as(usize, 0), rep1.failed);
    try testing.expectEqual(@as(usize, 1), rep1.skipped);
    try testing.expectEqual(Scheduler.Status.succeeded, rep1.results[0].status);
    try testing.expectEqual(Scheduler.Status.skipped, rep1.results[1].status);

    const trace_json = try trace1.toJson(a);
    try testing.expect(std.mem.indexOf(u8, trace_json, "\"status\":\"budget_exceeded\"") != null);
    try testing.expect(std.mem.indexOf(u8, trace_json, "\"budget_exceeded\":\"max_total_tokens budget exceeded (120 > 100)\"") != null);

    // Second run with warm cache: step1 is a cache hit (0 newly billed tokens), so step2 (60 total tokens <= 100) runs and succeeds!
    const rep2 = try engine.runOptions(a, io, wf, .{ .cache = &cache_store }, &diag);
    try testing.expect(rep2.succeeded());
    try testing.expect(rep2.budget_exceeded == null);
    try testing.expectEqual(@as(usize, 1), rep2.cached);
    try testing.expectEqual(@as(u64, 30), rep2.total_input_tokens);
    try testing.expectEqual(@as(u64, 30), rep2.total_output_tokens);
    try testing.expectEqual(Scheduler.Status.succeeded, rep2.results[1].status);
}

test "Engine combines numeric when thresholds, token budget, and guard JSON schema under TSan" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const guard_exec = @import("executor/guard.zig");
    const coalesce_exec = @import("executor/coalesce.zig");

    const JudgeMock = struct {
        fn exec(_: *@This(), exec_arena: Allocator, _: Io, req: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            var score_txt: []const u8 = "0.91";
            for (req.workflow_inputs) |wi| {
                if (std.mem.eql(u8, wi.node, "score")) score_txt = wi.output;
            }
            return .{
                .output = try std.fmt.allocPrint(exec_arena, "{{\"answer\":\"verified\",\"score\":{s}}}", .{score_txt}),
                .usage = .{ .model = "mock-judge", .input_tokens = 25, .output_tokens = 15 },
            };
        }
    };

    var mock: JudgeMock = .{};
    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "judge_llm", Fake(JudgeMock, JudgeMock.exec).executor(&mock) },
            .{ "guard", guard_exec.executor },
            .{ "template", template_exec.executor },
            .{ "coalesce", coalesce_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 2, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: phase-m-combined
        \\budget:
        \\  max_total_tokens: 100
        \\inputs:
        \\  score: { type: number, default: 0.91 }
        \\nodes:
        \\  - id: judge
        \\    type: judge_llm
        \\  - id: verify
        \\    type: guard
        \\    depends_on: [judge]
        \\    with:
        \\      schema:
        \\        type: object
        \\        required: [answer, score]
        \\        additionalProperties: false
        \\        properties:
        \\          answer: { type: string, minLength: 1 }
        \\          score: { type: number, minimum: 0, maximum: 1 }
        \\  - id: high_conf
        \\    type: template
        \\    depends_on: [verify]
        \\    when:
        \\      node: verify
        \\      pointer: /score
        \\      gte: 0.8
        \\    with:
        \\      template: "HIGH:{{verify}}"
        \\  - id: low_conf
        \\    type: template
        \\    depends_on: [verify]
        \\    when:
        \\      node: verify
        \\      pointer: /score
        \\      lt: 0.8
        \\    with:
        \\      template: "LOW:{{verify}}"
        \\  - id: final
        \\    type: coalesce
        \\    depends_on: [high_conf, low_conf]
        \\    join: any
        \\outputs:
        \\  result: final
    , &diag);

    const rep_high = try engine.run(a, io, wf, &diag);
    try testing.expect(rep_high.succeeded());
    try testing.expect(std.mem.startsWith(u8, rep_high.outputs[0].value, "HIGH:"));

    var low_in: std.json.ObjectMap = .empty;
    try low_in.put(a, "score", .{ .float = 0.45 });
    const rep_low = try engine.runOptions(a, io, wf, .{ .inputs = low_in }, &diag);
    try testing.expect(rep_low.succeeded());
    try testing.expect(std.mem.startsWith(u8, rep_low.outputs[0].value, "LOW:"));

    // Score out of [0, 1] fails guard JSON schema validation cleanly.
    var bad_in: std.json.ObjectMap = .empty;
    try bad_in.put(a, "score", .{ .float = 1.5 });
    const rep_bad = try engine.runOptions(a, io, wf, .{ .inputs = bad_in }, &diag);
    try testing.expect(!rep_bad.succeeded());
    try testing.expectEqual(@as(usize, 1), rep_bad.failed);
    try testing.expect(std.mem.indexOf(u8, rep_bad.results[1].@"error", "schema violation at \"/score\"") != null);
}

test "chains portable chunk into rank candidates_from and template" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const chunk_exec = @import("executor/chunk.zig");
    const rank_exec = @import("executor/rank.zig");

    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "chunk", chunk_exec.executor },
            .{ "rank", rank_exec.executor },
            .{ "template", template_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 2, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: chunk-rank-template
        \\inputs:
        \\  query: { type: string, default: "token budget limits" }
        \\nodes:
        \\  - id: split
        \\    type: chunk
        \\    with:
        \\      strategy: markdown
        \\      max_chars: 120
        \\      text: |
        \\        # Graph Export
        \\        Exports Mermaid and Graphviz DOT diagrams from workflow DAGs.
        \\
        \\        # Token Budgets
        \\        Enforces cumulative token budget limits sans-I/O in Scheduler.
        \\
        \\        # Worker Pool
        \\        Dispatches external tasks over low-latency WebSocket frames.
        \\  - id: retrieve
        \\    type: rank
        \\    depends_on: [split]
        \\    with:
        \\      metric: bm25
        \\      query: "{{inputs.query}}"
        \\      candidates_from: split
        \\      top_k: 1
        \\      output_format: text
        \\  - id: answer
        \\    type: template
        \\    depends_on: [retrieve]
        \\    with:
        \\      template: "TOP: {{retrieve}}"
        \\outputs:
        \\  summary: answer
    , &diag);

    const rep = try engine.run(a, io, wf, &diag);
    try testing.expect(rep.succeeded());
    try testing.expect(std.mem.indexOf(u8, rep.outputs[0].value, "Token Budgets") != null);
}

test "combines parallel rank branches into aggregate flatten, stats, and numeric when routing" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const chunk_exec = @import("executor/chunk.zig");
    const rank_exec = @import("executor/rank.zig");
    const aggregate_exec = @import("executor/aggregate.zig");
    const coalesce_exec = @import("executor/coalesce.zig");

    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "chunk", chunk_exec.executor },
            .{ "rank", rank_exec.executor },
            .{ "aggregate", aggregate_exec.executor },
            .{ "coalesce", coalesce_exec.executor },
            .{ "template", template_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 4, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: hybrid-rank-aggregate
        \\inputs:
        \\  query: { type: string, default: "recursive JSON schema validation" }
        \\nodes:
        \\  - id: chunks
        \\    type: chunk
        \\    with:
        \\      strategy: markdown
        \\      max_chars: 120
        \\      text: |
        \\        # Guard Schema
        \\        Recursive JSON schema validation checks nested objects and bounds.
        \\
        \\        # Worker Transport
        \\        WebSocket frames stream submit and result envelopes.
        \\
        \\        # Numeric Routing
        \\        Finite thresholds gate downstream DAG branches cleanly.
        \\  - id: bm25_hits
        \\    type: rank
        \\    depends_on: [chunks]
        \\    with:
        \\      metric: bm25
        \\      query: "{{inputs.query}}"
        \\      candidates_from: chunks
        \\      top_k: 2
        \\  - id: jaccard_hits
        \\    type: rank
        \\    depends_on: [chunks]
        \\    with:
        \\      metric: jaccard
        \\      query: "{{inputs.query}}"
        \\      candidates_from: chunks
        \\      top_k: 2
        \\  - id: merged
        \\    type: aggregate
        \\    depends_on: [bm25_hits, jaccard_hits]
        \\    with:
        \\      op: flatten
        \\      sources: [bm25_hits, jaccard_hits]
        \\      dedupe_pointer: /id
        \\      limit: 3
        \\  - id: score_stats
        \\    type: aggregate
        \\    depends_on: [merged]
        \\    with:
        \\      op: stats
        \\      from: merged
        \\      value_pointer: /score
        \\  - id: confident
        \\    type: template
        \\    depends_on: [merged, score_stats]
        \\    when:
        \\      node: score_stats
        \\      pointer: /max
        \\      gte: 0.25
        \\    with:
        \\      template: "CONFIDENT:{{score_stats}}"
        \\  - id: fallback
        \\    type: template
        \\    depends_on: [score_stats]
        \\    when:
        \\      node: score_stats
        \\      pointer: /max
        \\      lt: 0.25
        \\    with:
        \\      template: "FALLBACK:{{score_stats}}"
        \\  - id: route
        \\    type: coalesce
        \\    depends_on: [confident, fallback]
        \\    join: any
        \\outputs:
        \\  decision: route
        \\  deduped_count:
        \\    node: score_stats
        \\    pointer: /count
    , &diag);

    const rep = try engine.run(a, io, wf, &diag);
    try testing.expect(rep.succeeded());
    try testing.expect(std.mem.startsWith(u8, rep.outputs[0].value, "CONFIDENT:"));

    // Unrelated query yields max score 0.0 < 0.25 -> routes to fallback branch.
    var miss_in: std.json.ObjectMap = .empty;
    try miss_in.put(a, "query", .{ .string = "quantum superconductivity" });
    const rep_miss = try engine.runOptions(a, io, wf, .{ .inputs = miss_in }, &diag);
    try testing.expect(rep_miss.succeeded());
    try testing.expect(std.mem.startsWith(u8, rep_miss.outputs[0].value, "FALLBACK:"));
}

test "Engine recovers via on_error fallback after retries exhaust without poisoning Cache" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const FlakyUpstream = struct {
        should_fail: std.atomic.Value(bool) = .init(true),
        calls: std.atomic.Value(u32) = .init(0),

        fn exec(self: *@This(), _: Allocator, _: Io, _: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            _ = self.calls.fetchAdd(1, .monotonic);
            if (self.should_fail.load(.monotonic)) {
                return .{ .failure = "upstream 502" };
            }
            return .{ .output = "{\"source\":\"live\"}" };
        }
    };

    var upstream: FlakyUpstream = .{};
    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "flaky_http", Fake(FlakyUpstream, FlakyUpstream.exec).executor(&upstream) },
            .{ "template", template_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 2, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: fallback-no-cache-poison
        \\nodes:
        \\  - id: fetch
        \\    type: flaky_http
        \\    cache: true
        \\    retry:
        \\      max_attempts: 2
        \\      backoff_ms: 1
        \\    on_error:
        \\      policy: fallback
        \\      fallback:
        \\        source: degraded
        \\  - id: render
        \\    type: template
        \\    depends_on: [fetch]
        \\    with:
        \\      template: "GOT:{{fetch}}"
        \\outputs:
        \\  summary: render
    , &diag);

    var cache_store: Cache = .init(testing.allocator);
    defer cache_store.deinit();
    var trace: Trace = .empty;

    // Run 1: upstream fails twice -> recovers via fallback, unlocks `render`, does NOT cache fallback!
    const rep1 = try engine.runOptions(a, io, wf, .{
        .cache = &cache_store,
        .trace = &trace,
    }, &diag);
    try testing.expect(rep1.succeeded());
    try testing.expectEqual(@as(usize, 1), rep1.fallbacks_used);
    try testing.expectEqual(@as(u32, 2), upstream.calls.load(.monotonic));
    try testing.expect(rep1.results[0].fallback_used);
    try testing.expectEqualStrings("upstream 502", rep1.results[0].@"error");
    try testing.expectEqualStrings("GOT:{\"source\":\"degraded\"}", rep1.outputs[0].value);
    try testing.expectEqual(@as(usize, 0), cache_store.count());

    const trace_json = try trace.toJson(a);
    try testing.expect(std.mem.indexOf(u8, trace_json, "\"status\":\"fallback\"") != null);
    try testing.expect(std.mem.indexOf(u8, trace_json, "\"fallback_used\":true") != null);
    try testing.expect(std.mem.indexOf(u8, trace_json, "\"fallbacks_used\":1") != null);

    // Run 2: upstream recovers -> executes live (since cache was not poisoned) and populates cache!
    upstream.should_fail.store(false, .monotonic);
    const rep2 = try engine.runOptions(a, io, wf, .{ .cache = &cache_store }, &diag);
    try testing.expect(rep2.succeeded());
    try testing.expectEqual(@as(usize, 0), rep2.fallbacks_used);
    try testing.expect(!rep2.results[0].fallback_used);
    try testing.expectEqualStrings("GOT:{\"source\":\"live\"}", rep2.outputs[0].value);
    try testing.expectEqual(@as(usize, 1), cache_store.count());
}

test "Engine enforces budget.max_duration_ms deadline and does not mask canceled tasks with on_error fallback" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const SlowExec = struct {
        fn exec(_: *@This(), _: Allocator, task_io: Io, _: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            try task_io.sleep(.fromMilliseconds(400), .awake);
            return .{ .output = "too-late" };
        }
    };

    var slow: SlowExec = .{};
    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "slow_op", Fake(SlowExec, SlowExec.exec).executor(&slow) },
            .{ "template", template_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 2, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: deadline-budget
        \\budget:
        \\  max_duration_ms: 25
        \\nodes:
        \\  - id: slow_step
        \\    type: slow_op
        \\    on_error:
        \\      policy: fallback
        \\      fallback: "should-not-mask-deadline"
        \\  - id: after_slow
        \\    type: template
        \\    depends_on: [slow_step]
        \\    with:
        \\      template: "{{slow_step}}"
    , &diag);

    const rep = try engine.run(a, io, wf, &diag);
    try testing.expect(!rep.succeeded());
    try testing.expect(rep.budget_exceeded != null);
    try testing.expect(std.mem.indexOf(u8, rep.budget_exceeded.?, "max_duration_ms budget exceeded") != null);
    try testing.expectEqual(@as(usize, 0), rep.fallbacks_used);
    try testing.expectEqual(Scheduler.Status.failed, rep.results[0].status);
    try testing.expect(!rep.results[0].fallback_used);
    try testing.expectEqual(Scheduler.Status.skipped, rep.results[1].status);
}

test "chains raw LLM prose through extract json, guard schema, and json pointer" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const extract_exec = @import("executor/extract.zig");
    const guard_exec = @import("executor/guard.zig");
    const json_exec = @import("executor/json.zig");

    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "template", template_exec.executor },
            .{ "extract", extract_exec.executor },
            .{ "guard", guard_exec.executor },
            .{ "json", json_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 4, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: prose-extract-guard-json
        \\nodes:
        \\  - id: raw_llm
        \\    type: template
        \\    with:
        \\      template: |
        \\        Sure! Here is the structured analysis (note {draft} placeholder):
        \\        ```json
        \\        {"verdict":"approve","confidence":0.94,"reasons":["clean-dag","zero-hop"]}
        \\        ```
        \\        Hope this helps!
        \\  - id: extracted
        \\    type: extract
        \\    depends_on: [raw_llm]
        \\    with:
        \\      from: raw_llm
        \\      mode: json
        \\  - id: validated
        \\    type: guard
        \\    depends_on: [extracted]
        \\    with:
        \\      from: extracted
        \\      schema:
        \\        type: object
        \\        required: [verdict, confidence, reasons]
        \\        additionalProperties: false
        \\        properties:
        \\          verdict:
        \\            type: string
        \\            enum: [approve, reject]
        \\          confidence:
        \\            type: number
        \\            minimum: 0.5
        \\          reasons:
        \\            type: array
        \\            minItems: 1
        \\            items:
        \\              type: string
        \\  - id: verdict
        \\    type: json
        \\    depends_on: [validated]
        \\    with:
        \\      from: validated
        \\      pointer: /verdict
        \\outputs:
        \\  verdict: verdict
    , &diag);

    _ = try engine.validate(a, wf, &diag);
    const rep = try engine.run(a, io, wf, &diag);
    try testing.expect(rep.succeeded());
    try testing.expectEqualStrings("approve", rep.results[3].output);
    try testing.expectEqualStrings("approve", rep.outputs[0].value);
}

test "chains chunk -> rank -> map filtering, citation projection, and markdown bullets" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const chunk_exec = @import("executor/chunk.zig");
    const rank_exec = @import("executor/rank.zig");
    const map_exec = @import("executor/map.zig");

    var execs = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{
            .{ "chunk", chunk_exec.executor },
            .{ "rank", rank_exec.executor },
            .{ "map", map_exec.executor },
        },
        testing.allocator,
    );
    defer execs.deinit(testing.allocator);

    var logger: Logger = .discard;
    const engine: Engine = .{ .executors = execs, .concurrency = 4, .logger = &logger };
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: chunk-rank-map
        \\inputs:
        \\  topic: { type: string, default: "WASM" }
        \\nodes:
        \\  - id: chunks
        \\    type: chunk
        \\    with:
        \\      strategy: markdown
        \\      max_chars: 180
        \\      text: |
        \\        # WASM Runtime
        \\        WebAssembly runs portable extract and map nodes zero-hop in memory.
        \\
        \\        # Network Retry
        \\        Exponential backoff retries transient HTTP status codes cleanly.
        \\
        \\        # WASM Sandbox
        \\        WebAssembly linear memory isolates untrusted workflow evaluation.
        \\  - id: ranked
        \\    type: rank
        \\    depends_on: [chunks]
        \\    with:
        \\      metric: bm25
        \\      query: "WebAssembly portable zero-hop memory"
        \\      candidates_from: chunks
        \\      text_pointer: /text
        \\      id_pointer: /id
        \\      top_k: 3
        \\  - id: projected
        \\    type: map
        \\    depends_on: [ranked]
        \\    with:
        \\      from: ranked
        \\      where:
        \\        pointer: /score
        \\        gt: 0.1
        \\      sort_by:
        \\        pointer: /score
        \\        order: desc
        \\      select:
        \\        id: /id
        \\        heading: /item/heading
        \\        score: /score
        \\  - id: bullets
        \\    type: map
        \\    depends_on: [projected]
        \\    with:
        \\      from: projected
        \\      template: "- [{{inputs.topic}} #{{index}}] {{item.id}} ({{item.heading}})"
        \\      join_separator: "\n"
        \\outputs:
        \\  citations: bullets
    , &diag);

    _ = try engine.validate(a, wf, &diag);
    const rep = try engine.run(a, io, wf, &diag);
    try testing.expect(rep.succeeded());
    try testing.expect(std.mem.indexOf(u8, rep.outputs[0].value, "[WASM #0] chunk-0 (WASM Runtime)") != null);
    try testing.expect(std.mem.indexOf(u8, rep.outputs[0].value, "WASM Sandbox") != null);
}
