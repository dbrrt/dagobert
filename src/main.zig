//! Command dagobert validates and runs DAG workflows, or serves a low-latency
//! WebSocket task worker.

const std = @import("std");
const Cache = @import("Cache.zig");
const Engine = @import("Engine.zig");
const eval_runner = @import("eval_runner.zig");
const Executor = @import("Executor.zig");
const graph_export = @import("graph_export.zig");
const http_transport = @import("http_transport.zig");
const Logger = @import("Logger.zig");
const plan_export = @import("plan_export.zig");
const Scheduler = @import("Scheduler.zig");
const Trace = @import("Trace.zig");
const Worker = @import("Worker.zig");
const WorkerClient = @import("WorkerClient.zig");
const workflow = @import("workflow.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

/// Register new node types here.
const executors: std.StaticStringMap(Executor) = .initComptime(.{
    .{ "shell", @import("executor/shell.zig").executor },
    .{ "template", @import("executor/template.zig").executor },
    .{ "json", @import("executor/json.zig").executor },
    .{ "guard", @import("executor/guard.zig").executor },
    .{ "coalesce", @import("executor/coalesce.zig").executor },
    .{ "rank", @import("executor/rank.zig").executor },
    .{ "switch", @import("executor/switch.zig").executor },
    .{ "chunk", @import("executor/chunk.zig").executor },
    .{ "aggregate", @import("executor/aggregate.zig").executor },
    .{ "extract", @import("executor/extract.zig").executor },
    .{ "map", @import("executor/map.zig").executor },
    .{ "http", @import("executor/http.zig").executor },
    .{ "embed", @import("executor/embed.zig").executor },
    .{ "llm", @import("executor/llm.zig").executor },
});

const safe_worker_executors: std.StaticStringMap(Executor) = .initComptime(.{
    .{ "template", @import("executor/template.zig").executor },
    .{ "json", @import("executor/json.zig").executor },
    .{ "guard", @import("executor/guard.zig").executor },
    .{ "coalesce", @import("executor/coalesce.zig").executor },
    .{ "rank", @import("executor/rank.zig").executor },
    .{ "switch", @import("executor/switch.zig").executor },
    .{ "chunk", @import("executor/chunk.zig").executor },
    .{ "aggregate", @import("executor/aggregate.zig").executor },
    .{ "extract", @import("executor/extract.zig").executor },
    .{ "map", @import("executor/map.zig").executor },
    .{ "http", @import("executor/http.zig").executor },
    .{ "embed", @import("executor/embed.zig").executor },
    .{ "llm", @import("executor/llm.zig").executor },
});

const all_capabilities: []const []const u8 = &.{ "shell", "template", "json", "guard", "coalesce", "rank", "switch", "chunk", "aggregate", "extract", "map", "http", "embed", "llm" };
const safe_capabilities: []const []const u8 = &.{ "template", "json", "guard", "coalesce", "rank", "switch", "chunk", "aggregate", "extract", "map", "http", "embed", "llm" };

const usage =
    \\usage:
    \\  dagobert validate [-input k=v] [-inputs-json JSON] [-worker ws://host:port] [-worker-auth-env VAR] <workflow.yaml>
    \\  dagobert run [-concurrency N] [-input k=v] [-inputs-json JSON] [-resume <cp.json>] [-checkpoint <cp.json>] [-cache <cache.json>] [-outputs <outputs.json>] [-outputs-only] [-trace <trace.json>] [-worker ws://host:port] [-worker-auth-env VAR] <workflow.yaml>
    \\  dagobert graph [-format mermaid|dot|json] [-worker ws://host:port] [-worker-auth-env VAR] <workflow.yaml>
    \\  dagobert plan [-format text|json] [-input k=v] [-inputs-json JSON] [-resume <cp.json>] [-cache <cache.json>] [-worker ws://host:port] [-worker-auth-env VAR] <workflow.yaml>
    \\  dagobert eval [-format text|json] [-workflow <workflow.yaml>] [-filter substr] [-concurrency N] [-worker ws://host:port] [-worker-auth-env VAR] <suite.yaml>
    \\  dagobert worker [-listen 127.0.0.1:7070] [-concurrency N] [-allow-shell] [-auth-env VAR] [-allow-origin ORIGIN]
    \\
;

/// Results go to stdout and logs to stderr, so output stays pipeable.
pub fn main(init: std.process.Init) !u8 {
    const io = init.io;
    const arena = init.arena.allocator();
    var stdout_buffer: [4096]u8 = undefined;
    var stdout = Io.File.stdout().writerStreaming(io, &stdout_buffer);
    var stderr_buffer: [1024]u8 = undefined;
    var stderr = Io.File.stderr().writerStreaming(io, &stderr_buffer);

    const argv = try init.minimal.args.toSlice(arena);
    const args = Args.parse(arena, argv[@min(1, argv.len)..]) orelse {
        try stderr.interface.writeAll(usage);
        try stderr.interface.flush();
        return 2;
    };

    var problem: []const u8 = "";
    cli(arena, io, args, &stdout.interface, &stderr.interface, &problem) catch |err| {
        if (err != error.Reported) problem = @errorName(err);
        try stderr.interface.print("error: {s}\n", .{problem});
        try stderr.interface.flush();
        return 1;
    };
    return 0;
}

const CliInput = struct {
    key: []const u8,
    value: []const u8,
};

const Args = struct {
    command: enum { validate, run, graph, plan, eval, worker },
    concurrency: usize = 4,
    path: []const u8 = "",
    workflow_path: ?[]const u8 = null,
    resume_path: ?[]const u8 = null,
    checkpoint_path: ?[]const u8 = null,
    cache_path: ?[]const u8 = null,
    outputs_path: ?[]const u8 = null,
    outputs_only: bool = false,
    trace_path: ?[]const u8 = null,
    graph_format: graph_export.Format = .mermaid,
    plan_format: plan_export.Format = .text,
    eval_format: eval_runner.Format = .text,
    eval_filter: ?[]const u8 = null,
    listen: []const u8 = "127.0.0.1:7070",
    allow_shell: bool = false,
    auth_env: ?[]const u8 = null,
    allow_origins: []const []const u8 = &.{},
    workers: []const []const u8 = &.{},
    worker_auth_env: ?[]const u8 = null,
    cli_inputs: []const CliInput = &.{},
    inputs_json: ?[]const u8 = null,

    /// Returns null if the usage is invalid.
    fn parse(arena: Allocator, argv: []const []const u8) ?Args {
        if (argv.len == 0) return null;
        var args: Args = .{
            .command = std.meta.stringToEnum(@FieldType(Args, "command"), argv[0]) orelse return null,
        };
        var origins_list: std.ArrayList([]const u8) = .empty;
        var workers_list: std.ArrayList([]const u8) = .empty;
        var inputs_list: std.ArrayList(CliInput) = .empty;

        var i: usize = 1;
        while (i < argv.len and argv[i].len > 1 and argv[i][0] == '-') : (i += 1) {
            if (std.mem.eql(u8, argv[i], "--")) {
                i += 1;
                break;
            }
            const flag = argv[i][if (std.mem.startsWith(u8, argv[i], "--")) 2 else 1..];
            const name, const inline_value = std.mem.cutScalar(u8, flag, '=') orelse .{ flag, null };

            if (args.command == .worker and std.mem.eql(u8, name, "allow-shell")) {
                if (inline_value != null) return null;
                args.allow_shell = true;
                continue;
            }
            if (args.command == .run and std.mem.eql(u8, name, "outputs-only")) {
                if (inline_value != null) return null;
                args.outputs_only = true;
                continue;
            }

            const value = inline_value orelse value: {
                i += 1;
                break :value if (i < argv.len) argv[i] else return null;
            };

            if ((args.command == .run or args.command == .worker or args.command == .eval) and std.mem.eql(u8, name, "concurrency")) {
                args.concurrency = std.fmt.parseInt(usize, value, 10) catch return null;
                if (args.concurrency == 0) return null;
            } else if (args.command == .eval and std.mem.eql(u8, name, "workflow")) {
                if (value.len == 0) return null;
                args.workflow_path = value;
            } else if (args.command == .eval and std.mem.eql(u8, name, "filter")) {
                if (value.len == 0) return null;
                args.eval_filter = value;
            } else if ((args.command == .run or args.command == .plan) and std.mem.eql(u8, name, "resume")) {
                if (value.len == 0) return null;
                args.resume_path = value;
            } else if (args.command == .run and std.mem.eql(u8, name, "checkpoint")) {
                if (value.len == 0) return null;
                args.checkpoint_path = value;
            } else if ((args.command == .run or args.command == .plan) and std.mem.eql(u8, name, "cache")) {
                if (value.len == 0) return null;
                args.cache_path = value;
            } else if (args.command == .run and std.mem.eql(u8, name, "outputs")) {
                if (value.len == 0) return null;
                args.outputs_path = value;
            } else if (args.command == .run and std.mem.eql(u8, name, "trace")) {
                if (value.len == 0) return null;
                args.trace_path = value;
            } else if (args.command == .graph and std.mem.eql(u8, name, "format")) {
                args.graph_format = graph_export.parseFormat(value) orelse return null;
            } else if (args.command == .plan and std.mem.eql(u8, name, "format")) {
                args.plan_format = plan_export.parseFormat(value) orelse return null;
            } else if (args.command == .eval and std.mem.eql(u8, name, "format")) {
                args.eval_format = eval_runner.parseFormat(value) orelse return null;
            } else if (args.command == .worker and std.mem.eql(u8, name, "listen")) {
                if (value.len == 0) return null;
                args.listen = value;
            } else if (args.command == .worker and std.mem.eql(u8, name, "auth-env")) {
                if (value.len == 0) return null;
                args.auth_env = value;
            } else if (args.command == .worker and std.mem.eql(u8, name, "allow-origin")) {
                if (value.len == 0) return null;
                origins_list.append(arena, value) catch return null;
            } else if ((args.command == .run or args.command == .validate or args.command == .graph or args.command == .plan or args.command == .eval) and std.mem.eql(u8, name, "worker")) {
                if (value.len == 0) return null;
                workers_list.append(arena, value) catch return null;
            } else if ((args.command == .run or args.command == .validate or args.command == .graph or args.command == .plan or args.command == .eval) and std.mem.eql(u8, name, "worker-auth-env")) {
                if (value.len == 0) return null;
                args.worker_auth_env = value;
            } else if ((args.command == .run or args.command == .validate or args.command == .plan) and std.mem.eql(u8, name, "input")) {
                const k, const v = std.mem.cutScalar(u8, value, '=') orelse return null;
                if (k.len == 0) return null;
                inputs_list.append(arena, .{ .key = k, .value = v }) catch return null;
            } else if ((args.command == .run or args.command == .validate or args.command == .plan) and std.mem.eql(u8, name, "inputs-json")) {
                if (value.len == 0) return null;
                args.inputs_json = value;
            } else {
                return null;
            }
        }

        args.allow_origins = origins_list.items;
        args.workers = workers_list.items;
        args.cli_inputs = inputs_list.items;

        if (args.command == .worker) {
            if (i != argv.len) return null;
            return args;
        }
        if (i + 1 != argv.len) return null;
        args.path = argv[i];
        return args;
    }
};

fn resolveEnvToken(arena: Allocator, var_name: ?[]const u8, problem: *[]const u8) error{ Reported, OutOfMemory }!?[]const u8 {
    const name = var_name orelse return null;
    const val = http_transport.system.getenv(name) orelse {
        problem.* = try std.fmt.allocPrint(arena, "environment variable \"{s}\" is not set", .{name});
        return error.Reported;
    };
    if (val.len == 0) {
        problem.* = try std.fmt.allocPrint(arena, "environment variable \"{s}\" must not be empty", .{name});
        return error.Reported;
    }
    return val;
}

fn writeFileAtomic(
    arena: Allocator,
    io: Io,
    dst_path: []const u8,
    data: []const u8,
    label: []const u8,
    problem: *[]const u8,
) error{ Reported, OutOfMemory }!void {
    const tmp_path = try std.fmt.allocPrint(arena, "{s}.tmp", .{dst_path});

    Io.Dir.cwd().writeFile(io, .{ .sub_path = tmp_path, .data = data }) catch |err| {
        problem.* = try std.fmt.allocPrint(arena, "cannot write {s} {s}: {t}", .{ label, tmp_path, err });
        return error.Reported;
    };

    const tmp_z = try arena.dupeZ(u8, tmp_path);
    const dst_z = try arena.dupeZ(u8, dst_path);
    if (std.c.rename(tmp_z.ptr, dst_z.ptr) != 0) {
        problem.* = try std.fmt.allocPrint(arena, "cannot atomically rename {s} {s} -> {s}", .{ label, tmp_path, dst_path });
        return error.Reported;
    }
}

fn writeCheckpointAtomic(
    arena: Allocator,
    io: Io,
    cpath: []const u8,
    results: []const Engine.Result,
    problem: *[]const u8,
) error{ Reported, OutOfMemory }!void {
    var succeeded: std.ArrayList(Engine.Result) = .empty;
    for (results) |res| {
        if (res.status == .succeeded) try succeeded.append(arena, res);
    }
    const cp_json = try Scheduler.formatCheckpoint(arena, succeeded.items);
    try writeFileAtomic(arena, io, cpath, cp_json, "checkpoint", problem);
}

/// On `error.Reported`, `problem` is the message for the user.
fn cli(arena: Allocator, io: Io, args: Args, stdout: *Io.Writer, stderr: *Io.Writer, problem: *[]const u8) !void {
    var logger: Logger = .{ .writer = stderr };

    if (args.command == .worker) {
        const token = try resolveEnvToken(arena, args.auth_env, problem);
        const addr = Worker.parseListenAddress(arena, args.listen, problem) catch |err| switch (err) {
            error.InvalidAddress => return error.Reported,
            error.OutOfMemory => |e| return e,
        };
        const worker: Worker = .{
            .executors = if (args.allow_shell) executors else safe_worker_executors,
            .capabilities = if (args.allow_shell) all_capabilities else safe_capabilities,
            .concurrency = args.concurrency,
            .logger = &logger,
            .expected_token = token,
            .allowed_origins = args.allow_origins,
        };
        logger.log(io, .INFO, "worker listening", .{
            .listen = args.listen,
            .concurrency = args.concurrency,
            .auth = token != null,
        });
        return serveWorkerUntilSignal(worker, io, addr);
    }

    var maybe_suite: ?eval_runner.Suite = null;
    const wf_path: []const u8 = if (args.command == .eval) blk: {
        const suite_source = Io.Dir.cwd().readFileAlloc(io, args.path, arena, .unlimited) catch |err| {
            problem.* = try std.fmt.allocPrint(arena, "cannot read {s}: {t}", .{ args.path, err });
            return error.Reported;
        };
        const parsed_suite = eval_runner.parseSuite(arena, suite_source, problem) catch |err| switch (err) {
            error.InvalidSuite => {
                problem.* = try std.fmt.allocPrint(arena, "{s}: {s}", .{ args.path, problem.* });
                return error.Reported;
            },
            error.OutOfMemory => |e| return e,
        };
        maybe_suite = parsed_suite;
        if (args.workflow_path) |wp| break :blk wp;
        if (parsed_suite.workflow) |sw| break :blk try resolveSuiteWorkflowPath(arena, args.path, sw);
        problem.* = try std.fmt.allocPrint(
            arena,
            "{s}: eval suite has no \"workflow\" path (set \"workflow:\" in suite YAML or pass -workflow <workflow.yaml>)",
            .{args.path},
        );
        return error.Reported;
    } else args.path;

    const source = Io.Dir.cwd().readFileAlloc(io, wf_path, arena, .unlimited) catch |err| {
        problem.* = try std.fmt.allocPrint(arena, "cannot read {s}: {t}", .{ wf_path, err });
        return error.Reported;
    };
    const wf = workflow.parse(arena, source, problem) catch |err| switch (err) {
        error.InvalidWorkflow => {
            problem.* = try std.fmt.allocPrint(arena, "{s}: {s}", .{ wf_path, problem.* });
            return error.Reported;
        },
        error.OutOfMemory => |e| return e,
    };

    var worker_pool: WorkerClient = .init(std.heap.smp_allocator);
    defer worker_pool.deinit(io);

    const active_executors: std.StaticStringMap(Executor) = if (args.workers.len == 0)
        executors
    else blk: {
        const worker_token = try resolveEnvToken(arena, args.worker_auth_env, problem);
        for (args.workers) |url| {
            worker_pool.connectUrl(arena, io, url, .{ .bearer_token = worker_token }, problem) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.Canceled => return error.Canceled,
                else => return error.Reported,
            };
        }

        const KV = struct { []const u8, Executor };
        var kvs: std.ArrayList(KV) = .empty;
        for (all_capabilities) |builtin_cap| {
            const local_exec = executors.get(builtin_cap).?;
            if (worker_pool.hasCapability(builtin_cap)) {
                try kvs.append(arena, .{ builtin_cap, try worker_pool.executorFor(arena, builtin_cap, local_exec) });
            } else {
                try kvs.append(arena, .{ builtin_cap, local_exec });
            }
        }
        const remote_caps = try worker_pool.capabilities(arena);
        for (remote_caps) |rcap| {
            if (executors.get(rcap) == null) {
                try kvs.append(arena, .{ rcap, try worker_pool.executorFor(arena, rcap, null) });
            }
        }
        break :blk try std.StaticStringMap(Executor).init(kvs.items, arena);
    };

    const engine: Engine = .{ .executors = active_executors, .concurrency = args.concurrency, .logger = &logger };

    var provided_inputs: std.json.ObjectMap = .empty;
    if (args.inputs_json) |raw_json| {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, raw_json, .{}) catch {
            problem.* = "-inputs-json must be valid JSON";
            return error.Reported;
        };
        if (parsed != .object) {
            problem.* = "-inputs-json must be a JSON object";
            return error.Reported;
        }
        for (parsed.object.keys()) |k| {
            try provided_inputs.put(arena, k, parsed.object.get(k).?);
        }
    }
    for (args.cli_inputs) |pair| {
        workflow.parseCliInput(arena, wf.inputs, pair.key, pair.value, &provided_inputs, problem) catch |err| return reported(err);
    }

    switch (args.command) {
        .validate => {
            _ = engine.validate(arena, wf, problem) catch |err| return reported(err);
            if (args.inputs_json != null or args.cli_inputs.len > 0) {
                _ = workflow.resolveInputsJson(arena, wf.inputs, provided_inputs, problem) catch |err| return reported(err);
            }
            try stdout.print("{s}: valid ({d} nodes)\n", .{ wf.name, wf.nodes.len });
            try stdout.flush();
        },
        .graph => {
            const graph = engine.validate(arena, wf, problem) catch |err| return reported(err);
            const rendered = try graph_export.render(arena, wf, graph, args.graph_format);
            try stdout.writeAll(rendered);
            if (rendered.len == 0 or rendered[rendered.len - 1] != '\n') {
                try stdout.writeByte('\n');
            }
            try stdout.flush();
        },
        .plan => {
            const graph = engine.validate(arena, wf, problem) catch |err| return reported(err);
            const wf_inputs = workflow.resolveInputsJson(arena, wf.inputs, provided_inputs, problem) catch |err| return reported(err);

            var cache_store: ?Cache = null;
            defer if (cache_store) |*cs| cs.deinit();
            if (args.cache_path) |cache_file| {
                const maybe_bytes: ?[]const u8 = Io.Dir.cwd().readFileAlloc(io, cache_file, arena, .unlimited) catch |err| switch (err) {
                    error.FileNotFound => null,
                    else => {
                        problem.* = try std.fmt.allocPrint(arena, "cannot read cache {s}: {t}", .{ cache_file, err });
                        return error.Reported;
                    },
                };
                if (maybe_bytes) |cache_bytes| {
                    cache_store = Cache.parseJson(std.heap.smp_allocator, arena, cache_bytes, problem) catch |err| switch (err) {
                        error.InvalidCache => {
                            problem.* = try std.fmt.allocPrint(arena, "{s}: {s}", .{ cache_file, problem.* });
                            return error.Reported;
                        },
                        error.OutOfMemory => |e| return e,
                    };
                }
            }

            var resume_results: []const Engine.Result = &.{};
            if (args.resume_path) |rpath| {
                const cp_bytes = Io.Dir.cwd().readFileAlloc(io, rpath, arena, .unlimited) catch |err| {
                    problem.* = try std.fmt.allocPrint(arena, "cannot read checkpoint {s}: {t}", .{ rpath, err });
                    return error.Reported;
                };
                resume_results = Scheduler.parseCheckpoint(arena, cp_bytes, problem) catch |err| switch (err) {
                    error.InvalidCheckpoint => {
                        problem.* = try std.fmt.allocPrint(arena, "{s}: {s}", .{ rpath, problem.* });
                        return error.Reported;
                    },
                    error.OutOfMemory => |e| return e,
                };
            }

            const rendered = plan_export.render(
                arena,
                wf,
                graph,
                .{
                    .workflow_inputs = wf_inputs,
                    .resume_from = resume_results,
                    .cache = if (cache_store) |*cs| cs else null,
                },
                args.plan_format,
                problem,
            ) catch |err| return reported(err);

            try stdout.writeAll(rendered);
            if (rendered.len == 0 or rendered[rendered.len - 1] != '\n') {
                try stdout.writeByte('\n');
            }
            try stdout.flush();
        },
        .run => {
            var run_opts: Engine.RunOptions = .{ .inputs = provided_inputs };
            var trace: Trace = .empty;
            if (args.trace_path != null) {
                run_opts.trace = &trace;
            }
            var cache_store: ?Cache = null;
            defer if (cache_store) |*cs| cs.deinit();
            if (args.cache_path) |cache_file| {
                const maybe_bytes: ?[]const u8 = Io.Dir.cwd().readFileAlloc(io, cache_file, arena, .unlimited) catch |err| switch (err) {
                    error.FileNotFound => null,
                    else => {
                        problem.* = try std.fmt.allocPrint(arena, "cannot read cache {s}: {t}", .{ cache_file, err });
                        return error.Reported;
                    },
                };
                if (maybe_bytes) |cache_bytes| {
                    cache_store = Cache.parseJson(std.heap.smp_allocator, arena, cache_bytes, problem) catch |err| switch (err) {
                        error.InvalidCache => {
                            problem.* = try std.fmt.allocPrint(arena, "{s}: {s}", .{ cache_file, problem.* });
                            return error.Reported;
                        },
                        error.OutOfMemory => |e| return e,
                    };
                } else {
                    cache_store = Cache.init(std.heap.smp_allocator);
                }
                run_opts.cache = &cache_store.?;
            }
            if (args.resume_path) |rpath| {
                const cp_bytes = Io.Dir.cwd().readFileAlloc(io, rpath, arena, .unlimited) catch |err| {
                    problem.* = try std.fmt.allocPrint(arena, "cannot read checkpoint {s}: {t}", .{ rpath, err });
                    return error.Reported;
                };
                run_opts.resume_from = Scheduler.parseCheckpoint(arena, cp_bytes, problem) catch |err| switch (err) {
                    error.InvalidCheckpoint => {
                        problem.* = try std.fmt.allocPrint(arena, "{s}: {s}", .{ rpath, problem.* });
                        return error.Reported;
                    },
                    error.OutOfMemory => |e| return e,
                };
            }

            const CheckpointCtx = struct {
                io: Io,
                path: []const u8,
                logger: *Logger,

                fn onCheckpoint(ptr: ?*anyopaque, results: []const Engine.Result) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr.?));
                    var cp_arena: std.heap.ArenaAllocator = .init(std.heap.smp_allocator);
                    defer cp_arena.deinit();
                    var diag: []const u8 = "";
                    writeCheckpointAtomic(cp_arena.allocator(), self.io, self.path, results, &diag) catch {
                        self.logger.log(self.io, .WARN, "incremental checkpoint failed", .{
                            .path = self.path,
                            .@"error" = diag,
                        });
                    };
                }
            };
            var cp_ctx: CheckpointCtx = .{
                .io = io,
                .path = args.checkpoint_path orelse "",
                .logger = &logger,
            };
            if (args.checkpoint_path != null) {
                run_opts.on_checkpoint = .{ .ptr = &cp_ctx, .writeFn = CheckpointCtx.onCheckpoint };
            }

            const report = runUntilSignal(engine, arena, io, wf, run_opts, problem) catch |err| return reported(err);
            if (args.checkpoint_path) |cpath| {
                try writeCheckpointAtomic(arena, io, cpath, report.results, problem);
            }
            if (args.cache_path) |cache_file| {
                const cache_json = try cache_store.?.formatJson(arena);
                try writeFileAtomic(arena, io, cache_file, cache_json, "cache", problem);
            }
            if (args.outputs_path) |opath| {
                const out_json = try Scheduler.formatOutputsJson(arena, report.outputs);
                try writeFileAtomic(arena, io, opath, out_json, "outputs", problem);
            }
            if (args.trace_path) |tpath| {
                const trace_json = try trace.toJson(arena);
                try writeFileAtomic(arena, io, tpath, trace_json, "trace", problem);
            }

            if (args.outputs_only) {
                const out_json = try Scheduler.formatOutputsJson(arena, report.outputs);
                try stdout.writeAll(out_json);
                try stdout.writeByte('\n');
            } else {
                try std.json.Stringify.value(report.results, .{ .whitespace = .indent_2 }, stdout);
                try stdout.writeByte('\n');
            }
            try stdout.flush();
            if (!report.succeeded()) {
                if (report.budget_exceeded) |reason| {
                    problem.* = try std.fmt.allocPrint(arena, "workflow \"{s}\" exceeded token budget: {s} ({d} failed, {d} skipped)", .{
                        wf.name,
                        reason,
                        report.failed,
                        report.skipped,
                    });
                } else {
                    problem.* = try std.fmt.allocPrint(arena, "workflow \"{s}\" {s}: {d} failed, {d} skipped", .{
                        wf.name,
                        if (report.canceled) "was canceled" else "did not complete",
                        report.failed,
                        report.skipped,
                    });
                }
                return error.Reported;
            }
        },
        .eval => {
            const report = evalUntilSignal(arena, io, engine, wf, maybe_suite.?, .{ .filter = args.eval_filter }, problem) catch |err| return reported(err);
            const rendered = try eval_runner.render(arena, report, args.eval_format);
            try stdout.writeAll(rendered);
            if (rendered.len == 0 or rendered[rendered.len - 1] != '\n') {
                try stdout.writeByte('\n');
            }
            try stdout.flush();
            if (!report.passed) {
                problem.* = try std.fmt.allocPrint(
                    arena,
                    "eval suite \"{s}\" failed: {d}/{d} cases failed",
                    .{ report.suite, report.failed_cases, report.total_cases },
                );
                return error.Reported;
            }
        },
        .worker => unreachable,
    }
}

fn resolveSuiteWorkflowPath(arena: Allocator, suite_path: []const u8, wf_rel: []const u8) Allocator.Error![]const u8 {
    if (wf_rel.len > 0 and (wf_rel[0] == '/' or wf_rel[0] == '\\')) return wf_rel;
    if (wf_rel.len >= 3 and std.ascii.isAlphabetic(wf_rel[0]) and wf_rel[1] == ':' and (wf_rel[2] == '/' or wf_rel[2] == '\\')) {
        return wf_rel;
    }
    const sep_idx = std.mem.lastIndexOfAny(u8, suite_path, "/\\") orelse return wf_rel;
    if (sep_idx == 0) return std.fmt.allocPrint(arena, "{c}{s}", .{ suite_path[0], wf_rel });
    return std.fmt.allocPrint(arena, "{s}{c}{s}", .{ suite_path[0..sep_idx], suite_path[sep_idx], wf_rel });
}

fn reported(err: anytype) (@TypeOf(err) || error{Reported}) {
    return if (err == error.InvalidWorkflow or err == error.InvalidCheckpoint or err == error.InvalidSuite) error.Reported else err;
}

fn evalUntilSignal(
    arena: Allocator,
    io: Io,
    engine: Engine,
    wf: workflow.Workflow,
    suite: eval_runner.Suite,
    options: eval_runner.Options,
    problem: *[]const u8,
) !eval_runner.SuiteReport {
    const Event = union(enum) { eval: eval_runner.Error!eval_runner.SuiteReport, signal: void };
    var buffer: [2]Event = undefined;
    var select: Io.Select(Event) = .init(io, &buffer);
    defer select.cancelDiscard();

    try signals.install();
    try select.concurrent(.signal, signals.wait, .{io});
    try select.concurrent(.eval, eval_runner.runNativeOptions, .{ arena, io, engine, wf, suite, options, problem });
    var event: ?Event = try select.await();
    while (event) |e| : (event = select.cancel()) switch (e) {
        .eval => |result| return result,
        .signal => {},
    };
    unreachable;
}

/// Runs the workflow, canceling it on SIGINT or SIGTERM.
fn runUntilSignal(
    engine: Engine,
    arena: Allocator,
    io: Io,
    wf: workflow.Workflow,
    options: Engine.RunOptions,
    problem: *[]const u8,
) !Engine.Report {
    const Event = union(enum) { run: Engine.Error!Engine.Report, signal: void };
    var buffer: [2]Event = undefined;
    var select: Io.Select(Event) = .init(io, &buffer);
    defer select.cancelDiscard();

    try signals.install();
    try select.concurrent(.signal, signals.wait, .{io});
    try select.concurrent(.run, Engine.runOptions, .{ engine, arena, io, wf, options, problem });
    var event: ?Event = try select.await();
    while (event) |e| : (event = select.cancel()) switch (e) {
        .run => |result| return result,
        .signal => {},
    };
    unreachable; // The run always finishes.
}

fn serveWorkerUntilSignal(worker: Worker, io: Io, addr: Io.net.IpAddress) !void {
    const Event = union(enum) { serve: anyerror!void, signal: void };
    var buffer: [2]Event = undefined;
    var select: Io.Select(Event) = .init(io, &buffer);
    defer select.cancelDiscard();

    try signals.install();
    try select.concurrent(.signal, signals.wait, .{io});
    try select.concurrent(.serve, Worker.listenAndServe, .{ worker, io, addr });
    var event: ?Event = try select.await();
    while (event) |e| : (event = select.cancel()) switch (e) {
        .serve => |res| {
            res catch |err| if (err != error.Canceled) return err;
            return;
        },
        .signal => {},
    };
}

/// Turns signals into something a task can wait for: the handler may only make
/// async-signal-safe calls, so it writes to a pipe.
const signals = struct {
    var pipe: [2]std.c.fd_t = undefined;

    fn install() !void {
        if (std.c.pipe(&pipe) != 0) return error.CannotCreatePipe;
        // Node processes must not inherit the pipe.
        for (pipe) |fd| _ = std.c.fcntl(fd, std.c.F.SETFD, @as(c_int, std.c.FD_CLOEXEC));
        const action: std.posix.Sigaction = .{
            .handler = .{ .handler = handle },
            .mask = std.posix.sigemptyset(),
            .flags = std.posix.SA.RESTART,
        };
        std.posix.sigaction(.INT, &action, null);
        std.posix.sigaction(.TERM, &action, null);
    }

    fn handle(_: std.posix.SIG) callconv(.c) void {
        const errno = std.c._errno().*;
        _ = std.c.write(pipe[1], "x", 1);
        std.c._errno().* = errno;
    }

    fn wait(io: Io) void {
        const reader: Io.File = .{ .handle = pipe[0], .flags = .{ .nonblocking = false } };
        var byte: [1]u8 = undefined;
        _ = reader.readStreaming(io, &.{&byte}) catch {};
    }
};

test {
    _ = @import("dag.zig");
    _ = @import("yaml.zig");
    _ = @import("workflow.zig");
    _ = @import("Cache.zig");
    _ = @import("Logger.zig");
    _ = @import("Scheduler.zig");
    _ = @import("Engine.zig");
    _ = @import("Trace.zig");
    _ = @import("graph_export.zig");
    _ = @import("plan_export.zig");
    _ = @import("eval_runner.zig");
    _ = @import("protocol.zig");
    _ = @import("ws.zig");
    _ = @import("Worker.zig");
    _ = @import("WorkerClient.zig");
    _ = @import("wasm.zig");
    _ = @import("http_transport.zig");
    _ = @import("executor/shell.zig");
    _ = @import("executor/template.zig");
    _ = @import("executor/json.zig");
    _ = @import("executor/guard.zig");
    _ = @import("executor/coalesce.zig");
    _ = @import("executor/rank.zig");
    _ = @import("executor/switch.zig");
    _ = @import("executor/chunk.zig");
    _ = @import("executor/aggregate.zig");
    _ = @import("executor/extract.zig");
    _ = @import("executor/map.zig");
    _ = @import("executor/http.zig");
    _ = @import("executor/embed.zig");
    _ = @import("executor/llm.zig");
}

test "parses arguments" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const run = Args.parse(a, &.{
        "run",
        "-concurrency",
        "2",
        "-checkpoint",
        "cp.json",
        "-resume=prev.json",
        "-cache",
        "cache.json",
        "-outputs=out.json",
        "--outputs-only",
        "-trace",
        "trace.json",
        "-worker",
        "ws://127.0.0.1:7070",
        "--worker=ws://127.0.0.1:7071",
        "-worker-auth-env",
        "DAGOBERT_WORKER_TOKEN",
        "-input",
        "topic=zig=fast",
        "--input=limit=5",
        "-inputs-json",
        "{\"env\":\"prod\"}",
        "w.yaml",
    }).?;
    try std.testing.expectEqual(2, run.concurrency);
    try std.testing.expectEqualStrings("w.yaml", run.path);
    try std.testing.expectEqualStrings("cp.json", run.checkpoint_path.?);
    try std.testing.expectEqualStrings("prev.json", run.resume_path.?);
    try std.testing.expectEqualStrings("cache.json", run.cache_path.?);
    try std.testing.expectEqualStrings("out.json", run.outputs_path.?);
    try std.testing.expect(run.outputs_only);
    try std.testing.expectEqualStrings("trace.json", run.trace_path.?);
    try std.testing.expectEqual(2, run.workers.len);
    try std.testing.expectEqualStrings("ws://127.0.0.1:7070", run.workers[0]);
    try std.testing.expectEqualStrings("ws://127.0.0.1:7071", run.workers[1]);
    try std.testing.expectEqualStrings("DAGOBERT_WORKER_TOKEN", run.worker_auth_env.?);
    try std.testing.expectEqual(2, run.cli_inputs.len);
    try std.testing.expectEqualStrings("topic", run.cli_inputs[0].key);
    try std.testing.expectEqualStrings("zig=fast", run.cli_inputs[0].value);
    try std.testing.expectEqualStrings("limit", run.cli_inputs[1].key);
    try std.testing.expectEqualStrings("5", run.cli_inputs[1].value);
    try std.testing.expectEqualStrings("{\"env\":\"prod\"}", run.inputs_json.?);
    try std.testing.expectEqual(3, Args.parse(a, &.{ "run", "--concurrency=3", "w.yaml" }).?.concurrency);
    try std.testing.expectEqualStrings("-w", Args.parse(a, &.{ "validate", "--", "-w" }).?.path);

    const g_default = Args.parse(a, &.{ "graph", "w.yaml" }).?;
    try std.testing.expectEqual(.graph, g_default.command);
    try std.testing.expectEqual(.mermaid, g_default.graph_format);
    try std.testing.expectEqualStrings("w.yaml", g_default.path);

    const g_dot = Args.parse(a, &.{ "graph", "-format", "dot", "-worker=ws://127.0.0.1:7070", "w.yaml" }).?;
    try std.testing.expectEqual(.dot, g_dot.graph_format);
    try std.testing.expectEqual(1, g_dot.workers.len);

    const g_json = Args.parse(a, &.{ "graph", "--format=json", "w.yaml" }).?;
    try std.testing.expectEqual(.json, g_json.graph_format);

    const p_default = Args.parse(a, &.{ "plan", "w.yaml" }).?;
    try std.testing.expectEqual(.plan, p_default.command);
    try std.testing.expectEqual(.text, p_default.plan_format);
    try std.testing.expectEqualStrings("w.yaml", p_default.path);

    const p_full = Args.parse(a, &.{
        "plan",
        "-format",
        "json",
        "-input",
        "mode=lexical",
        "-inputs-json",
        "{\"k\":3}",
        "-resume",
        "cp.json",
        "-cache=cache.json",
        "-worker",
        "ws://127.0.0.1:7070",
        "w.yaml",
    }).?;
    try std.testing.expectEqual(.plan, p_full.command);
    try std.testing.expectEqual(.json, p_full.plan_format);
    try std.testing.expectEqualStrings("cp.json", p_full.resume_path.?);
    try std.testing.expectEqualStrings("cache.json", p_full.cache_path.?);
    try std.testing.expectEqual(1, p_full.cli_inputs.len);
    try std.testing.expectEqual(1, p_full.workers.len);

    const wrk = Args.parse(a, &.{
        "worker",
        "-listen",
        "127.0.0.1:8080",
        "-concurrency=8",
        "--allow-shell",
        "-auth-env=DAGOBERT_WORKER_TOKEN",
        "-allow-origin",
        "http://localhost:8080",
        "--allow-origin=http://127.0.0.1:8080",
    }).?;
    try std.testing.expectEqual(.worker, wrk.command);
    try std.testing.expectEqualStrings("127.0.0.1:8080", wrk.listen);
    try std.testing.expectEqual(8, wrk.concurrency);
    try std.testing.expect(wrk.allow_shell);
    try std.testing.expectEqualStrings("DAGOBERT_WORKER_TOKEN", wrk.auth_env.?);
    try std.testing.expectEqual(2, wrk.allow_origins.len);
    try std.testing.expectEqualStrings("http://localhost:8080", wrk.allow_origins[0]);

    const ev_default = Args.parse(a, &.{ "eval", "suite.eval.yaml" }).?;
    try std.testing.expectEqual(.eval, ev_default.command);
    try std.testing.expectEqual(.text, ev_default.eval_format);
    try std.testing.expectEqual(@as(?[]const u8, null), ev_default.workflow_path);
    try std.testing.expectEqual(@as(?[]const u8, null), ev_default.eval_filter);
    try std.testing.expectEqualStrings("suite.eval.yaml", ev_default.path);

    const ev_full = Args.parse(a, &.{
        "eval",
        "-format",
        "json",
        "-workflow",
        "examples/hybrid.yaml",
        "-filter",
        "tier=pro",
        "--concurrency=2",
        "-worker",
        "ws://127.0.0.1:7070",
        "-worker-auth-env=DAGOBERT_WORKER_TOKEN",
        "examples/hybrid.eval.yaml",
    }).?;
    try std.testing.expectEqual(.eval, ev_full.command);
    try std.testing.expectEqual(.json, ev_full.eval_format);
    try std.testing.expectEqualStrings("examples/hybrid.yaml", ev_full.workflow_path.?);
    try std.testing.expectEqualStrings("tier=pro", ev_full.eval_filter.?);
    try std.testing.expectEqual(2, ev_full.concurrency);
    try std.testing.expectEqual(1, ev_full.workers.len);
    try std.testing.expectEqualStrings("DAGOBERT_WORKER_TOKEN", ev_full.worker_auth_env.?);
    try std.testing.expectEqualStrings("examples/hybrid.eval.yaml", ev_full.path);

    try std.testing.expectEqualStrings("w.yaml", try resolveSuiteWorkflowPath(a, "suite.eval.yaml", "w.yaml"));
    try std.testing.expectEqualStrings("examples/w.yaml", try resolveSuiteWorkflowPath(a, "examples/suite.eval.yaml", "w.yaml"));
    try std.testing.expectEqualStrings("/abs/w.yaml", try resolveSuiteWorkflowPath(a, "examples/suite.eval.yaml", "/abs/w.yaml"));
    try std.testing.expectEqualStrings("/w.yaml", try resolveSuiteWorkflowPath(a, "/suite.eval.yaml", "w.yaml"));

    for ([_][]const []const u8{
        &.{},                                        &.{"nope"},
        &.{"run"},                                   &.{ "run", "a", "b" },
        &.{ "run", "-concurrency", "0", "a" },       &.{ "run", "-concurrency", "a" },
        &.{ "validate", "-concurrency=1", "a" },     &.{ "run", "-x", "a" },
        &.{ "worker", "extra.yaml" },                &.{ "run", "--allow-shell", "w.yaml" },
        &.{ "worker", "-auth-env=", "x" },           &.{ "run", "-auth-env", "TOK", "w.yaml" },
        &.{ "run", "-input", "no_eq", "w.yaml" },    &.{ "run", "-input", "=val", "w.yaml" },
        &.{ "run", "-trace=", "w.yaml" },            &.{ "validate", "-trace", "t.json", "w.yaml" },
        &.{ "run", "-cache=", "w.yaml" },            &.{ "validate", "-cache", "c.json", "w.yaml" },
        &.{ "run", "-outputs=", "w.yaml" },          &.{ "run", "--outputs-only=1", "w.yaml" },
        &.{ "validate", "-outputs-only", "w.yaml" }, &.{ "graph", "-format", "xml", "w.yaml" },
        &.{ "run", "-format", "dot", "w.yaml" },     &.{ "plan", "-format", "mermaid", "w.yaml" },
        &.{ "plan", "-checkpoint", "c", "w.yaml" },  &.{ "plan", "-outputs-only", "w.yaml" },
        &.{"eval"},                                  &.{ "eval", "-format", "mermaid", "s.yaml" },
        &.{ "eval", "-workflow=", "s.yaml" },        &.{ "run", "-workflow", "w.yaml", "s.yaml" },
        &.{ "eval", "-filter=", "s.yaml" },          &.{ "run", "-filter", "sub", "w.yaml" },
        &.{ "eval", "-concurrency", "0", "s.yaml" }, &.{ "eval", "-input", "k=v", "s.yaml" },
    }) |argv| try std.testing.expectEqual(null, Args.parse(a, argv));
}
