//! Command dagobert validates and runs DAG workflows, or serves a low-latency
//! WebSocket task worker.

const std = @import("std");
const Engine = @import("Engine.zig");
const Executor = @import("Executor.zig");
const Logger = @import("Logger.zig");
const Scheduler = @import("Scheduler.zig");
const Worker = @import("Worker.zig");
const workflow = @import("workflow.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

/// Register new node types here.
const executors: std.StaticStringMap(Executor) = .initComptime(.{
    .{ "shell", @import("executor/shell.zig").executor },
    .{ "template", @import("executor/template.zig").executor },
    .{ "json", @import("executor/json.zig").executor },
    .{ "guard", @import("executor/guard.zig").executor },
    .{ "http", @import("executor/http.zig").executor },
    .{ "llm", @import("executor/llm.zig").executor },
});

const safe_worker_executors: std.StaticStringMap(Executor) = .initComptime(.{
    .{ "template", @import("executor/template.zig").executor },
    .{ "json", @import("executor/json.zig").executor },
    .{ "guard", @import("executor/guard.zig").executor },
    .{ "http", @import("executor/http.zig").executor },
    .{ "llm", @import("executor/llm.zig").executor },
});

const all_capabilities: []const []const u8 = &.{ "shell", "template", "json", "guard", "http", "llm" };
const safe_capabilities: []const []const u8 = &.{ "template", "json", "guard", "http", "llm" };

const usage =
    \\usage:
    \\  dagobert validate <workflow.yaml>
    \\  dagobert run [-concurrency N] [-resume <checkpoint.json>] [-checkpoint <checkpoint.json>] <workflow.yaml>
    \\  dagobert worker [-listen 127.0.0.1:7070] [-concurrency N] [-allow-shell]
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
    const args = Args.parse(argv[@min(1, argv.len)..]) orelse {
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

const Args = struct {
    command: enum { validate, run, worker },
    concurrency: usize = 4,
    path: []const u8 = "",
    resume_path: ?[]const u8 = null,
    checkpoint_path: ?[]const u8 = null,
    listen: []const u8 = "127.0.0.1:7070",
    allow_shell: bool = false,

    /// Returns null if the usage is invalid.
    fn parse(argv: []const []const u8) ?Args {
        if (argv.len == 0) return null;
        var args: Args = .{
            .command = std.meta.stringToEnum(@FieldType(Args, "command"), argv[0]) orelse return null,
        };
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

            const value = inline_value orelse value: {
                i += 1;
                break :value if (i < argv.len) argv[i] else return null;
            };

            if ((args.command == .run or args.command == .worker) and std.mem.eql(u8, name, "concurrency")) {
                args.concurrency = std.fmt.parseInt(usize, value, 10) catch return null;
                if (args.concurrency == 0) return null;
            } else if (args.command == .run and std.mem.eql(u8, name, "resume")) {
                if (value.len == 0) return null;
                args.resume_path = value;
            } else if (args.command == .run and std.mem.eql(u8, name, "checkpoint")) {
                if (value.len == 0) return null;
                args.checkpoint_path = value;
            } else if (args.command == .worker and std.mem.eql(u8, name, "listen")) {
                if (value.len == 0) return null;
                args.listen = value;
            } else {
                return null;
            }
        }

        if (args.command == .worker) {
            if (i != argv.len) return null;
            return args;
        }
        if (i + 1 != argv.len) return null;
        args.path = argv[i];
        return args;
    }
};

/// On `error.Reported`, `problem` is the message for the user.
fn cli(arena: Allocator, io: Io, args: Args, stdout: *Io.Writer, stderr: *Io.Writer, problem: *[]const u8) !void {
    var logger: Logger = .{ .writer = stderr };

    if (args.command == .worker) {
        const addr = Worker.parseListenAddress(arena, args.listen, problem) catch |err| switch (err) {
            error.InvalidAddress => return error.Reported,
            error.OutOfMemory => |e| return e,
        };
        const worker: Worker = .{
            .executors = if (args.allow_shell) executors else safe_worker_executors,
            .capabilities = if (args.allow_shell) all_capabilities else safe_capabilities,
            .concurrency = args.concurrency,
            .logger = &logger,
        };
        logger.log(io, .INFO, "worker listening", .{
            .listen = args.listen,
            .concurrency = args.concurrency,
        });
        return serveWorkerUntilSignal(worker, io, addr);
    }

    const source = Io.Dir.cwd().readFileAlloc(io, args.path, arena, .unlimited) catch |err| {
        problem.* = try std.fmt.allocPrint(arena, "cannot read {s}: {t}", .{ args.path, err });
        return error.Reported;
    };
    const wf = workflow.parse(arena, source, problem) catch |err| switch (err) {
        error.InvalidWorkflow => {
            problem.* = try std.fmt.allocPrint(arena, "{s}: {s}", .{ args.path, problem.* });
            return error.Reported;
        },
        error.OutOfMemory => |e| return e,
    };
    const engine: Engine = .{ .executors = executors, .concurrency = args.concurrency, .logger = &logger };

    switch (args.command) {
        .validate => {
            _ = engine.validate(arena, wf, problem) catch |err| return reported(err);
            try stdout.print("{s}: valid ({d} nodes)\n", .{ wf.name, wf.nodes.len });
            try stdout.flush();
        },
        .run => {
            var run_opts: Engine.RunOptions = .{};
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

            const report = runUntilSignal(engine, arena, io, wf, run_opts, problem) catch |err| return reported(err);
            if (args.checkpoint_path) |cpath| {
                var succeeded: std.ArrayList(Engine.Result) = .empty;
                for (report.results) |res| {
                    if (res.status == .succeeded) try succeeded.append(arena, res);
                }
                const cp_json = try Scheduler.formatCheckpoint(arena, succeeded.items);
                Io.Dir.cwd().writeFile(io, .{ .sub_path = cpath, .data = cp_json }) catch |err| {
                    problem.* = try std.fmt.allocPrint(arena, "cannot write checkpoint {s}: {t}", .{ cpath, err });
                    return error.Reported;
                };
            }

            try std.json.Stringify.value(report.results, .{ .whitespace = .indent_2 }, stdout);
            try stdout.writeByte('\n');
            try stdout.flush();
            if (!report.succeeded()) {
                problem.* = try std.fmt.allocPrint(arena, "workflow \"{s}\" {s}: {d} failed, {d} skipped", .{
                    wf.name,
                    if (report.canceled) "was canceled" else "did not complete",
                    report.failed,
                    report.skipped,
                });
                return error.Reported;
            }
        },
        .worker => unreachable,
    }
}

fn reported(err: anytype) (@TypeOf(err) || error{Reported}) {
    return if (err == error.InvalidWorkflow or err == error.InvalidCheckpoint) error.Reported else err;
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
    _ = @import("Logger.zig");
    _ = @import("Scheduler.zig");
    _ = @import("Engine.zig");
    _ = @import("protocol.zig");
    _ = @import("ws.zig");
    _ = @import("Worker.zig");
    _ = @import("wasm.zig");
    _ = @import("http_transport.zig");
    _ = @import("executor/shell.zig");
    _ = @import("executor/template.zig");
    _ = @import("executor/json.zig");
    _ = @import("executor/guard.zig");
    _ = @import("executor/http.zig");
    _ = @import("executor/llm.zig");
}

test "parses arguments" {
    const run = Args.parse(&.{ "run", "-concurrency", "2", "-checkpoint", "cp.json", "-resume=prev.json", "w.yaml" }).?;
    try std.testing.expectEqual(2, run.concurrency);
    try std.testing.expectEqualStrings("w.yaml", run.path);
    try std.testing.expectEqualStrings("cp.json", run.checkpoint_path.?);
    try std.testing.expectEqualStrings("prev.json", run.resume_path.?);
    try std.testing.expectEqual(3, Args.parse(&.{ "run", "--concurrency=3", "w.yaml" }).?.concurrency);
    try std.testing.expectEqualStrings("-w", Args.parse(&.{ "validate", "--", "-w" }).?.path);

    const wrk = Args.parse(&.{ "worker", "-listen", "127.0.0.1:8080", "-concurrency=8", "--allow-shell" }).?;
    try std.testing.expectEqual(.worker, wrk.command);
    try std.testing.expectEqualStrings("127.0.0.1:8080", wrk.listen);
    try std.testing.expectEqual(8, wrk.concurrency);
    try std.testing.expect(wrk.allow_shell);

    for ([_][]const []const u8{
        &.{},                                    &.{"nope"},
        &.{"run"},                               &.{ "run", "a", "b" },
        &.{ "run", "-concurrency", "0", "a" },   &.{ "run", "-concurrency", "a" },
        &.{ "validate", "-concurrency=1", "a" }, &.{ "run", "-x", "a" },
        &.{ "worker", "extra.yaml" },            &.{ "run", "--allow-shell", "w.yaml" },
    }) |argv| try std.testing.expectEqual(null, Args.parse(argv));
}
