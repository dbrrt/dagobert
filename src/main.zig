//! Command dagobert validates and runs DAG workflows.

const std = @import("std");
const Engine = @import("Engine.zig");
const Executor = @import("Executor.zig");
const Logger = @import("Logger.zig");
const workflow = @import("workflow.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

/// Register new node types here.
const executors: std.StaticStringMap(Executor) = .initComptime(.{
    .{ "shell", @import("executor/shell.zig").executor },
});

const usage =
    \\usage:
    \\  dagobert validate <workflow.yaml>
    \\  dagobert run [-concurrency N] <workflow.yaml>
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
    command: enum { validate, run },
    concurrency: usize = 4,
    path: []const u8,

    /// Returns null if the usage is invalid.
    fn parse(argv: []const []const u8) ?Args {
        if (argv.len == 0) return null;
        var args: Args = .{ .command = std.meta.stringToEnum(@FieldType(Args, "command"), argv[0]) orelse return null, .path = "" };
        var i: usize = 1;
        while (i < argv.len and argv[i].len > 1 and argv[i][0] == '-') : (i += 1) {
            if (std.mem.eql(u8, argv[i], "--")) {
                i += 1;
                break;
            }
            const flag = argv[i][if (std.mem.startsWith(u8, argv[i], "--")) 2 else 1..];
            const name, const inline_value = std.mem.cutScalar(u8, flag, '=') orelse .{ flag, null };
            if (args.command != .run or !std.mem.eql(u8, name, "concurrency")) return null;
            const value = inline_value orelse value: {
                i += 1;
                break :value if (i < argv.len) argv[i] else return null;
            };
            args.concurrency = std.fmt.parseInt(usize, value, 10) catch return null;
            if (args.concurrency == 0) return null;
        }
        if (i + 1 != argv.len) return null;
        args.path = argv[i];
        return args;
    }
};

/// On `error.Reported`, `problem` is the message for the user.
fn cli(arena: Allocator, io: Io, args: Args, stdout: *Io.Writer, stderr: *Io.Writer, problem: *[]const u8) !void {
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
    var logger: Logger = .{ .writer = stderr };
    const engine: Engine = .{ .executors = executors, .concurrency = args.concurrency, .logger = &logger };

    switch (args.command) {
        .validate => {
            _ = engine.validate(arena, wf, problem) catch |err| return reported(err);
            try stdout.print("{s}: valid ({d} nodes)\n", .{ wf.name, wf.nodes.len });
            try stdout.flush();
        },
        .run => {
            const report = runUntilSignal(engine, arena, io, wf, problem) catch |err| return reported(err);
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
    }
}

fn reported(err: anytype) (@TypeOf(err) || error{Reported}) {
    return if (err == error.InvalidWorkflow) error.Reported else err;
}

/// Runs the workflow, canceling it on SIGINT or SIGTERM.
fn runUntilSignal(engine: Engine, arena: Allocator, io: Io, wf: workflow.Workflow, problem: *[]const u8) !Engine.Report {
    const Event = union(enum) { run: Engine.Error!Engine.Report, signal: void };
    var buffer: [2]Event = undefined;
    var select: Io.Select(Event) = .init(io, &buffer);
    defer select.cancelDiscard();

    try signals.install();
    try select.concurrent(.signal, signals.wait, .{io});
    try select.concurrent(.run, Engine.run, .{ engine, arena, io, wf, problem });
    var event: ?Event = try select.await();
    while (event) |e| : (event = select.cancel()) switch (e) {
        .run => |result| return result,
        .signal => {},
    };
    unreachable; // The run always finishes.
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
    _ = @import("Engine.zig");
    _ = @import("executor/shell.zig");
}

test "parses arguments" {
    const run = Args.parse(&.{ "run", "-concurrency", "2", "w.yaml" }).?;
    try std.testing.expectEqual(2, run.concurrency);
    try std.testing.expectEqualStrings("w.yaml", run.path);
    try std.testing.expectEqual(3, Args.parse(&.{ "run", "--concurrency=3", "w.yaml" }).?.concurrency);
    try std.testing.expectEqualStrings("-w", Args.parse(&.{ "validate", "--", "-w" }).?.path);
    for ([_][]const []const u8{
        &.{},                                    &.{"nope"},
        &.{"run"},                               &.{ "run", "a", "b" },
        &.{ "run", "-concurrency", "0", "a" },   &.{ "run", "-concurrency", "a" },
        &.{ "validate", "-concurrency=1", "a" }, &.{ "run", "-x", "a" },
    }) |argv| try std.testing.expectEqual(null, Args.parse(argv));
}
