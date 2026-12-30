//! Runs workflow nodes as local shell commands on Unix systems.
//!
//! `with.command` runs through sh. Upstream outputs arrive on stdin as a JSON
//! object keyed by node ID; they are never interpolated into the command, so
//! an upstream output cannot inject shell code.

const std = @import("std");
const Executor = @import("../Executor.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const executor: Executor = .{ .vtable = &.{ .validate = validate, .execute = execute } };

/// How long to keep reading output after sh exits. Detached processes can hold
/// the pipes open forever.
const drain_timeout: Io.Duration = .fromSeconds(1);

fn validate(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        if (!std.mem.eql(u8, key, "command")) return try std.fmt.allocPrint(arena, "shell: unknown option \"{s}\"", .{key});
    }
    if (with.get("command")) |command| {
        if (command == .string and std.mem.trim(u8, command.string, &std.ascii.whitespace).len > 0) return null;
    }
    return "shell: \"command\" must be a non-empty string";
}

fn execute(_: ?*const anyopaque, arena: Allocator, io: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    const script = request.with.get("command").?.string; // Checked by validate.
    const stdin = try inputsToJson(arena, request.inputs);

    var child = std.process.spawn(io, .{
        .argv = &.{ "sh", "-c", script },
        .stdin = .pipe,
        .stdout = .pipe,
        .stderr = .pipe,
        // A separate process group, so that canceling also kills the processes
        // the script started, not just sh.
        .pgid = 0,
    }) catch |err| switch (err) {
        error.Canceled, error.OutOfMemory => |e| return e,
        else => |e| return .{ .failure = try std.fmt.allocPrint(arena, "cannot start sh: {t}", .{e}) },
    };
    const pid = child.id.?;
    // Waiting for the child closes the pipes it still owns, but they may hold
    // unread output, so take them over.
    const pipes: Pipes = .{ .stdin = child.stdin.?, .stdout = child.stdout.?, .stderr = child.stderr.? };
    child.stdin = null;
    child.stdout = null;
    child.stderr = null;
    defer pipes.stdout.close(io);
    defer pipes.stderr.close(io);

    var exited: Io.Event = .unset;
    var drained: Io.Event = .unset;
    var output: Output = .{ .arena = arena };

    var tasks: Io.Group = .init;
    var wait_task = io.concurrent(waitFor, .{ io, &child, &exited }) catch |err| {
        killGroup(pid);
        pipes.stdin.close(io);
        child.kill(io);
        return startFailure(err);
    };
    // From here on, the wait task reaps the child.
    var stdin_owned = true;
    defer if (stdin_owned) pipes.stdin.close(io);
    defer tasks.cancel(io);
    const start_error: ?Io.ConcurrentError = start: {
        tasks.concurrent(io, readOutput, .{ io, pipes, &output, &drained }) catch |err| break :start err;
        tasks.concurrent(io, writeInput, .{ io, pipes.stdin, stdin }) catch |err| break :start err;
        stdin_owned = false;
        break :start null;
    };
    if (start_error) |err| {
        killGroup(pid);
        _ = wait_task.await(io) catch {};
        return startFailure(err);
    }

    var canceled = false;
    exited.wait(io) catch |err| switch (err) {
        error.Canceled => {
            canceled = true;
            killGroup(pid);
        },
    };
    const term = wait_task.await(io);
    const timed_out = if (drained.waitTimeout(io, .{ .duration = .{ .raw = drain_timeout, .clock = .awake } })) |_|
        false
    else |err| switch (err) {
        error.Timeout => true,
        error.Canceled => timed_out: {
            canceled = true;
            killGroup(pid);
            break :timed_out true;
        },
    };
    // Stops whatever is still blocked on a pipe, so `output` is no longer shared.
    tasks.cancel(io);

    if (output.err) |err| if (err == error.OutOfMemory) return error.OutOfMemory;
    const stdout = std.mem.trimEnd(u8, output.stdout, "\n");
    if (canceled) return .{ .output = stdout, .failure = "canceled" };

    const status: []const u8 = switch (term catch |err| return .{
        .output = stdout,
        .failure = try std.fmt.allocPrint(arena, "cannot wait for sh: {t}", .{err}),
    }) {
        .exited => |code| if (code != 0)
            try std.fmt.allocPrint(arena, "exit status {d}", .{code})
        else if (timed_out)
            "a background process kept the output open after the command exited"
        else if (output.err) |err|
            try std.fmt.allocPrint(arena, "cannot read output: {t}", .{err})
        else
            return .{ .output = stdout },
        .signal, .stopped => |signal| try std.fmt.allocPrint(arena, "killed by signal {d}", .{@intFromEnum(signal)}),
        .unknown => |code| try std.fmt.allocPrint(arena, "unknown wait status {d}", .{code}),
    };
    const message = std.mem.trim(u8, output.stderr, &std.ascii.whitespace);
    return .{
        .output = stdout,
        .failure = if (message.len > 0) try std.fmt.allocPrint(arena, "{s}: {s}", .{ status, message }) else status,
    };
}

const Pipes = struct { stdin: Io.File, stdout: Io.File, stderr: Io.File };

const Output = struct {
    arena: Allocator,
    stdout: []const u8 = "",
    stderr: []const u8 = "",
    err: ?Io.File.MultiReader.UnendingError = null,
};

fn startFailure(err: Io.ConcurrentError) Executor.Outcome {
    return switch (err) {
        error.ConcurrencyUnavailable => .{ .failure = "cannot start another task" },
    };
}

fn inputsToJson(arena: Allocator, inputs: []const Executor.Input) Allocator.Error![]const u8 {
    var object: std.json.ObjectMap = .empty;
    for (inputs) |input| try object.put(arena, input.node, .{ .string = input.output });
    return std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = object }, .{});
}

/// Ignores cancelation: the child must always be reaped, and `execute` kills
/// it when canceled.
fn waitFor(io: Io, child: *std.process.Child, exited: *Io.Event) std.process.Child.WaitError!std.process.Child.Term {
    _ = io.swapCancelProtection(.blocked);
    defer exited.set(io);
    return child.wait(io);
}

fn writeInput(io: Io, stdin: Io.File, bytes: []const u8) Io.Cancelable!void {
    defer stdin.close(io);
    // Commands are free to ignore their input, so a broken pipe is fine.
    stdin.writeStreamingAll(io, bytes) catch {};
}

fn readOutput(io: Io, pipes: Pipes, output: *Output, drained: *Io.Event) void {
    defer drained.set(io);
    const gpa = std.heap.smp_allocator;
    var buffer: Io.File.MultiReader.Buffer(2) = undefined;
    var reader: Io.File.MultiReader = undefined;
    reader.init(gpa, io, buffer.toStreams(), &.{ pipes.stdout, pipes.stderr });
    defer reader.deinit();

    while (reader.fill(64, .none)) |_| {} else |err| switch (err) {
        error.EndOfStream => reader.checkAnyError() catch |e| {
            output.err = e;
        },
        error.Timeout => unreachable,
        else => |e| output.err = e,
    }
    // Also keep what was read before a failure or cancelation.
    output.stdout = output.arena.dupe(u8, reader.reader(0).buffered()) catch |err| return setError(output, err);
    output.stderr = output.arena.dupe(u8, reader.reader(1).buffered()) catch |err| return setError(output, err);
}

fn setError(output: *Output, err: Allocator.Error) void {
    output.err = err;
}

fn killGroup(pid: std.posix.pid_t) void {
    std.posix.kill(-pid, .KILL) catch {}; // Already gone.
}

const testing = std.testing;

fn testWith(arena: Allocator, command: []const u8) !std.json.ObjectMap {
    var with: std.json.ObjectMap = .empty;
    try with.put(arena, "command", .{ .string = command });
    return with;
}

fn testExecute(arena: Allocator, command: []const u8, inputs: []const Executor.Input) !Executor.Outcome {
    return executor.execute(arena, testing.io, .{
        .node_id = "test",
        .with = try testWith(arena, command),
        .inputs = inputs,
    });
}

test "passes inputs on stdin" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const outcome = try testExecute(arena.allocator(), "cat", &.{.{ .node = "a", .output = "$(echo injected)" }});
    try testing.expectEqual(null, outcome.failure);
    try testing.expectEqualStrings(
        \\{"a":"$(echo injected)"}
    , outcome.output);
}

test "handles more data than a pipe holds" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const big = try arena.allocator().alloc(u8, 1 << 20);
    @memset(big, 'x');
    const inputs = [_]Executor.Input{.{ .node = "a", .output = big }};
    const echoed = try testExecute(arena.allocator(), "cat; cat /dev/null >&2", &inputs);
    try testing.expectEqual(null, echoed.failure);
    try testing.expectEqual(big.len + "{\"a\":\"\"}".len, echoed.output.len);
    // Not reading stdin is not an error.
    const ignored = try testExecute(arena.allocator(), "true", &inputs);
    try testing.expectEqual(null, ignored.failure);
}

test "reports the exit status and stderr" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const outcome = try testExecute(arena.allocator(), "echo partial; echo broken >&2; exit 3", &.{});
    try testing.expectEqualStrings("exit status 3: broken", outcome.failure.?);
    try testing.expectEqualStrings("partial", outcome.output);
    const killed = try testExecute(arena.allocator(), "kill -9 $$", &.{});
    try testing.expectEqualStrings("killed by signal 9", killed.failure.?);
}

test "does not wait forever for detached processes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const start: Io.Timestamp = .now(testing.io, .awake);
    const outcome = try testExecute(arena.allocator(), "echo hi; sleep 5 &", &.{});
    try testing.expect(start.untilNow(testing.io, .awake).toMilliseconds() < 4000);
    try testing.expect(std.mem.indexOf(u8, outcome.failure.?, "background process") != null);
    try testing.expectEqualStrings("hi", outcome.output);
}

test "cancelation kills child processes" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const command = try std.fmt.allocPrint(
        arena.allocator(),
        "cd '.zig-cache/tmp/{s}' && echo started && touch started && (sleep 1; touch survived) & wait",
        .{tmp.sub_path},
    );
    var future = try io.concurrent(testExecute, .{ arena.allocator(), command, &.{} });
    while (true) {
        if (tmp.dir.access(io, "started", .{})) |_| break else |_| {}
        try io.sleep(.fromMilliseconds(5), .awake);
    }
    const outcome = try future.cancel(io);
    try testing.expectEqualStrings("canceled", outcome.failure.?);
    try testing.expectEqualStrings("started", outcome.output);
    try io.sleep(.fromMilliseconds(1500), .awake);
    try testing.expectError(error.FileNotFound, tmp.dir.access(io, "survived", .{}));
}

test "validates its options" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var with: std.json.ObjectMap = .empty;
    try testing.expect(try executor.validate(a, with) != null);
    try with.put(a, "command", .{ .string = " " });
    try testing.expect(try executor.validate(a, with) != null);
    try with.put(a, "command", .{ .integer = 1 });
    try testing.expect(try executor.validate(a, with) != null);
    try with.put(a, "command", .{ .string = "true" });
    try testing.expectEqual(null, try executor.validate(a, with));
    try with.put(a, "cmd", .{ .string = "x" });
    try testing.expectEqualStrings("shell: unknown option \"cmd\"", (try executor.validate(a, with)).?);
}
