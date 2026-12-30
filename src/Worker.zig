//! Low-latency multiplexed worker server over RFC 6455 WebSockets.
//!
//! A single persistent WebSocket connection can run up to `concurrency` tasks
//! in parallel, stream `chunk` deltas live as nodes produce output, and cancel
//! individual in-flight tasks on `cancel` frames without disturbing siblings.

const std = @import("std");
const Executor = @import("Executor.zig");
const Logger = @import("Logger.zig");
const protocol = @import("protocol.zig");
const Scheduler = @import("Scheduler.zig");
const ws = @import("ws.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const Worker = @This();

executors: std.StaticStringMap(Executor),
capabilities: []const []const u8,
concurrency: usize = 4,
logger: *Logger,
max_message_bytes: usize = ws.default_max_message_bytes,

/// Listens for WebSocket worker connections on `host:port` (e.g. `127.0.0.1:7070`)
/// until canceled.
pub fn listenAndServe(
    w: Worker,
    io: Io,
    address: Io.net.IpAddress,
) !void {
    var server = try address.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);

    var conns: Io.Group = .init;
    defer conns.cancel(io);

    while (true) {
        const stream = try server.accept(io);
        conns.concurrent(io, handleStream, .{ w, io, stream }) catch {
            stream.close(io);
        };
    }
}

/// Parses `"host:port"` (IPv4 or `[ipv6]:port`; `"localhost"` maps to `127.0.0.1`).
pub fn parseListenAddress(arena: Allocator, spec: []const u8, diag: *[]const u8) error{ InvalidAddress, OutOfMemory }!Io.net.IpAddress {
    const colon = std.mem.lastIndexOfScalar(u8, spec, ':') orelse {
        diag.* = try std.fmt.allocPrint(arena, "invalid listen address \"{s}\": expected host:port", .{spec});
        return error.InvalidAddress;
    };
    var host = spec[0..colon];
    if (host.len >= 2 and host[0] == '[' and host[host.len - 1] == ']') {
        host = host[1 .. host.len - 1];
    }
    if (host.len == 0 or std.mem.eql(u8, host, "localhost")) host = "127.0.0.1";

    const port = std.fmt.parseInt(u16, spec[colon + 1 ..], 10) catch {
        diag.* = try std.fmt.allocPrint(arena, "invalid port in \"{s}\"", .{spec});
        return error.InvalidAddress;
    };
    return Io.net.IpAddress.parse(host, port) catch {
        diag.* = try std.fmt.allocPrint(arena, "invalid IP address \"{s}\"", .{host});
        return error.InvalidAddress;
    };
}

fn handleStream(w: Worker, io: Io, stream: Io.net.Stream) void {
    defer stream.close(io);
    var rbuf: [8192]u8 = undefined;
    var wbuf: [8192]u8 = undefined;
    var reader = stream.reader(io, &rbuf);
    var writer = stream.writer(io, &wbuf);

    ws.acceptHandshake(&reader.interface, &writer.interface) catch return;
    w.serveWebSocket(io, &reader.interface, &writer.interface);
}

const Outbox = struct {
    mutex: Io.Mutex = .init,
    writer: *Io.Writer,

    fn send(o: *Outbox, io: Io, opcode: ws.Opcode, payload: []const u8) void {
        const prot = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(prot);
        o.mutex.lockUncancelable(io);
        defer o.mutex.unlock(io);
        ws.writeFrame(o.writer, opcode, payload, null) catch {};
    }

    fn sendMessage(o: *Outbox, io: Io, arena: Allocator, msg: protocol.ServerMessage) void {
        const encoded = protocol.encodeServer(arena, msg) catch return;
        o.send(io, .text, encoded);
    }
};

const ActiveSlot = struct {
    aborted: Io.Event = .unset,
};

const ActiveRegistry = struct {
    mutex: Io.Mutex = .init,
    slots: std.StringHashMapUnmanaged(*ActiveSlot) = .empty,

    fn insert(r: *ActiveRegistry, io: Io, gpa: Allocator, id: []const u8, slot: *ActiveSlot) !bool {
        const prot = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(prot);
        r.mutex.lockUncancelable(io);
        defer r.mutex.unlock(io);
        const entry = try r.slots.getOrPut(gpa, id);
        if (entry.found_existing) return false;
        entry.key_ptr.* = try gpa.dupe(u8, id);
        entry.value_ptr.* = slot;
        return true;
    }

    fn triggerCancel(r: *ActiveRegistry, io: Io, id: []const u8) bool {
        const prot = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(prot);
        r.mutex.lockUncancelable(io);
        defer r.mutex.unlock(io);
        if (r.slots.get(id)) |slot| {
            slot.aborted.set(io);
            return true;
        }
        return false;
    }

    fn remove(r: *ActiveRegistry, io: Io, gpa: Allocator, id: []const u8) void {
        const prot = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(prot);
        r.mutex.lockUncancelable(io);
        defer r.mutex.unlock(io);
        if (r.slots.fetchRemove(id)) |kv| {
            gpa.free(kv.key);
        }
    }

    fn deinit(r: *ActiveRegistry, gpa: Allocator) void {
        var it = r.slots.keyIterator();
        while (it.next()) |k| gpa.free(k.*);
        r.slots.deinit(gpa);
    }
};

/// Serves an already-upgraded WebSocket stream until EOF, close frame, or cancelation.
pub fn serveWebSocket(w: Worker, io: Io, reader: *Io.Reader, writer: *Io.Writer) void {
    std.debug.assert(w.concurrency > 0);
    const gpa = std.heap.smp_allocator;

    var outbox: Outbox = .{ .writer = writer };
    var registry: ActiveRegistry = .{};
    defer registry.deinit(gpa);

    const permit_buf = gpa.alloc(u8, w.concurrency) catch return;
    defer gpa.free(permit_buf);
    var permits: Io.Queue(u8) = .init(permit_buf);
    for (0..w.concurrency) |_| permits.putOneUncancelable(io, 0) catch unreachable;

    // Advertise capabilities immediately upon WebSocket open.
    {
        var hello_arena: std.heap.ArenaAllocator = .init(gpa);
        defer hello_arena.deinit();
        outbox.sendMessage(io, hello_arena.allocator(), .{ .ready = .{
            .capabilities = w.capabilities,
            .concurrency = w.concurrency,
        } });
    }

    var tasks: Io.Group = .init;
    defer tasks.cancel(io);

    while (true) {
        var msg_arena: std.heap.ArenaAllocator = .init(gpa);
        const frame = ws.readMessage(msg_arena.allocator(), reader, w.max_message_bytes) catch {
            msg_arena.deinit();
            break;
        };

        switch (frame) {
            .close => |payload| {
                outbox.send(io, .close, payload);
                msg_arena.deinit();
                break;
            },
            .ping => |payload| {
                outbox.send(io, .pong, payload);
                msg_arena.deinit();
            },
            .pong => msg_arena.deinit(),
            .text, .binary => |bytes| {
                var diag: []const u8 = "";
                const client_msg = protocol.decodeClient(msg_arena.allocator(), bytes, &diag) catch {
                    outbox.sendMessage(io, msg_arena.allocator(), .{ .err = .{ .message = diag } });
                    msg_arena.deinit();
                    continue;
                };
                switch (client_msg) {
                    .hello => {
                        outbox.sendMessage(io, msg_arena.allocator(), .{ .ready = .{
                            .capabilities = w.capabilities,
                            .concurrency = w.concurrency,
                        } });
                        msg_arena.deinit();
                    },
                    .ping => |p| {
                        outbox.sendMessage(io, msg_arena.allocator(), .{ .pong = .{ .ts = p.ts } });
                        msg_arena.deinit();
                    },
                    .cancel => |c| {
                        _ = registry.triggerCancel(io, c.id);
                        msg_arena.deinit();
                    },
                    .submit => |sub| {
                        w.dispatchSubmit(io, gpa, &tasks, &permits, &registry, &outbox, msg_arena, sub);
                    },
                }
            },
        }
    }
}

fn dispatchSubmit(
    w: Worker,
    io: Io,
    gpa: Allocator,
    tasks: *Io.Group,
    permits: *Io.Queue(u8),
    registry: *ActiveRegistry,
    outbox: *Outbox,
    msg_arena: std.heap.ArenaAllocator,
    sub: protocol.Submit,
) void {
    var owned_arena = msg_arena;
    const a = owned_arena.allocator();

    const executor = w.executors.get(sub.node_type) orelse {
        const msg = std.fmt.allocPrint(a, "unknown node type \"{s}\"", .{sub.node_type}) catch "unknown node type";
        outbox.sendMessage(io, a, .{ .result = .{ .id = sub.id, .failure = msg } });
        owned_arena.deinit();
        return;
    };
    if (executor.validate(a, sub.with) catch null) |problem| {
        outbox.sendMessage(io, a, .{ .result = .{ .id = sub.id, .failure = problem } });
        owned_arena.deinit();
        return;
    }

    const slot = a.create(ActiveSlot) catch {
        outbox.sendMessage(io, a, .{ .result = .{ .id = sub.id, .failure = "out of memory" } });
        owned_arena.deinit();
        return;
    };
    slot.* = .{};

    const inserted = registry.insert(io, gpa, sub.id, slot) catch false;
    if (!inserted) {
        outbox.sendMessage(io, a, .{ .err = .{ .id = sub.id, .message = "duplicate in-flight request id" } });
        owned_arena.deinit();
        return;
    }

    outbox.sendMessage(io, a, .{ .ack = .{ .id = sub.id } });

    tasks.concurrent(io, runJobTask, .{
        w,
        io,
        gpa,
        permits,
        registry,
        outbox,
        owned_arena,
        executor,
        sub,
        slot,
    }) catch {
        registry.remove(io, gpa, sub.id);
        outbox.sendMessage(io, a, .{ .result = .{
            .id = sub.id,
            .failure = "worker cannot start another concurrent task",
        } });
        owned_arena.deinit();
    };
}

fn runJobTask(
    w: Worker,
    io: Io,
    gpa: Allocator,
    permits: *Io.Queue(u8),
    registry: *ActiveRegistry,
    outbox: *Outbox,
    job_arena: std.heap.ArenaAllocator,
    executor: Executor,
    sub: protocol.Submit,
    slot: *ActiveSlot,
) void {
    var owned_arena = job_arena;
    defer owned_arena.deinit();
    defer registry.remove(io, gpa, sub.id);

    const start: Io.Timestamp = .now(io, .awake);
    w.logger.log(io, .INFO, "worker task started", .{
        .id = sub.id,
        .node = sub.node_id,
        .type = sub.node_type,
    });

    var exec_arena: std.heap.ArenaAllocator = .init(gpa);
    defer exec_arena.deinit();

    const Event = union(enum) {
        done: Executor.ExecuteError!Executor.Outcome,
        aborted: void,
    };
    var buffer: [2]Event = undefined;
    var select: Io.Select(Event) = .init(io, &buffer);
    defer select.cancelDiscard();

    select.concurrent(.aborted, waitForAbort, .{ &slot.aborted, io }) catch {
        sendOutcome(w, io, outbox, owned_arena.allocator(), sub, start, .{ .failure = "cannot start cancel watcher" });
        return;
    };
    select.concurrent(.done, executeWithPermit, .{
        exec_arena.allocator(),
        io,
        permits,
        outbox,
        executor,
        sub,
    }) catch {
        sendOutcome(w, io, outbox, owned_arena.allocator(), sub, start, .{ .failure = "cannot start task" });
        return;
    };

    var outcome: Executor.Outcome = .{ .failure = "canceled" };
    var ev: ?Event = select.await() catch null;
    while (ev) |e| : (ev = select.cancel()) switch (e) {
        .done => |res| {
            outcome = res catch |err| switch (err) {
                error.Canceled => .{ .failure = "canceled" },
                error.OutOfMemory => .{ .failure = "out of memory" },
            };
        },
        .aborted => {},
    };

    sendOutcome(w, io, outbox, owned_arena.allocator(), sub, start, outcome);
}

fn waitForAbort(event: *Io.Event, io: Io) void {
    event.wait(io) catch {};
}

fn executeWithPermit(
    exec_arena: Allocator,
    io: Io,
    permits: *Io.Queue(u8),
    outbox: *Outbox,
    executor: Executor,
    sub: protocol.Submit,
) Executor.ExecuteError!Executor.Outcome {
    _ = permits.getOne(io) catch |err| switch (err) {
        error.Closed => unreachable,
        error.Canceled => return error.Canceled,
    };
    defer permits.putOneUncancelable(io, 0) catch unreachable;

    const StreamCtx = struct {
        io: Io,
        outbox: *Outbox,
        req_id: []const u8,

        fn onChunk(ptr: ?*anyopaque, delta: []const u8) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            var chunk_arena: std.heap.ArenaAllocator = .init(std.heap.smp_allocator);
            defer chunk_arena.deinit();
            const safe = Scheduler.toUtf8(chunk_arena.allocator(), delta) catch return;
            self.outbox.sendMessage(self.io, chunk_arena.allocator(), .{
                .chunk = .{ .id = self.req_id, .delta = safe },
            });
        }
    };
    var stream_ctx: StreamCtx = .{ .io = io, .outbox = outbox, .req_id = sub.id };

    return executor.execute(exec_arena, io, .{
        .node_id = sub.node_id,
        .with = sub.with,
        .inputs = sub.inputs,
        .on_chunk = .{ .ptr = &stream_ctx, .writeFn = StreamCtx.onChunk },
    });
}

fn sendOutcome(
    w: Worker,
    io: Io,
    outbox: *Outbox,
    arena: Allocator,
    sub: protocol.Submit,
    start: Io.Timestamp,
    raw: Executor.Outcome,
) void {
    const duration = start.untilNow(io, .awake);
    const ms: u64 = @intCast(@max(0, duration.toMilliseconds()));
    const output = Scheduler.toUtf8(arena, raw.output) catch "";
    const failure = if (raw.failure) |f| (Scheduler.toUtf8(arena, f) catch "failed") else null;
    const model = Scheduler.toUtf8(arena, raw.usage.model) catch "";

    if (failure) |msg| {
        w.logger.log(io, .ERROR, "worker task failed", .{
            .id = sub.id,
            .node = sub.node_id,
            .type = sub.node_type,
            .duration = duration,
            .@"error" = msg,
        });
    } else {
        w.logger.log(io, .INFO, "worker task succeeded", .{
            .id = sub.id,
            .node = sub.node_id,
            .type = sub.node_type,
            .duration = duration,
        });
    }

    outbox.sendMessage(io, arena, .{ .result = .{
        .id = sub.id,
        .output = output,
        .failure = failure,
        .usage = .{
            .model = model,
            .input_tokens = raw.usage.input_tokens,
            .output_tokens = raw.usage.output_tokens,
        },
        .duration_ms = ms,
    } });
}

const testing = std.testing;

test "multiplexes streaming tasks and cancels individual in-flight requests over WebSocket frames" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Two pipes forming a local full-duplex pair (no network access needed).
    var c2s: [2]std.c.fd_t = undefined;
    var s2c: [2]std.c.fd_t = undefined;
    try testing.expectEqual(0, std.c.pipe(&c2s));
    try testing.expectEqual(0, std.c.pipe(&s2c));

    const server_in: Io.File = .{ .handle = c2s[0], .flags = .{ .nonblocking = false } };
    const client_out: Io.File = .{ .handle = c2s[1], .flags = .{ .nonblocking = false } };
    const client_in: Io.File = .{ .handle = s2c[0], .flags = .{ .nonblocking = false } };
    const server_out: Io.File = .{ .handle = s2c[1], .flags = .{ .nonblocking = false } };
    defer server_in.close(io);
    defer client_in.close(io);

    var slow_started: Io.Event = .unset;
    const MockExec = struct {
        fn validate(_: ?*const anyopaque, _: Allocator, _: std.json.ObjectMap) Allocator.Error!?[]const u8 {
            return null;
        }
        fn execute(ptr: ?*const anyopaque, _: Allocator, task_io: Io, req: Executor.Request) Executor.ExecuteError!Executor.Outcome {
            const ev: *Io.Event = @ptrCast(@alignCast(@constCast(ptr.?)));
            if (std.mem.eql(u8, req.node_id, "slow")) {
                ev.set(task_io);
                try task_io.sleep(.fromSeconds(60), .awake);
                return .{ .output = "never" };
            }
            if (req.on_chunk) |sink| {
                sink.emit("part-1 ");
                sink.emit("part-2");
            }
            return .{
                .output = "part-1 part-2",
                .usage = .{ .model = "mock-1", .input_tokens = 3, .output_tokens = 2 },
            };
        }
    };

    var executors = try std.StaticStringMap(Executor).init(
        [_]struct { []const u8, Executor }{.{
            "mock",
            .{ .ptr = &slow_started, .vtable = &.{ .validate = MockExec.validate, .execute = MockExec.execute } },
        }},
        testing.allocator,
    );
    defer executors.deinit(testing.allocator);

    var logger: Logger = .discard;
    const worker: Worker = .{
        .executors = executors,
        .capabilities = &.{"mock"},
        .concurrency = 2,
        .logger = &logger,
    };

    const ServerRunner = struct {
        fn run(wrk: Worker, srv_io: Io, in_file: Io.File, out_file: Io.File) void {
            defer out_file.close(srv_io);
            var rbuf: [4096]u8 = undefined;
            var wbuf: [4096]u8 = undefined;
            var r = in_file.readerStreaming(srv_io, &rbuf);
            var w = out_file.writerStreaming(srv_io, &wbuf);
            wrk.serveWebSocket(srv_io, &r.interface, &w.interface);
        }
    };
    var srv_future = try io.concurrent(ServerRunner.run, .{ worker, io, server_in, server_out });

    var cr_buf: [4096]u8 = undefined;
    var cw_buf: [4096]u8 = undefined;
    var cr = client_in.readerStreaming(io, &cr_buf);
    var cw = client_out.writerStreaming(io, &cw_buf);

    var diag: []const u8 = "";

    // 1. Expect initial `ready` frame.
    const ready_frame = try ws.readMessage(a, &cr.interface, ws.default_max_message_bytes);
    const ready_msg = try protocol.decodeServer(a, ready_frame.text, &diag);
    try testing.expectEqual(2, ready_msg.ready.concurrency);
    try testing.expectEqualStrings("mock", ready_msg.ready.capabilities[0]);

    // 2. Submit both `slow` and `fast` concurrently on the same WebSocket.
    try ws.writeClientText(&cw.interface, try protocol.encodeClient(a, .{
        .submit = .{ .id = "req-slow", .node_id = "slow", .node_type = "mock" },
    }));
    try ws.writeClientText(&cw.interface, try protocol.encodeClient(a, .{
        .submit = .{ .id = "req-fast", .node_id = "fast", .node_type = "mock" },
    }));

    slow_started.waitUncancelable(io);

    // 3. Cancel only `req-slow` while `req-fast` runs.
    try ws.writeClientText(&cw.interface, try protocol.encodeClient(a, .{
        .cancel = .{ .id = "req-slow" },
    }));

    var got_fast_result = false;
    var got_slow_canceled = false;
    var fast_chunks: usize = 0;

    while (!got_fast_result or !got_slow_canceled) {
        const frame = try ws.readMessage(a, &cr.interface, ws.default_max_message_bytes);
        const msg = try protocol.decodeServer(a, frame.text, &diag);
        switch (msg) {
            .ack => {},
            .chunk => |c| if (std.mem.eql(u8, c.id, "req-fast")) {
                fast_chunks += 1;
            },
            .result => |res| {
                if (std.mem.eql(u8, res.id, "req-fast")) {
                    try testing.expectEqual(null, res.failure);
                    try testing.expectEqualStrings("part-1 part-2", res.output);
                    try testing.expectEqual(3, res.usage.input_tokens.?);
                    got_fast_result = true;
                } else if (std.mem.eql(u8, res.id, "req-slow")) {
                    try testing.expectEqualStrings("canceled", res.failure.?);
                    got_slow_canceled = true;
                }
            },
            else => return error.UnexpectedServerMessage,
        }
    }
    try testing.expectEqual(2, fast_chunks);

    // 4. Clean WebSocket close.
    try ws.writeFrame(&cw.interface, .close, "", .{ 1, 2, 3, 4 });
    client_out.close(io);
    srv_future.await(io);
}
