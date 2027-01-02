//! Multiplexed WebSocket worker client pool and pluggable `Executor` adapter.
//!
//! Connects to one or more `dagobert worker` endpoints, negotiates their
//! `ready` capabilities and concurrency limits, routes tasks to the least-loaded
//! capable worker, streams live `chunk` deltas into `Executor.ChunkSink`, and
//! propagates `std.Io` cancelation via WebSocket `cancel` frames.

const std = @import("std");
const Executor = @import("Executor.zig");
const protocol = @import("protocol.zig");
const ws = @import("ws.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const WorkerClient = @This();

const client_mask: [4]u8 = .{ 0x37, 0xFA, 0x21, 0x3D };

gpa: Allocator,
mutex: Io.Mutex = .init,
conns: std.ArrayListUnmanaged(*Conn) = .empty,
next_req_id: std.atomic.Value(u64) = .init(1),
rr_cursor: std.atomic.Value(usize) = .init(0),
max_message_bytes: usize = ws.default_max_message_bytes,

pub const ConnectOptions = struct {
    bearer_token: ?[]const u8 = null,
    origin: ?[]const u8 = null,
    host_header: []const u8 = "localhost",
    path: []const u8 = "/",
};

pub const ConnectError = error{
    InvalidUrl,
    ConnectFailed,
    Unauthorized,
    ForbiddenOrigin,
    HandshakeFailed,
    ProtocolError,
    OutOfMemory,
    Canceled,
};

pub const ParsedUrl = struct {
    host: []const u8,
    port: u16,
    host_header: []const u8,
    path: []const u8,
};

const PendingReq = struct {
    on_chunk: ?Executor.ChunkSink = null,
    done: Io.Event = .unset,
    finished: bool = false,
    disconnected: bool = false,
    output: ?[]u8 = null,
    failure: ?[]u8 = null,
    model: ?[]u8 = null,
    input_tokens: ?u64 = null,
    output_tokens: ?u64 = null,

    fn deinitBuffers(p: *PendingReq, gpa: Allocator) void {
        if (p.output) |b| gpa.free(b);
        if (p.failure) |b| gpa.free(b);
        if (p.model) |b| gpa.free(b);
        p.output = null;
        p.failure = null;
        p.model = null;
    }
};

const OwnedNetStream = struct {
    stream: Io.net.Stream,
    rbuf: [8192]u8 = undefined,
    wbuf: [8192]u8 = undefined,
    reader: Io.net.Stream.Reader = undefined,
    writer: Io.net.Stream.Writer = undefined,
};

const Conn = struct {
    gpa: Allocator,
    max_message_bytes: usize,
    capabilities: [][]u8,
    concurrency: usize,

    reader: *Io.Reader,
    writer: *Io.Writer,
    owned_net: ?*OwnedNetStream = null,

    write_mutex: Io.Mutex = .init,
    state_mutex: Io.Mutex = .init,
    in_flight: usize = 0,
    closed: bool = false,
    pending: std.StringHashMapUnmanaged(*PendingReq) = .empty,
    reader_group: Io.Group = .init,

    fn supports(c: *const Conn, node_type: []const u8) bool {
        for (c.capabilities) |cap| {
            if (std.mem.eql(u8, cap, node_type)) return true;
        }
        return false;
    }

    fn sendFrame(c: *Conn, io: Io, opcode: ws.Opcode, payload: []const u8) error{WriteFailed}!void {
        const prot = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(prot);
        c.write_mutex.lockUncancelable(io);
        defer c.write_mutex.unlock(io);
        try ws.writeFrame(c.writer, opcode, payload, client_mask);
    }

    fn shutdown(c: *Conn, io: Io) void {
        {
            const prot = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(prot);
            c.state_mutex.lockUncancelable(io);
            const was_closed = c.closed;
            c.closed = true;
            c.state_mutex.unlock(io);

            if (!was_closed) {
                c.write_mutex.lockUncancelable(io);
                ws.writeFrame(c.writer, .close, "", client_mask) catch {};
                c.write_mutex.unlock(io);
            }
        }

        // Stop the reader task before closing any owned socket descriptor.
        c.reader_group.cancel(io);

        if (c.owned_net) |net_box| {
            net_box.stream.close(io);
            c.gpa.destroy(net_box);
            c.owned_net = null;
        }

        var it = c.pending.keyIterator();
        while (it.next()) |k| c.gpa.free(k.*);
        c.pending.deinit(c.gpa);

        for (c.capabilities) |cap| c.gpa.free(cap);
        c.gpa.free(c.capabilities);
    }
};

pub fn init(gpa: Allocator) WorkerClient {
    return .{ .gpa = gpa };
}

pub fn deinit(wc: *WorkerClient, io: Io) void {
    for (wc.conns.items) |conn| {
        conn.shutdown(io);
        wc.gpa.destroy(conn);
    }
    wc.conns.deinit(wc.gpa);
}

/// Parses `"ws://host[:port][/path]"` into its components without side effects.
pub fn parseWsUrl(arena: Allocator, url: []const u8, diag: *[]const u8) error{ InvalidUrl, OutOfMemory }!ParsedUrl {
    if (std.mem.startsWith(u8, url, "wss://")) {
        diag.* = try std.fmt.allocPrint(arena, "unsupported worker URL \"{s}\": wss:// TLS is not supported; use ws://", .{url});
        return error.InvalidUrl;
    }
    if (!std.mem.startsWith(u8, url, "ws://")) {
        diag.* = try std.fmt.allocPrint(arena, "invalid worker URL \"{s}\": expected ws://host:port", .{url});
        return error.InvalidUrl;
    }
    const rest = url["ws://".len..];
    const slash = std.mem.indexOfScalar(u8, rest, '/');
    const authority = if (slash) |idx| rest[0..idx] else rest;
    const path = if (slash) |idx| rest[idx..] else "/";

    if (authority.len == 0) {
        diag.* = try std.fmt.allocPrint(arena, "invalid worker URL \"{s}\": missing host", .{url});
        return error.InvalidUrl;
    }

    var host: []const u8 = authority;
    var port: u16 = 80;

    if (authority[0] == '[') {
        const close = std.mem.indexOfScalar(u8, authority, ']') orelse {
            diag.* = try std.fmt.allocPrint(arena, "invalid IPv6 worker URL \"{s}\"", .{url});
            return error.InvalidUrl;
        };
        host = authority[1..close];
        if (close + 1 < authority.len) {
            if (authority[close + 1] != ':') {
                diag.* = try std.fmt.allocPrint(arena, "invalid authority in worker URL \"{s}\"", .{url});
                return error.InvalidUrl;
            }
            port = std.fmt.parseInt(u16, authority[close + 2 ..], 10) catch {
                diag.* = try std.fmt.allocPrint(arena, "invalid port in worker URL \"{s}\"", .{url});
                return error.InvalidUrl;
            };
        }
    } else if (std.mem.lastIndexOfScalar(u8, authority, ':')) |colon| {
        host = authority[0..colon];
        port = std.fmt.parseInt(u16, authority[colon + 1 ..], 10) catch {
            diag.* = try std.fmt.allocPrint(arena, "invalid port in worker URL \"{s}\"", .{url});
            return error.InvalidUrl;
        };
    }

    if (host.len == 0) {
        diag.* = try std.fmt.allocPrint(arena, "invalid worker URL \"{s}\": empty host", .{url});
        return error.InvalidUrl;
    }

    return .{
        .host = host,
        .port = port,
        .host_header = authority,
        .path = path,
    };
}

/// Connects to a `ws://host:port[/path]` worker over TCP, performs the HTTP
/// Upgrade handshake, awaits its initial `ready` capabilities frame, and adds
/// it to the multiplexed pool.
pub fn connectUrl(
    wc: *WorkerClient,
    arena: Allocator,
    io: Io,
    url: []const u8,
    options: ConnectOptions,
    diag: *[]const u8,
) ConnectError!void {
    const parsed = try parseWsUrl(arena, url, diag);
    const ip_host = if (std.mem.eql(u8, parsed.host, "localhost")) "127.0.0.1" else parsed.host;

    const stream: Io.net.Stream = if (Io.net.IpAddress.parse(ip_host, parsed.port)) |ip|
        ip.connect(io, .{ .mode = .stream }) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            else => |e| {
                diag.* = try std.fmt.allocPrint(arena, "cannot connect to worker {s}: {t}", .{ url, e });
                return error.ConnectFailed;
            },
        }
    else |_| blk: {
        const hn = Io.net.HostName.init(parsed.host) catch {
            diag.* = try std.fmt.allocPrint(arena, "invalid worker host \"{s}\"", .{parsed.host});
            return error.InvalidUrl;
        };
        break :blk hn.connect(io, parsed.port, .{ .mode = .stream }) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            else => |e| {
                diag.* = try std.fmt.allocPrint(arena, "cannot connect to worker {s}: {t}", .{ url, e });
                return error.ConnectFailed;
            },
        };
    };

    const net_box = wc.gpa.create(OwnedNetStream) catch {
        stream.close(io);
        return error.OutOfMemory;
    };
    net_box.* = .{ .stream = stream };
    net_box.reader = net_box.stream.reader(io, &net_box.rbuf);
    net_box.writer = net_box.stream.writer(io, &net_box.wbuf);

    wc.connectInternal(arena, io, &net_box.reader.interface, &net_box.writer.interface, net_box, .{
        .bearer_token = options.bearer_token,
        .origin = options.origin,
        .host_header = parsed.host_header,
        .path = parsed.path,
    }, diag) catch |err| {
        net_box.stream.close(io);
        wc.gpa.destroy(net_box);
        return err;
    };
}

/// Performs the client WebSocket handshake and `ready` negotiation over an
/// existing full-duplex `Io.Reader` / `Io.Writer` pair (such as OS pipes in
/// offline tests). Caller retains ownership of closing the underlying handles
/// after `deinit`.
pub fn connectDuplex(
    wc: *WorkerClient,
    arena: Allocator,
    io: Io,
    reader: *Io.Reader,
    writer: *Io.Writer,
    options: ConnectOptions,
    diag: *[]const u8,
) ConnectError!void {
    return wc.connectInternal(arena, io, reader, writer, null, options, diag);
}

fn connectInternal(
    wc: *WorkerClient,
    arena: Allocator,
    io: Io,
    reader: *Io.Reader,
    writer: *Io.Writer,
    owned_net: ?*OwnedNetStream,
    options: ConnectOptions,
    diag: *[]const u8,
) ConnectError!void {
    ws.clientHandshakeOptions(reader, writer, options.host_header, options.path, .{
        .bearer_token = options.bearer_token,
        .origin = options.origin,
    }) catch |err| switch (err) {
        error.Unauthorized => {
            diag.* = "worker rejected handshake: 401 Unauthorized";
            return error.Unauthorized;
        },
        error.ForbiddenOrigin => {
            diag.* = "worker rejected handshake: 403 Forbidden Origin";
            return error.ForbiddenOrigin;
        },
        else => |e| {
            diag.* = try std.fmt.allocPrint(arena, "worker WebSocket handshake failed: {t}", .{e});
            return error.HandshakeFailed;
        },
    };

    // Read initial `ready` frame (responding to any early control ping frames).
    var ready_caps: ?[][]u8 = null;
    var ready_conc: usize = 1;
    errdefer if (ready_caps) |caps| {
        for (caps) |c| wc.gpa.free(c);
        wc.gpa.free(caps);
    };

    while (ready_caps == null) {
        var hs_arena: std.heap.ArenaAllocator = .init(wc.gpa);
        defer hs_arena.deinit();

        const frame = ws.readMessage(hs_arena.allocator(), reader, wc.max_message_bytes) catch |err| {
            diag.* = try std.fmt.allocPrint(arena, "failed awaiting worker ready frame: {t}", .{err});
            return error.ProtocolError;
        };
        switch (frame) {
            .ping => |p| ws.writeFrame(writer, .pong, p, client_mask) catch {
                diag.* = "failed writing pong during worker setup";
                return error.ProtocolError;
            },
            .pong => {},
            .close => {
                diag.* = "worker closed connection before sending ready frame";
                return error.ProtocolError;
            },
            .text, .binary => |bytes| {
                var pdiag: []const u8 = "";
                const msg = protocol.decodeServer(hs_arena.allocator(), bytes, &pdiag) catch |err| switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    error.InvalidMessage => {
                        diag.* = try std.fmt.allocPrint(arena, "invalid worker ready message: {s}", .{pdiag});
                        return error.ProtocolError;
                    },
                };
                switch (msg) {
                    .ready => |r| {
                        const duped = try wc.gpa.alloc([]u8, r.capabilities.len);
                        var initialized: usize = 0;
                        errdefer {
                            for (duped[0..initialized]) |c| wc.gpa.free(c);
                            wc.gpa.free(duped);
                        }
                        for (r.capabilities, 0..) |cap, idx| {
                            duped[idx] = try wc.gpa.dupe(u8, cap);
                            initialized += 1;
                        }
                        ready_caps = duped;
                        ready_conc = @max(@as(usize, 1), r.concurrency);
                    },
                    .err => |e| {
                        diag.* = try std.fmt.allocPrint(arena, "worker error during setup: {s}", .{e.message});
                        return error.ProtocolError;
                    },
                    else => {
                        diag.* = "expected initial ready message from worker";
                        return error.ProtocolError;
                    },
                }
            },
        }
    }

    const conn = try wc.gpa.create(Conn);
    errdefer wc.gpa.destroy(conn);
    conn.* = .{
        .gpa = wc.gpa,
        .max_message_bytes = wc.max_message_bytes,
        .capabilities = ready_caps.?,
        .concurrency = ready_conc,
        .reader = reader,
        .writer = writer,
        .owned_net = owned_net,
    };
    ready_caps = null; // Owned by `conn` from here on.
    errdefer {
        for (conn.capabilities) |c| wc.gpa.free(c);
        wc.gpa.free(conn.capabilities);
    }

    conn.reader_group.concurrent(io, connReaderLoop, .{ conn, io }) catch {
        diag.* = "cannot spawn worker reader loop";
        return error.ConnectFailed;
    };
    errdefer conn.reader_group.cancel(io);

    const prot = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prot);
    wc.mutex.lockUncancelable(io);
    defer wc.mutex.unlock(io);
    try wc.conns.append(wc.gpa, conn);
}

fn connReaderLoop(conn: *Conn, io: Io) void {
    while (true) {
        var frame_arena: std.heap.ArenaAllocator = .init(conn.gpa);
        const frame = ws.readMessage(frame_arena.allocator(), conn.reader, conn.max_message_bytes) catch {
            frame_arena.deinit();
            failAllPending(conn, io);
            return;
        };

        switch (frame) {
            .ping => |payload| {
                conn.sendFrame(io, .pong, payload) catch {
                    frame_arena.deinit();
                    failAllPending(conn, io);
                    return;
                };
                frame_arena.deinit();
            },
            .pong => frame_arena.deinit(),
            .close => {
                frame_arena.deinit();
                failAllPending(conn, io);
                return;
            },
            .text, .binary => |bytes| {
                var diag: []const u8 = "";
                const msg = protocol.decodeServer(frame_arena.allocator(), bytes, &diag) catch {
                    frame_arena.deinit();
                    continue;
                };
                handleServerMessage(conn, io, msg);
                frame_arena.deinit();
            },
        }
    }
}

fn handleServerMessage(conn: *Conn, io: Io, msg: protocol.ServerMessage) void {
    switch (msg) {
        .ready, .ack, .pong => {},
        .chunk => |c| {
            const prot = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(prot);
            conn.state_mutex.lockUncancelable(io);
            defer conn.state_mutex.unlock(io);
            if (conn.pending.get(c.id)) |p| {
                if (p.on_chunk) |sink| sink.emit(c.delta);
            }
        },
        .result => |res| {
            const prot = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(prot);
            conn.state_mutex.lockUncancelable(io);
            defer conn.state_mutex.unlock(io);
            if (conn.pending.fetchRemove(res.id)) |kv| {
                conn.gpa.free(kv.key);
                const p = kv.value;
                p.output = conn.gpa.dupe(u8, res.output) catch null;
                if (res.failure) |f| {
                    p.failure = conn.gpa.dupe(u8, f) catch null;
                    if (p.failure == null) p.disconnected = true;
                }
                if (res.usage.model.len > 0) {
                    p.model = conn.gpa.dupe(u8, res.usage.model) catch null;
                }
                p.input_tokens = res.usage.input_tokens;
                p.output_tokens = res.usage.output_tokens;
                p.finished = true;
                p.done.set(io);
            }
        },
        .err => |e| {
            const req_id = e.id orelse return;
            const prot = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(prot);
            conn.state_mutex.lockUncancelable(io);
            defer conn.state_mutex.unlock(io);
            if (conn.pending.fetchRemove(req_id)) |kv| {
                conn.gpa.free(kv.key);
                const p = kv.value;
                p.failure = conn.gpa.dupe(u8, e.message) catch null;
                if (p.failure == null) p.disconnected = true;
                p.finished = true;
                p.done.set(io);
            }
        },
    }
}

fn failAllPending(conn: *Conn, io: Io) void {
    const prot = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prot);
    conn.state_mutex.lockUncancelable(io);
    defer conn.state_mutex.unlock(io);

    conn.closed = true;
    var it = conn.pending.iterator();
    while (it.next()) |entry| {
        conn.gpa.free(entry.key_ptr.*);
        const p = entry.value_ptr.*;
        p.disconnected = true;
        p.finished = true;
        p.done.set(io);
    }
    conn.pending.clearRetainingCapacity();
}

/// Returns the deduplicated union of capabilities advertised across all
/// connected workers.
pub fn capabilities(wc: *WorkerClient, arena: Allocator) Allocator.Error![]const []const u8 {
    var list: std.ArrayList([]const u8) = .empty;
    for (wc.conns.items) |conn| {
        for (conn.capabilities) |cap| {
            var exists = false;
            for (list.items) |seen| {
                if (std.mem.eql(u8, seen, cap)) {
                    exists = true;
                    break;
                }
            }
            if (!exists) try list.append(arena, try arena.dupe(u8, cap));
        }
    }
    return list.items;
}

pub fn hasCapability(wc: *const WorkerClient, node_type: []const u8) bool {
    for (wc.conns.items) |conn| {
        if (conn.supports(node_type)) return true;
    }
    return false;
}

const Adapter = struct {
    pool: *WorkerClient,
    node_type: []const u8,
    local_validator: ?Executor = null,

    fn validate(ptr: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
        const self: *const Adapter = @ptrCast(@alignCast(ptr.?));
        if (self.local_validator) |v| return v.validate(arena, with);
        return null;
    }

    fn validateReferences(ptr: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
        const self: *const Adapter = @ptrCast(@alignCast(ptr.?));
        if (self.local_validator) |v| return v.validateReferences(arena, with, refs);
        return null;
    }

    fn execute(ptr: ?*const anyopaque, arena: Allocator, io: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
        const self: *const Adapter = @ptrCast(@alignCast(ptr.?));
        return self.pool.executeRemote(arena, io, self.node_type, request, null);
    }
};

/// Creates a standard `Executor` backed by this `WorkerClient` pool for
/// `node_type`. If `local_validator` is provided, upfront `Engine.validate`
/// checks run locally before dispatching execution over WebSockets.
pub fn executorFor(
    wc: *WorkerClient,
    arena: Allocator,
    node_type: []const u8,
    local_validator: ?Executor,
) Allocator.Error!Executor {
    const adapter = try arena.create(Adapter);
    adapter.* = .{
        .pool = wc,
        .node_type = try arena.dupe(u8, node_type),
        .local_validator = local_validator,
    };
    return .{
        .ptr = adapter,
        .vtable = &.{
            .validate = Adapter.validate,
            .validateReferences = Adapter.validateReferences,
            .execute = Adapter.execute,
        },
    };
}

/// Executes `request` on the least-loaded connected worker advertising `node_type`.
pub fn executeRemote(
    wc: *WorkerClient,
    arena: Allocator,
    io: Io,
    node_type: []const u8,
    request: Executor.Request,
    timeout_ms: ?u64,
) Executor.ExecuteError!Executor.Outcome {
    var req_id_buf: [48]u8 = undefined;
    const seq = wc.next_req_id.fetchAdd(1, .monotonic);
    const req_id = std.fmt.bufPrint(&req_id_buf, "wreq-{d}", .{seq}) catch unreachable;

    var pending: PendingReq = .{ .on_chunk = request.on_chunk };
    defer pending.deinitBuffers(wc.gpa);

    const conn = try wc.pickAndRegister(io, node_type, req_id, &pending) orelse {
        return .{ .failure = try std.fmt.allocPrint(
            arena,
            "no active remote worker available for capability \"{s}\"",
            .{node_type},
        ) };
    };

    // Encode and transmit `submit` frame.
    const encoded = blk: {
        var enc_arena: std.heap.ArenaAllocator = .init(wc.gpa);
        defer enc_arena.deinit();
        const bytes = try protocol.encodeClient(enc_arena.allocator(), .{
            .submit = .{
                .id = req_id,
                .node_id = request.node_id,
                .node_type = node_type,
                .with = request.with,
                .inputs = request.inputs,
                .workflow_inputs = request.workflow_inputs,
                .timeout_ms = timeout_ms,
            },
        });
        break :blk try wc.gpa.dupe(u8, bytes);
    };
    defer wc.gpa.free(encoded);

    if (conn.sendFrame(io, .text, encoded)) |_| {} else |_| {
        wc.unregisterPending(conn, io, req_id);
        return .{ .failure = "failed writing submit frame to remote worker" };
    }

    // Await result or propagate `std.Io` cancelation cleanly.
    pending.done.wait(io) catch |err| switch (err) {
        error.Canceled => {
            wc.unregisterPending(conn, io, req_id);
            sendRemoteCancel(conn, io, wc.gpa, req_id);
            return error.Canceled;
        },
    };

    wc.unregisterPending(conn, io, req_id);

    const out = if (pending.output) |b| try arena.dupe(u8, b) else "";
    const model = if (pending.model) |m| try arena.dupe(u8, m) else "";
    const fail: ?[]const u8 = if (pending.failure) |f|
        try arena.dupe(u8, f)
    else if (pending.disconnected)
        "remote worker disconnected before task completed"
    else
        null;

    return .{
        .output = out,
        .failure = fail,
        .usage = .{
            .model = model,
            .input_tokens = pending.input_tokens,
            .output_tokens = pending.output_tokens,
        },
    };
}

fn pickAndRegister(
    wc: *WorkerClient,
    io: Io,
    node_type: []const u8,
    req_id: []const u8,
    pending: *PendingReq,
) Allocator.Error!?*Conn {
    const prot = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prot);
    wc.mutex.lockUncancelable(io);
    defer wc.mutex.unlock(io);

    const n = wc.conns.items.len;
    if (n == 0) return null;
    const start = wc.rr_cursor.fetchAdd(1, .monotonic) % n;

    var best: ?*Conn = null;
    var best_score: usize = std.math.maxInt(usize);

    for (0..n) |offset| {
        const candidate = wc.conns.items[(start + offset) % n];
        if (!candidate.supports(node_type)) continue;

        candidate.state_mutex.lockUncancelable(io);
        const closed = candidate.closed;
        const load = candidate.in_flight;
        candidate.state_mutex.unlock(io);

        if (closed) continue;
        // Scale load relative to worker concurrency so higher-capacity workers win ties.
        const score = (load * 1024) / @max(@as(usize, 1), candidate.concurrency);
        if (best == null or score < best_score) {
            best = candidate;
            best_score = score;
        }
    }

    const chosen = best orelse return null;
    chosen.state_mutex.lockUncancelable(io);
    defer chosen.state_mutex.unlock(io);
    if (chosen.closed) return null;

    const duped_id = try wc.gpa.dupe(u8, req_id);
    errdefer wc.gpa.free(duped_id);
    try chosen.pending.putNoClobber(wc.gpa, duped_id, pending);
    chosen.in_flight += 1;
    return chosen;
}

fn unregisterPending(wc: *WorkerClient, conn: *Conn, io: Io, req_id: []const u8) void {
    const prot = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prot);
    conn.state_mutex.lockUncancelable(io);
    defer conn.state_mutex.unlock(io);

    if (conn.in_flight > 0) conn.in_flight -= 1;
    if (conn.pending.fetchRemove(req_id)) |kv| {
        wc.gpa.free(kv.key);
    }
}

fn sendRemoteCancel(conn: *Conn, io: Io, gpa: Allocator, req_id: []const u8) void {
    const prot = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prot);

    conn.state_mutex.lockUncancelable(io);
    const closed = conn.closed;
    conn.state_mutex.unlock(io);
    if (closed) return;

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const encoded = protocol.encodeClient(arena.allocator(), .{
        .cancel = .{ .id = req_id },
    }) catch return;
    conn.sendFrame(io, .text, encoded) catch {};
}

const testing = std.testing;
const Engine = @import("Engine.zig");
const Logger = @import("Logger.zig");
const Worker = @import("Worker.zig");
const workflow = @import("workflow.zig");

test "parses ws:// worker URLs and rejects malformed or wss:// URLs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const p1 = try parseWsUrl(a, "ws://127.0.0.1:7070", &diag);
    try testing.expectEqualStrings("127.0.0.1", p1.host);
    try testing.expectEqual(7070, p1.port);
    try testing.expectEqualStrings("/", p1.path);

    const p2 = try parseWsUrl(a, "ws://[::1]:9000/ws", &diag);
    try testing.expectEqualStrings("::1", p2.host);
    try testing.expectEqual(9000, p2.port);
    try testing.expectEqualStrings("/ws", p2.path);

    try testing.expectError(error.InvalidUrl, parseWsUrl(a, "wss://example.com:443", &diag));
    try testing.expectError(error.InvalidUrl, parseWsUrl(a, "http://127.0.0.1:7070", &diag));
}

test "checks references of remote nodes with the local validator" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var pool: WorkerClient = .init(testing.allocator);
    defer pool.deinit(testing.io);
    const remote = try pool.executorFor(a, "template", @import("executor/template.zig").executor);

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "template", .{ .string = "{{fetch}}" });
    try testing.expectEqual(null, try remote.validateReferences(a, with, .{ .depends_on = &.{"fetch"} }));
    try testing.expect((try remote.validateReferences(a, with, .{})) != null);
}

test "surfaces 401 auth rejection, multiplexes Engine DAG across workers, and cancels remote tasks" {
    const io = testing.io;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. 401 auth failure over full-duplex pipes.
    {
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

        const empty_execs: std.StaticStringMap(Executor) = .{};
        var logger: Logger = .discard;
        const worker: Worker = .{
            .executors = empty_execs,
            .capabilities = &.{"remote"},
            .logger = &logger,
            .expected_token = "good-token",
            .heartbeat_interval_ms = 0,
        };

        const Srv = struct {
            fn run(wrk: Worker, srv_io: Io, in_f: Io.File, out_f: Io.File) void {
                defer out_f.close(srv_io);
                var rb: [2048]u8 = undefined;
                var wb: [2048]u8 = undefined;
                var r = in_f.readerStreaming(srv_io, &rb);
                var w = out_f.writerStreaming(srv_io, &wb);
                wrk.serveConnection(srv_io, &r.interface, &w.interface) catch {};
            }
        };
        var srv_fut = try io.concurrent(Srv.run, .{ worker, io, server_in, server_out });

        var crb: [2048]u8 = undefined;
        var cwb: [2048]u8 = undefined;
        var cr = client_in.readerStreaming(io, &crb);
        var cw = client_out.writerStreaming(io, &cwb);

        var pool: WorkerClient = .init(testing.allocator);
        defer pool.deinit(io);
        var diag: []const u8 = "";

        try testing.expectError(error.Unauthorized, pool.connectDuplex(
            a,
            io,
            &cr.interface,
            &cw.interface,
            .{ .bearer_token = "wrong-token" },
            &diag,
        ));
        client_out.close(io);
        srv_fut.await(io);
    }

    // 2. Engine executes parallel DAG nodes remotely across an authenticated WorkerClient,
    //    propagating streaming chunks, token usage, and per-node timeout cancelation.
    {
        var c2s: [2]std.c.fd_t = undefined;
        var s2c: [2]std.c.fd_t = undefined;
        try testing.expectEqual(0, std.c.pipe(&c2s));
        try testing.expectEqual(0, std.c.pipe(&s2c));

        const server_in: Io.File = .{ .handle = c2s[0], .flags = .{ .nonblocking = false } };
        const client_out: Io.File = .{ .handle = c2s[1], .flags = .{ .nonblocking = false } };
        const client_in: Io.File = .{ .handle = s2c[0], .flags = .{ .nonblocking = false } };
        const server_out: Io.File = .{ .handle = s2c[1], .flags = .{ .nonblocking = false } };

        var remote_canceled: Io.Event = .unset;
        const RemoteExec = struct {
            fn validate(_: ?*const anyopaque, _: Allocator, _: std.json.ObjectMap) Allocator.Error!?[]const u8 {
                return null;
            }
            fn execute(ptr: ?*const anyopaque, exec_a: Allocator, task_io: Io, req: Executor.Request) Executor.ExecuteError!Executor.Outcome {
                const canceled_ev: *Io.Event = @ptrCast(@alignCast(@constCast(ptr.?)));
                if (std.mem.eql(u8, req.node_id, "slow_branch")) {
                    task_io.sleep(.fromSeconds(60), .awake) catch |err| switch (err) {
                        error.Canceled => {
                            canceled_ev.set(task_io);
                            return error.Canceled;
                        },
                    };
                    return .{ .output = "never" };
                }
                if (req.on_chunk) |sink| {
                    sink.emit("chunk-");
                    sink.emit(req.node_id);
                }
                const wf_suffix = if (req.workflow_inputs.len > 0) req.workflow_inputs[0].output else "";
                const out = if (req.inputs.len > 0)
                    try std.fmt.allocPrint(exec_a, "joined({s}+{s})", .{ req.inputs[0].output, req.inputs[1].output })
                else if (wf_suffix.len > 0)
                    try std.fmt.allocPrint(exec_a, "val-{s}:{s}", .{ req.node_id, wf_suffix })
                else
                    try std.fmt.allocPrint(exec_a, "val-{s}", .{req.node_id});
                return .{
                    .output = out,
                    .usage = .{ .model = "remote-m", .input_tokens = 10, .output_tokens = 5 },
                };
            }
        };

        var srv_execs = try std.StaticStringMap(Executor).init(
            [_]struct { []const u8, Executor }{.{
                "remote",
                .{ .ptr = &remote_canceled, .vtable = &.{ .validate = RemoteExec.validate, .execute = RemoteExec.execute } },
            }},
            testing.allocator,
        );
        defer srv_execs.deinit(testing.allocator);

        var logger: Logger = .discard;
        const worker: Worker = .{
            .executors = srv_execs,
            .capabilities = &.{"remote"},
            .concurrency = 4,
            .logger = &logger,
            .expected_token = "secret-xyz",
            .heartbeat_interval_ms = 0,
        };

        const Srv = struct {
            fn run(wrk: Worker, srv_io: Io, in_f: Io.File, out_f: Io.File) void {
                defer out_f.close(srv_io);
                var rb: [4096]u8 = undefined;
                var wb: [4096]u8 = undefined;
                var r = in_f.readerStreaming(srv_io, &rb);
                var w = out_f.writerStreaming(srv_io, &wb);
                wrk.serveConnection(srv_io, &r.interface, &w.interface) catch {};
            }
        };
        var srv_fut = try io.concurrent(Srv.run, .{ worker, io, server_in, server_out });
        defer {
            server_in.close(io);
            client_in.close(io);
        }
        defer srv_fut.await(io);

        var crb: [4096]u8 = undefined;
        var cwb: [4096]u8 = undefined;
        var cr = client_in.readerStreaming(io, &crb);
        var cw = client_out.writerStreaming(io, &cwb);
        defer client_out.close(io);

        var pool: WorkerClient = .init(testing.allocator);
        defer pool.deinit(io);
        var diag: []const u8 = "";
        try pool.connectDuplex(a, io, &cr.interface, &cw.interface, .{ .bearer_token = "secret-xyz" }, &diag);

        try testing.expect(pool.hasCapability("remote"));

        // Verify live `ChunkSink` delta forwarding through `WorkerClient`.
        const ChunkCollector = struct {
            buf: std.ArrayList(u8) = .empty,
            alloc: Allocator,
            fn write(ptr: ?*anyopaque, delta: []const u8) void {
                const self: *@This() = @ptrCast(@alignCast(ptr.?));
                self.buf.appendSlice(self.alloc, delta) catch {};
            }
        };
        var collector: ChunkCollector = .{ .alloc = testing.allocator };
        defer collector.buf.deinit(testing.allocator);
        const direct_out = try pool.executeRemote(a, io, "remote", .{
            .node_id = "stream_probe",
            .workflow_inputs = &.{.{ .node = "env", .output = "staging" }},
            .on_chunk = .{ .ptr = &collector, .writeFn = ChunkCollector.write },
        }, null);
        try testing.expectEqual(null, direct_out.failure);
        try testing.expectEqualStrings("val-stream_probe:staging", direct_out.output);
        try testing.expectEqualStrings("chunk-stream_probe", collector.buf.items);

        const remote_exec = try pool.executorFor(a, "remote", null);

        var eng_execs = try std.StaticStringMap(Executor).init(
            [_]struct { []const u8, Executor }{.{ "remote", remote_exec }},
            testing.allocator,
        );
        defer eng_execs.deinit(testing.allocator);

        const engine: Engine = .{
            .executors = eng_execs,
            .concurrency = 4,
            .logger = &logger,
        };

        const wf: workflow.Workflow = .{
            .name = "remote-dag",
            .nodes = &.{
                .{ .id = "a", .type = "remote" },
                .{ .id = "b", .type = "remote" },
                .{ .id = "join", .type = "remote", .depends_on = &.{ "a", "b" } },
                .{ .id = "slow_branch", .type = "remote", .timeout_ms = 45 },
            },
        };

        // Topological report order: `a` (0), `b` (1), `slow_branch` (2), `join` (3).
        const run_res = try engine.run(a, io, wf, &diag);
        try testing.expectEqualStrings("a", run_res.results[0].node);
        try testing.expectEqual(.succeeded, run_res.results[0].status);
        try testing.expectEqualStrings("b", run_res.results[1].node);
        try testing.expectEqual(.succeeded, run_res.results[1].status);
        try testing.expectEqualStrings("slow_branch", run_res.results[2].node);
        try testing.expectEqual(.failed, run_res.results[2].status);
        try testing.expectEqualStrings("timed out after 45ms", run_res.results[2].@"error");
        try testing.expectEqualStrings("join", run_res.results[3].node);
        try testing.expectEqual(.succeeded, run_res.results[3].status);
        try testing.expectEqualStrings("joined(val-a+val-b)", run_res.results[3].output);
        try testing.expectEqual(10, run_res.results[3].usage.input_tokens.?);

        // Verify that Engine's timeout cancelation sent a WebSocket `cancel` frame to the remote worker!
        remote_canceled.waitUncancelable(io);
    }

    // 3. Abrupt worker disconnect mid-flight fails the task cleanly without hanging.
    {
        var c2s: [2]std.c.fd_t = undefined;
        var s2c: [2]std.c.fd_t = undefined;
        try testing.expectEqual(0, std.c.pipe(&c2s));
        try testing.expectEqual(0, std.c.pipe(&s2c));

        const server_in: Io.File = .{ .handle = c2s[0], .flags = .{ .nonblocking = false } };
        const client_out: Io.File = .{ .handle = c2s[1], .flags = .{ .nonblocking = false } };
        const client_in: Io.File = .{ .handle = s2c[0], .flags = .{ .nonblocking = false } };
        const server_out: Io.File = .{ .handle = s2c[1], .flags = .{ .nonblocking = false } };

        const AbruptServer = struct {
            fn run(srv_io: Io, in_f: Io.File, out_f: Io.File) void {
                defer out_f.close(srv_io);
                var sa: std.heap.ArenaAllocator = .init(std.heap.smp_allocator);
                defer sa.deinit();
                var rb: [2048]u8 = undefined;
                var wb: [2048]u8 = undefined;
                var r = in_f.readerStreaming(srv_io, &rb);
                var w = out_f.writerStreaming(srv_io, &wb);
                ws.acceptHandshake(&r.interface, &w.interface) catch return;
                const ready = protocol.encodeServer(sa.allocator(), .{
                    .ready = .{ .capabilities = &.{"fragile"}, .concurrency = 1 },
                }) catch return;
                ws.writeServerText(&w.interface, ready) catch return;
                // Wait for client's submit frame, then drop the pipe without sending a result!
                _ = ws.readMessage(sa.allocator(), &r.interface, ws.default_max_message_bytes) catch return;
            }
        };
        var srv_fut = try io.concurrent(AbruptServer.run, .{ io, server_in, server_out });
        defer {
            server_in.close(io);
            client_in.close(io);
        }
        defer srv_fut.await(io);

        var crb: [2048]u8 = undefined;
        var cwb: [2048]u8 = undefined;
        var cr = client_in.readerStreaming(io, &crb);
        var cw = client_out.writerStreaming(io, &cwb);
        defer client_out.close(io);

        var pool: WorkerClient = .init(testing.allocator);
        defer pool.deinit(io);
        var diag: []const u8 = "";
        try pool.connectDuplex(a, io, &cr.interface, &cw.interface, .{}, &diag);

        const outcome = try pool.executeRemote(a, io, "fragile", .{ .node_id = "n1" }, null);
        try testing.expect(outcome.failure != null);
        try testing.expect(std.mem.indexOf(u8, outcome.failure.?, "disconnected") != null);
    }
}
