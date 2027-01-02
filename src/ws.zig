//! RFC 6455 WebSocket HTTP upgrade handshake and frame codec over `Io.Reader`
//! and `Io.Writer`.
//!
//! Uses only Zig's standard library (`Sha1` + `base64`) so browser `WebSocket`
//! clients can talk directly to `dagobert worker` with zero external libraries.

const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
pub const max_handshake_bytes: usize = 8192;
pub const default_max_message_bytes: usize = 16 * 1024 * 1024;

pub const Opcode = enum(u4) {
    continuation = 0x0,
    text = 0x1,
    binary = 0x2,
    close = 0x8,
    ping = 0x9,
    pong = 0xA,
    _,
};

pub const Message = union(enum) {
    text: []const u8,
    binary: []const u8,
    ping: []const u8,
    pong: []const u8,
    close: []const u8,
};

pub const HandshakeError = error{
    InvalidHandshake,
    Unauthorized,
    ForbiddenOrigin,
    EndOfStream,
    ReadFailed,
    WriteFailed,
};

pub const AcceptOptions = struct {
    /// Optional shared bearer secret. Clients may present it via
    /// `Authorization: Bearer <token>` or WebSocket subprotocol `bearer.<token>`.
    expected_token: ?[]const u8 = null,
    /// If non-empty, requires the `Origin` header to match one of these entries.
    allowed_origins: []const []const u8 = &.{},
};

pub const ClientOptions = struct {
    bearer_token: ?[]const u8 = null,
    origin: ?[]const u8 = null,
};

pub const FrameError = error{
    InvalidFrame,
    MessageTooLarge,
    EndOfStream,
    ReadFailed,
    WriteFailed,
    OutOfMemory,
};

/// Computes the 28-byte Base64 `Sec-WebSocket-Accept` value for `client_key`.
pub fn computeAcceptKey(client_key: []const u8) [28]u8 {
    var sha1 = std.crypto.hash.Sha1.init(.{});
    sha1.update(client_key);
    sha1.update(guid);
    var digest: [20]u8 = undefined;
    sha1.final(&digest);

    var encoded: [28]u8 = undefined;
    _ = std.base64.standard.Encoder.encode(&encoded, &digest);
    return encoded;
}

/// Reads a client HTTP Upgrade request from `reader` and writes the `101`
/// WebSocket Upgrade response to `writer`.
pub fn acceptHandshake(reader: *Io.Reader, writer: *Io.Writer) HandshakeError!void {
    return acceptHandshakeOptions(reader, writer, .{});
}

/// Like `acceptHandshake`, enforcing optional bearer token authentication and
/// `Origin` allowlists before upgrading the connection.
pub fn acceptHandshakeOptions(
    reader: *Io.Reader,
    writer: *Io.Writer,
    options: AcceptOptions,
) HandshakeError!void {
    var header_buf: [max_handshake_bytes]u8 = undefined;
    const headers = try readHttpHeaders(reader, &header_buf);

    var lines = std.mem.splitSequence(u8, headers, "\r\n");
    const req_line = lines.next() orelse return error.InvalidHandshake;
    if (!std.mem.startsWith(u8, req_line, "GET ")) return error.InvalidHandshake;

    var has_upgrade = false;
    var client_key: ?[]const u8 = null;
    var auth_bearer: ?[]const u8 = null;
    var proto_bearer: ?[]const u8 = null;
    var wants_v1_proto = false;
    var origin: ?[]const u8 = null;

    while (lines.next()) |line| {
        if (line.len == 0) break;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const name = std.mem.trim(u8, line[0..colon], &std.ascii.whitespace);
        const value = std.mem.trim(u8, line[colon + 1 ..], &std.ascii.whitespace);
        if (std.ascii.eqlIgnoreCase(name, "upgrade")) {
            if (std.ascii.indexOfIgnoreCase(value, "websocket") != null) has_upgrade = true;
        } else if (std.ascii.eqlIgnoreCase(name, "sec-websocket-key")) {
            if (value.len > 0) client_key = value;
        } else if (std.ascii.eqlIgnoreCase(name, "authorization")) {
            if (value.len > 7 and std.ascii.startsWithIgnoreCase(value, "Bearer ")) {
                auth_bearer = std.mem.trim(u8, value[7..], &std.ascii.whitespace);
            }
        } else if (std.ascii.eqlIgnoreCase(name, "sec-websocket-protocol")) {
            var it = std.mem.splitScalar(u8, value, ',');
            while (it.next()) |raw_p| {
                const p = std.mem.trim(u8, raw_p, &std.ascii.whitespace);
                if (std.mem.eql(u8, p, "dagobert.v1")) {
                    wants_v1_proto = true;
                } else if (std.mem.startsWith(u8, p, "bearer.") and p.len > "bearer.".len) {
                    proto_bearer = p["bearer.".len..];
                }
            }
        } else if (std.ascii.eqlIgnoreCase(name, "origin")) {
            origin = value;
        }
    }
    if (!has_upgrade or client_key == null) return error.InvalidHandshake;

    if (options.allowed_origins.len > 0) {
        const got_origin = origin orelse {
            try writeHttpError(writer, "403 Forbidden");
            return error.ForbiddenOrigin;
        };
        var allowed = false;
        for (options.allowed_origins) |candidate| {
            if (std.ascii.eqlIgnoreCase(got_origin, candidate)) {
                allowed = true;
                break;
            }
        }
        if (!allowed) {
            try writeHttpError(writer, "403 Forbidden");
            return error.ForbiddenOrigin;
        }
    }

    if (options.expected_token) |expected| {
        const candidate = auth_bearer orelse proto_bearer orelse {
            try writeHttpError(writer, "401 Unauthorized");
            return error.Unauthorized;
        };
        if (!constantTimeEql(candidate, expected)) {
            try writeHttpError(writer, "401 Unauthorized");
            return error.Unauthorized;
        }
    }

    const accept = computeAcceptKey(client_key.?);
    if (wants_v1_proto) {
        try writer.print(
            "HTTP/1.1 101 Switching Protocols\r\n" ++
                "Upgrade: websocket\r\n" ++
                "Connection: Upgrade\r\n" ++
                "Sec-WebSocket-Accept: {s}\r\n" ++
                "Sec-WebSocket-Protocol: dagobert.v1\r\n\r\n",
            .{accept},
        );
    } else {
        try writer.print(
            "HTTP/1.1 101 Switching Protocols\r\n" ++
                "Upgrade: websocket\r\n" ++
                "Connection: Upgrade\r\n" ++
                "Sec-WebSocket-Accept: {s}\r\n\r\n",
            .{accept},
        );
    }
    try writer.flush();
}

fn writeHttpError(writer: *Io.Writer, status: []const u8) error{WriteFailed}!void {
    try writer.print(
        "HTTP/1.1 {s}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        .{status},
    );
    try writer.flush();
}

fn constantTimeEql(a: []const u8, b: []const u8) bool {
    var diff: u8 = if (a.len == b.len) 0 else 1;
    const n = @min(a.len, b.len);
    for (0..n) |i| {
        diff |= a[i] ^ b[i];
    }
    return diff == 0;
}

fn hasCrLf(s: []const u8) bool {
    return std.mem.indexOfAny(u8, s, "\r\n") != null;
}

/// Performs the client side of an HTTP WebSocket Upgrade handshake.
pub fn clientHandshake(reader: *Io.Reader, writer: *Io.Writer, host: []const u8, path: []const u8) HandshakeError!void {
    return clientHandshakeOptions(reader, writer, host, path, .{});
}

/// Performs the client side of an HTTP WebSocket Upgrade handshake with
/// optional bearer authentication and `Origin` header.
pub fn clientHandshakeOptions(
    reader: *Io.Reader,
    writer: *Io.Writer,
    host: []const u8,
    path: []const u8,
    options: ClientOptions,
) HandshakeError!void {
    if (hasCrLf(host) or hasCrLf(path)) return error.InvalidHandshake;
    if (options.bearer_token) |tok| if (hasCrLf(tok)) return error.InvalidHandshake;
    if (options.origin) |orig| if (hasCrLf(orig)) return error.InvalidHandshake;

    const key = "dGhlIHNhbXBsZSBub25jZQ==";
    const req_path = if (path.len > 0) path else "/";
    try writer.print(
        "GET {s} HTTP/1.1\r\n" ++
            "Host: {s}\r\n" ++
            "Upgrade: websocket\r\n" ++
            "Connection: Upgrade\r\n" ++
            "Sec-WebSocket-Key: {s}\r\n" ++
            "Sec-WebSocket-Version: 13\r\n",
        .{ req_path, host, key },
    );
    if (options.bearer_token) |tok| {
        try writer.print("Authorization: Bearer {s}\r\n", .{tok});
    }
    if (options.origin) |orig| {
        try writer.print("Origin: {s}\r\n", .{orig});
    }
    try writer.writeAll("\r\n");
    try writer.flush();

    var header_buf: [max_handshake_bytes]u8 = undefined;
    const headers = try readHttpHeaders(reader, &header_buf);
    var lines = std.mem.splitSequence(u8, headers, "\r\n");
    const status_line = lines.next() orelse return error.InvalidHandshake;
    if (std.mem.startsWith(u8, status_line, "HTTP/1.1 401")) return error.Unauthorized;
    if (std.mem.startsWith(u8, status_line, "HTTP/1.1 403")) return error.ForbiddenOrigin;
    if (!std.mem.startsWith(u8, status_line, "HTTP/1.1 101")) return error.InvalidHandshake;

    const expected = computeAcceptKey(key);
    var accepted = false;
    while (lines.next()) |line| {
        if (line.len == 0) break;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const name = std.mem.trim(u8, line[0..colon], &std.ascii.whitespace);
        const value = std.mem.trim(u8, line[colon + 1 ..], &std.ascii.whitespace);
        if (std.ascii.eqlIgnoreCase(name, "sec-websocket-accept") and std.mem.eql(u8, value, &expected)) {
            accepted = true;
        }
    }
    if (!accepted) return error.InvalidHandshake;
}

fn readHttpHeaders(reader: *Io.Reader, buf: []u8) HandshakeError![]const u8 {
    var len: usize = 0;
    while (len < buf.len) {
        const byte = reader.takeByte() catch |err| switch (err) {
            error.EndOfStream => return error.EndOfStream,
            error.ReadFailed => return error.ReadFailed,
        };
        buf[len] = byte;
        len += 1;
        if (len >= 4 and std.mem.eql(u8, buf[len - 4 .. len], "\r\n\r\n")) {
            return buf[0..len];
        }
    }
    return error.InvalidHandshake;
}

/// Reads one complete WebSocket message (reassembling fragments if needed).
/// Control frames (`ping`, `pong`, `close`) are returned immediately even if
/// encountered standalone.
pub fn readMessage(
    arena: Allocator,
    reader: *Io.Reader,
    max_bytes: usize,
) FrameError!Message {
    var assembled: std.ArrayList(u8) = .empty;
    var msg_opcode: ?Opcode = null;

    while (true) {
        var hdr: [2]u8 = undefined;
        try readExact(reader, &hdr);

        const fin = (hdr[0] & 0x80) != 0;
        if ((hdr[0] & 0x70) != 0) return error.InvalidFrame; // RSV bits unsupported.
        const opcode: Opcode = @enumFromInt(@as(u4, @truncate(hdr[0] & 0x0F)));
        const masked = (hdr[1] & 0x80) != 0;
        const len7: u8 = hdr[1] & 0x7F;

        const payload_len: usize = switch (len7) {
            126 => blk: {
                var ext: [2]u8 = undefined;
                try readExact(reader, &ext);
                break :blk std.mem.readInt(u16, &ext, .big);
            },
            127 => blk: {
                var ext: [8]u8 = undefined;
                try readExact(reader, &ext);
                const raw = std.mem.readInt(u64, &ext, .big);
                if (raw > max_bytes) return error.MessageTooLarge;
                break :blk @intCast(raw);
            },
            else => len7,
        };

        const is_control = (@intFromEnum(opcode) & 0x8) != 0;
        if (is_control and (!fin or payload_len > 125)) return error.InvalidFrame;
        if (assembled.items.len + payload_len > max_bytes) return error.MessageTooLarge;

        var mask_key: [4]u8 = .{ 0, 0, 0, 0 };
        if (masked) try readExact(reader, &mask_key);

        if (is_control) {
            const ctrl = try arena.alloc(u8, payload_len);
            try readExact(reader, ctrl);
            if (masked) applyMask(ctrl, mask_key);
            return switch (opcode) {
                .ping => .{ .ping = ctrl },
                .pong => .{ .pong = ctrl },
                .close => .{ .close = ctrl },
                else => error.InvalidFrame,
            };
        }

        switch (opcode) {
            .text, .binary => {
                if (msg_opcode != null) return error.InvalidFrame;
                msg_opcode = opcode;
            },
            .continuation => {
                if (msg_opcode == null) return error.InvalidFrame;
            },
            else => return error.InvalidFrame,
        }

        const start = assembled.items.len;
        try assembled.resize(arena, start + payload_len);
        const chunk = assembled.items[start..];
        try readExact(reader, chunk);
        if (masked) applyMask(chunk, mask_key);

        if (fin) {
            return switch (msg_opcode.?) {
                .text => .{ .text = assembled.items },
                .binary => .{ .binary = assembled.items },
                else => unreachable,
            };
        }
    }
}

/// Writes a single unmasked server frame or masked client frame and flushes.
pub fn writeFrame(
    writer: *Io.Writer,
    opcode: Opcode,
    payload: []const u8,
    mask: ?[4]u8,
) error{WriteFailed}!void {
    var hdr: [14]u8 = undefined;
    hdr[0] = 0x80 | @as(u8, @intFromEnum(opcode));
    const mask_bit: u8 = if (mask != null) 0x80 else 0x00;
    var hdr_len: usize = 2;

    if (payload.len < 126) {
        hdr[1] = mask_bit | @as(u8, @intCast(payload.len));
    } else if (payload.len <= std.math.maxInt(u16)) {
        hdr[1] = mask_bit | 126;
        std.mem.writeInt(u16, hdr[2..4], @intCast(payload.len), .big);
        hdr_len = 4;
    } else {
        hdr[1] = mask_bit | 127;
        std.mem.writeInt(u64, hdr[2..10], payload.len, .big);
        hdr_len = 10;
    }

    if (mask) |m| {
        @memcpy(hdr[hdr_len .. hdr_len + 4], &m);
        hdr_len += 4;
    }
    try writer.writeAll(hdr[0..hdr_len]);

    if (mask) |m| {
        var i: usize = 0;
        var chunk: [256]u8 = undefined;
        while (i < payload.len) {
            const n = @min(chunk.len, payload.len - i);
            for (0..n) |k| {
                chunk[k] = payload[i + k] ^ m[(i + k) & 3];
            }
            try writer.writeAll(chunk[0..n]);
            i += n;
        }
    } else if (payload.len > 0) {
        try writer.writeAll(payload);
    }
    try writer.flush();
}

pub fn writeServerText(writer: *Io.Writer, text: []const u8) error{WriteFailed}!void {
    return writeFrame(writer, .text, text, null);
}

pub fn writeClientText(writer: *Io.Writer, text: []const u8) error{WriteFailed}!void {
    // Deterministic non-zero mask suitable for non-browser internal clients/tests.
    return writeFrame(writer, .text, text, .{ 0x37, 0xFA, 0x21, 0x3D });
}

fn readExact(reader: *Io.Reader, dst: []u8) FrameError!void {
    reader.readSliceAll(dst) catch |err| return switch (err) {
        error.EndOfStream => error.EndOfStream,
        error.ReadFailed => error.ReadFailed,
    };
}

fn applyMask(bytes: []u8, key: [4]u8) void {
    for (bytes, 0..) |*b, i| b.* ^= key[i & 3];
}

const testing = std.testing;

test "computes RFC 6455 test vector accept key and round-trips masked and extended frames" {
    // Official RFC 6455 Section 4.2.2 example key & accept digest.
    const accept = computeAcceptKey("dGhlIHNhbXBsZSBub25jZQ==");
    try testing.expectEqualStrings("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", &accept);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var wire: [1024]u8 = undefined;
    var writer: Io.Writer = .fixed(&wire);

    // 16-bit extended masked client frame (>125 bytes).
    const big = "x" ** 300;
    try writeClientText(&writer, big);
    try writeServerText(&writer, "short");

    var reader: Io.Reader = .fixed(writer.buffered());
    const m1 = try readMessage(a, &reader, default_max_message_bytes);
    try testing.expectEqualStrings(big, m1.text);
    const m2 = try readMessage(a, &reader, default_max_message_bytes);
    try testing.expectEqualStrings("short", m2.text);
}

test "completes full HTTP upgrade handshake in memory" {
    var req_buf: [512]u8 = undefined;
    var req_writer: Io.Writer = .fixed(&req_buf);
    try req_writer.writeAll(
        "GET / HTTP/1.1\r\n" ++
            "Host: 127.0.0.1:7070\r\n" ++
            "Upgrade: websocket\r\n" ++
            "Connection: Upgrade\r\n" ++
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
    );

    var req_reader: Io.Reader = .fixed(req_writer.buffered());
    var resp_buf: [512]u8 = undefined;
    var resp_writer: Io.Writer = .fixed(&resp_buf);
    try acceptHandshake(&req_reader, &resp_writer);
    try testing.expect(std.mem.indexOf(u8, resp_writer.buffered(), "101 Switching Protocols") != null);
    try testing.expect(std.mem.indexOf(u8, resp_writer.buffered(), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != null);
}

test "enforces bearer token authentication and origin allowlists in handshake" {
    // 1. Missing token -> 401 Unauthorized.
    {
        var req_buf: [512]u8 = undefined;
        var req_writer: Io.Writer = .fixed(&req_buf);
        try req_writer.writeAll(
            "GET / HTTP/1.1\r\n" ++
                "Host: 127.0.0.1:7070\r\n" ++
                "Upgrade: websocket\r\n" ++
                "Connection: Upgrade\r\n" ++
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        );
        var req_reader: Io.Reader = .fixed(req_writer.buffered());
        var resp_buf: [512]u8 = undefined;
        var resp_writer: Io.Writer = .fixed(&resp_buf);
        try testing.expectError(error.Unauthorized, acceptHandshakeOptions(
            &req_reader,
            &resp_writer,
            .{ .expected_token = "s3cr3t" },
        ));
        try testing.expect(std.mem.indexOf(u8, resp_writer.buffered(), "401 Unauthorized") != null);
    }

    // 2. Wrong token via Authorization header -> 401 Unauthorized.
    {
        var req_buf: [512]u8 = undefined;
        var req_writer: Io.Writer = .fixed(&req_buf);
        try req_writer.writeAll(
            "GET / HTTP/1.1\r\n" ++
                "Host: 127.0.0.1:7070\r\n" ++
                "Upgrade: websocket\r\n" ++
                "Connection: Upgrade\r\n" ++
                "Authorization: Bearer wrong\r\n" ++
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        );
        var req_reader: Io.Reader = .fixed(req_writer.buffered());
        var resp_buf: [512]u8 = undefined;
        var resp_writer: Io.Writer = .fixed(&resp_buf);
        try testing.expectError(error.Unauthorized, acceptHandshakeOptions(
            &req_reader,
            &resp_writer,
            .{ .expected_token = "s3cr3t" },
        ));
    }

    // 3. Browser subprotocol bearer.<token> + allowed Origin -> 101 Switching Protocols.
    {
        var req_buf: [512]u8 = undefined;
        var req_writer: Io.Writer = .fixed(&req_buf);
        try req_writer.writeAll(
            "GET / HTTP/1.1\r\n" ++
                "Host: 127.0.0.1:7070\r\n" ++
                "Upgrade: websocket\r\n" ++
                "Connection: Upgrade\r\n" ++
                "Origin: http://localhost:8080\r\n" ++
                "Sec-WebSocket-Protocol: dagobert.v1, bearer.s3cr3t\r\n" ++
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        );
        var req_reader: Io.Reader = .fixed(req_writer.buffered());
        var resp_buf: [512]u8 = undefined;
        var resp_writer: Io.Writer = .fixed(&resp_buf);
        try acceptHandshakeOptions(&req_reader, &resp_writer, .{
            .expected_token = "s3cr3t",
            .allowed_origins = &.{"http://localhost:8080"},
        });
        try testing.expect(std.mem.indexOf(u8, resp_writer.buffered(), "101 Switching Protocols") != null);
        try testing.expect(std.mem.indexOf(u8, resp_writer.buffered(), "Sec-WebSocket-Protocol: dagobert.v1") != null);
    }

    // 4. Disallowed Origin -> 403 Forbidden.
    {
        var req_buf: [512]u8 = undefined;
        var req_writer: Io.Writer = .fixed(&req_buf);
        try req_writer.writeAll(
            "GET / HTTP/1.1\r\n" ++
                "Host: 127.0.0.1:7070\r\n" ++
                "Upgrade: websocket\r\n" ++
                "Connection: Upgrade\r\n" ++
                "Origin: https://evil.example\r\n" ++
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        );
        var req_reader: Io.Reader = .fixed(req_writer.buffered());
        var resp_buf: [512]u8 = undefined;
        var resp_writer: Io.Writer = .fixed(&resp_buf);
        try testing.expectError(error.ForbiddenOrigin, acceptHandshakeOptions(&req_reader, &resp_writer, .{
            .allowed_origins = &.{"http://localhost:8080"},
        }));
        try testing.expect(std.mem.indexOf(u8, resp_writer.buffered(), "403 Forbidden") != null);
    }

    // 5. clientHandshakeOptions surfaces error.Unauthorized on 401 response.
    {
        var c2s_buf: [512]u8 = undefined;
        var c2s_writer: Io.Writer = .fixed(&c2s_buf);
        const s2c = "HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n";
        var s2c_reader: Io.Reader = .fixed(s2c);
        try testing.expectError(error.Unauthorized, clientHandshakeOptions(
            &s2c_reader,
            &c2s_writer,
            "127.0.0.1:7070",
            "/",
            .{ .bearer_token = "bad" },
        ));
        try testing.expect(std.mem.indexOf(u8, c2s_writer.buffered(), "Authorization: Bearer bad\r\n") != null);
    }
}
