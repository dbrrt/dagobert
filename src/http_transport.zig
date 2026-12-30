//! Pluggable HTTP and environment lookup boundary for network executors.
//!
//! Production runs use `std.http.Client` and `std.c.getenv`; unit tests inject
//! deterministic in-memory transports so tests never touch the network or
//! mutate global process environment variables under ThreadSanitizer.

const std = @import("std");
const builtin = @import("builtin");
const Executor = @import("Executor.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Header = struct {
    name: []const u8,
    value: []const u8,
};

pub const Request = struct {
    method: std.http.Method = .GET,
    url: []const u8,
    headers: []const Header = &.{},
    body: ?[]const u8 = null,
    max_bytes: usize = 4 * 1024 * 1024,
};

pub const Response = struct {
    status: u16,
    body: []const u8,
};

pub const Error = Executor.ExecuteError || error{TransportFailed};

pub const Transport = struct {
    ptr: ?*const anyopaque = null,
    fetchFn: *const fn (
        ptr: ?*const anyopaque,
        arena: Allocator,
        io: Io,
        req: Request,
        diag: *[]const u8,
    ) Error!Response,
    getenvFn: *const fn (ptr: ?*const anyopaque, name: []const u8) ?[]const u8 = systemGetenv,

    pub fn fetch(
        t: Transport,
        arena: Allocator,
        io: Io,
        req: Request,
        diag: *[]const u8,
    ) Error!Response {
        return t.fetchFn(t.ptr, arena, io, req, diag);
    }

    pub fn getenv(t: Transport, name: []const u8) ?[]const u8 {
        return t.getenvFn(t.ptr, name);
    }
};

pub const system: Transport = .{ .fetchFn = systemFetch, .getenvFn = systemGetenv };

fn systemGetenv(_: ?*const anyopaque, name: []const u8) ?[]const u8 {
    if (builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return null;
    if (name.len == 0 or name.len >= 256) return null;
    var buf: [256]u8 = undefined;
    if (std.mem.indexOfScalar(u8, name, 0) != null) return null;
    @memcpy(buf[0..name.len], name);
    buf[name.len] = 0;
    const raw = std.c.getenv(buf[0..name.len :0]) orelse return null;
    return std.mem.span(raw);
}

fn systemFetch(
    _: ?*const anyopaque,
    arena: Allocator,
    io: Io,
    req: Request,
    diag: *[]const u8,
) Error!Response {
    if (builtin.os.tag == .wasi or builtin.os.tag == .freestanding) {
        diag.* = "direct HTTP transport unavailable in WASM; route via a worker";
        return error.TransportFailed;
    }

    const gpa = std.heap.smp_allocator;
    var client: std.http.Client = .{ .allocator = gpa, .io = io };
    defer client.deinit();

    const extra = try arena.alloc(std.http.Header, req.headers.len);
    for (req.headers, extra) |h, *dst| dst.* = .{ .name = h.name, .value = h.value };

    var out: Io.Writer.Allocating = .init(arena);
    errdefer out.deinit();

    const result = client.fetch(.{
        .location = .{ .url = req.url },
        .method = req.method,
        .payload = req.body,
        .extra_headers = extra,
        .response_writer = &out.writer,
    }) catch |err| switch (err) {
        error.Canceled, error.OutOfMemory => |e| return e,
        else => |e| {
            diag.* = try std.fmt.allocPrint(arena, "HTTP request failed: {t}", .{e});
            return error.TransportFailed;
        },
    };

    const bytes = out.written();
    if (bytes.len > req.max_bytes) {
        diag.* = try std.fmt.allocPrint(
            arena,
            "HTTP response ({d} bytes) exceeds max_bytes ({d})",
            .{ bytes.len, req.max_bytes },
        );
        return error.TransportFailed;
    }

    return .{
        .status = @intFromEnum(result.status),
        .body = bytes,
    };
}

/// Resolves header values that use `"env:VAR_NAME"` without exposing raw secrets
/// in workflow YAML files (Constitution Principle V). Rejects literal secret
/// tokens in Authorization/API-key headers.
pub fn resolveHeaderValue(
    arena: Allocator,
    transport: Transport,
    header_name: []const u8,
    raw_value: []const u8,
    diag: *[]const u8,
) error{ InvalidSecret, OutOfMemory }![]const u8 {
    if (std.mem.startsWith(u8, raw_value, "env:")) {
        const var_name = std.mem.trim(u8, raw_value["env:".len..], &std.ascii.whitespace);
        const val = transport.getenv(var_name) orelse {
            diag.* = try std.fmt.allocPrint(arena, "environment variable \"{s}\" is not set", .{var_name});
            return error.InvalidSecret;
        };
        return val;
    }
    if (std.mem.startsWith(u8, raw_value, "Bearer env:")) {
        const var_name = std.mem.trim(u8, raw_value["Bearer env:".len..], &std.ascii.whitespace);
        const val = transport.getenv(var_name) orelse {
            diag.* = try std.fmt.allocPrint(arena, "environment variable \"{s}\" is not set", .{var_name});
            return error.InvalidSecret;
        };
        return std.fmt.allocPrint(arena, "Bearer {s}", .{val});
    }
    if (isSensitiveHeader(header_name)) {
        diag.* = try std.fmt.allocPrint(
            arena,
            "header \"{s}\" must reference an environment variable via \"env:VAR\" or \"Bearer env:VAR\"",
            .{header_name},
        );
        return error.InvalidSecret;
    }
    return raw_value;
}

pub fn isSensitiveHeader(name: []const u8) bool {
    return std.ascii.eqlIgnoreCase(name, "authorization") or
        std.ascii.eqlIgnoreCase(name, "x-api-key") or
        std.ascii.eqlIgnoreCase(name, "api-key") or
        std.ascii.eqlIgnoreCase(name, "proxy-authorization");
}

test "enforces env secret resolution on sensitive headers" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Mock = struct {
        fn fetchFn(_: ?*const anyopaque, _: Allocator, _: Io, _: Request, _: *[]const u8) Error!Response {
            return .{ .status = 200, .body = "ok" };
        }
        fn getenvFn(_: ?*const anyopaque, name: []const u8) ?[]const u8 {
            return if (std.mem.eql(u8, name, "API_TOKEN")) "s3cr3t" else null;
        }
    };
    const transport: Transport = .{ .fetchFn = Mock.fetchFn, .getenvFn = Mock.getenvFn };
    var diag: []const u8 = "";

    try std.testing.expectError(
        error.InvalidSecret,
        resolveHeaderValue(a, transport, "Authorization", "Bearer raw-key-in-yaml", &diag),
    );
    const bearer = try resolveHeaderValue(a, transport, "Authorization", "Bearer env:API_TOKEN", &diag);
    try std.testing.expectEqualStrings("Bearer s3cr3t", bearer);
}
