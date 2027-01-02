//! Performs HTTP/HTTPS requests with strict configuration validation and
//! environment-referenced secrets.
//!
//! Sensitive headers (`Authorization`, `X-Api-Key`, `Api-Key`) must reference
//! environment variables via `env:VAR` or `Bearer env:VAR` so secrets never
//! appear in workflow files.

const std = @import("std");
const Executor = @import("../Executor.zig");
const http_transport = @import("../http_transport.zig");
const template = @import("template.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const executor = withTransport(http_transport.system);

pub fn withTransport(transport: http_transport.Transport) Executor {
    const Holder = struct {
        fn check(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
            return validateConfig(arena, with);
        }
    };
    _ = Holder;
    return .{
        .ptr = transport.ptr,
        .vtable = switch (transport.fetchFn == http_transport.system.fetchFn and transport.getenvFn == http_transport.system.getenvFn) {
            true => &default_vtable,
            false => @panic("use Custom(transport) for non-system transports"),
        },
    };
}

/// Binds a custom `*const http_transport.Transport` (used by offline unit tests).
pub fn custom(transport: *const http_transport.Transport) Executor {
    return .{ .ptr = transport, .vtable = &custom_vtable };
}

const default_vtable: Executor.VTable = .{
    .validate = validateVTable,
    .validateReferences = validateReferencesVTable,
    .execute = executeSystem,
};

const custom_vtable: Executor.VTable = .{
    .validate = validateVTable,
    .validateReferences = validateReferencesVTable,
    .execute = executeCustom,
};

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        const known = std.mem.eql(u8, key, "url") or
            std.mem.eql(u8, key, "method") or
            std.mem.eql(u8, key, "headers") or
            std.mem.eql(u8, key, "body") or
            std.mem.eql(u8, key, "max_bytes");
        if (!known) return try std.fmt.allocPrint(arena, "http: unknown option \"{s}\"", .{key});
    }

    const url = with.get("url") orelse return "http: \"url\" is required";
    if (url != .string or (!std.mem.startsWith(u8, url.string, "http://") and !std.mem.startsWith(u8, url.string, "https://"))) {
        return "http: \"url\" must start with \"http://\" or \"https://\"";
    }
    if (try validateTemplateText(arena, url.string)) |problem| return problem;

    if (with.get("method")) |m| {
        if (m != .string or parseMethod(m.string) == null) {
            return "http: \"method\" must be GET, POST, PUT, PATCH, DELETE, or HEAD";
        }
    }
    if (with.get("headers")) |hdrs| {
        if (hdrs != .object) return "http: \"headers\" must be a mapping";
        for (hdrs.object.keys()) |k| {
            const v = hdrs.object.get(k).?;
            if (v != .string) return try std.fmt.allocPrint(arena, "http: header \"{s}\" must be a string", .{k});
            if (http_transport.isSensitiveHeader(k)) {
                const ok = checkEnvRef(v.string, "env:") or checkEnvRef(v.string, "Bearer env:");
                if (!ok) return try std.fmt.allocPrint(
                    arena,
                    "http: header \"{s}\" must reference an environment variable via \"env:VAR\" or \"Bearer env:VAR\"",
                    .{k},
                );
            }
        }
    }
    if (with.get("body")) |b| {
        if (b != .string) return "http: \"body\" must be a string";
        if (try validateTemplateText(arena, b.string)) |problem| return problem;
    }
    if (with.get("max_bytes")) |mb| {
        if (mb != .integer or mb.integer <= 0 or mb.integer > 64 * 1024 * 1024) {
            return "http: \"max_bytes\" must be an integer between 1 and 67108864";
        }
    }
    return null;
}

fn checkEnvRef(value: []const u8, prefix: []const u8) bool {
    if (!std.mem.startsWith(u8, value, prefix)) return false;
    return std.mem.trim(u8, value[prefix.len..], &std.ascii.whitespace).len > 0;
}

fn validateTemplateText(arena: Allocator, text: []const u8) Allocator.Error!?[]const u8 {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    return template.validateConfig(arena, m);
}

fn renderText(
    arena: Allocator,
    text: []const u8,
    inputs: []const Executor.Input,
    workflow_inputs: []const Executor.Input,
) Allocator.Error!Executor.Outcome {
    return template.renderText(arena, text, inputs, workflow_inputs);
}

fn parseMethod(s: []const u8) ?std.http.Method {
    if (std.mem.eql(u8, s, "GET")) return .GET;
    if (std.mem.eql(u8, s, "POST")) return .POST;
    if (std.mem.eql(u8, s, "PUT")) return .PUT;
    if (std.mem.eql(u8, s, "PATCH")) return .PATCH;
    if (std.mem.eql(u8, s, "DELETE")) return .DELETE;
    if (std.mem.eql(u8, s, "HEAD")) return .HEAD;
    return null;
}

/// Checks upfront that the placeholders in this node's options can be resolved.
pub fn validateConfigReferences(arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    return template.validateOptionReferences(arena, with, &.{ "url", "body" }, refs);
}

fn validateReferencesVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    return validateConfigReferences(arena, with, refs);
}

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn executeSystem(_: ?*const anyopaque, arena: Allocator, io: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    return runWith(http_transport.system, arena, io, request);
}

fn executeCustom(ptr: ?*const anyopaque, arena: Allocator, io: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    const t: *const http_transport.Transport = @ptrCast(@alignCast(ptr.?));
    return runWith(t.*, arena, io, request);
}

fn runWith(
    transport: http_transport.Transport,
    arena: Allocator,
    io: Io,
    request: Executor.Request,
) Executor.ExecuteError!Executor.Outcome {
    const url_rendered = try renderText(arena, request.with.get("url").?.string, request.inputs, request.workflow_inputs);
    if (url_rendered.failure) |msg| return .{ .failure = msg };

    const method: std.http.Method = if (request.with.get("method")) |m| parseMethod(m.string).? else .GET;
    const max_bytes: usize = if (request.with.get("max_bytes")) |mb| @intCast(mb.integer) else 4 * 1024 * 1024;

    const body: ?[]const u8 = body: {
        if (request.with.get("body")) |b| {
            const rendered = try renderText(arena, b.string, request.inputs, request.workflow_inputs);
            if (rendered.failure) |msg| return .{ .failure = msg };
            break :body rendered.output;
        }
        if (method == .POST or method == .PUT or method == .PATCH) {
            if (request.inputs.len > 0) {
                var obj: std.json.ObjectMap = .empty;
                for (request.inputs) |in| try obj.put(arena, in.node, .{ .string = in.output });
                break :body try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = obj }, .{});
            }
        }
        break :body null;
    };

    var headers_list: std.ArrayList(http_transport.Header) = .empty;
    var diag: []const u8 = "";
    if (request.with.get("headers")) |hdrs| {
        for (hdrs.object.keys()) |k| {
            const raw_v = hdrs.object.get(k).?.string;
            const resolved = http_transport.resolveHeaderValue(arena, transport, k, raw_v, &diag) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.InvalidSecret => return .{ .failure = diag },
            };
            try headers_list.append(arena, .{ .name = k, .value = resolved });
        }
    }

    const resp = transport.fetch(arena, io, .{
        .method = method,
        .url = url_rendered.output,
        .headers = headers_list.items,
        .body = body,
        .max_bytes = max_bytes,
    }, &diag) catch |err| switch (err) {
        error.Canceled, error.OutOfMemory => |e| return e,
        error.TransportFailed => return .{ .failure = diag },
    };

    if (resp.status < 200 or resp.status >= 300) {
        const snippet = std.mem.trim(u8, resp.body[0..@min(resp.body.len, 256)], &std.ascii.whitespace);
        return .{
            .output = resp.body,
            .failure = if (snippet.len > 0)
                try std.fmt.allocPrint(arena, "HTTP {d}: {s}", .{ resp.status, snippet })
            else
                try std.fmt.allocPrint(arena, "HTTP {d}", .{resp.status}),
        };
    }
    return .{ .output = resp.body };
}

const testing = std.testing;

test "executes HTTP requests via mock transport with env secrets and reports status failures" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const MockState = struct {
        last_auth: []const u8 = "",
        last_body: []const u8 = "",
        status: u16 = 200,

        fn fetchFn(ptr: ?*const anyopaque, alloc: Allocator, _: Io, req: http_transport.Request, _: *[]const u8) http_transport.Error!http_transport.Response {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr.?)));
            for (req.headers) |h| {
                if (std.ascii.eqlIgnoreCase(h.name, "authorization")) self.last_auth = try alloc.dupe(u8, h.value);
            }
            if (req.body) |b| self.last_body = try alloc.dupe(u8, b);
            return .{ .status = self.status, .body = "{\"ok\":true}" };
        }

        fn getenvFn(_: ?*const anyopaque, name: []const u8) ?[]const u8 {
            return if (std.mem.eql(u8, name, "SERVICE_KEY")) "tok_123" else null;
        }
    };

    var state: MockState = .{};
    const transport: http_transport.Transport = .{
        .ptr = &state,
        .fetchFn = MockState.fetchFn,
        .getenvFn = MockState.getenvFn,
    };
    const exec = custom(&transport);

    var hdrs: std.json.ObjectMap = .empty;
    try hdrs.put(a, "Authorization", .{ .string = "Bearer env:SERVICE_KEY" });
    var with: std.json.ObjectMap = .empty;
    try with.put(a, "url", .{ .string = "https://api.example.test/v1/{{inputs.org}}/{{id}}" });
    try with.put(a, "method", .{ .string = "POST" });
    try with.put(a, "headers", .{ .object = hdrs });
    try with.put(a, "body", .{ .string = "payload={{id}}:{{inputs.org}}" });

    try testing.expectEqual(null, try exec.validate(a, with));
    const ok = try exec.execute(a, testing.io, .{
        .node_id = "call",
        .with = with,
        .inputs = &.{.{ .node = "id", .output = "42" }},
        .workflow_inputs = &.{.{ .node = "org", .output = "acme" }},
    });
    try testing.expectEqual(null, ok.failure);
    try testing.expectEqualStrings("{\"ok\":true}", ok.output);
    try testing.expectEqualStrings("Bearer tok_123", state.last_auth);
    try testing.expectEqualStrings("payload=42:acme", state.last_body);

    state.status = 503;
    const fail = try exec.execute(a, testing.io, .{
        .node_id = "call",
        .with = with,
        .inputs = &.{.{ .node = "id", .output = "42" }},
        .workflow_inputs = &.{.{ .node = "org", .output = "acme" }},
    });
    try testing.expect(std.mem.indexOf(u8, fail.failure.?, "HTTP 503") != null);

    // Rejects literal secret in Authorization header during validate!
    var leak_hdrs: std.json.ObjectMap = .empty;
    try leak_hdrs.put(a, "Authorization", .{ .string = "Bearer sk-literal" });
    var leak_with: std.json.ObjectMap = .empty;
    try leak_with.put(a, "url", .{ .string = "https://api.example.test" });
    try leak_with.put(a, "headers", .{ .object = leak_hdrs });
    try testing.expect(try exec.validate(a, leak_with) != null);
}
