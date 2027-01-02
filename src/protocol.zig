//! Bidirectional wire protocol between Dagobert orchestrators (browser WASM or
//! native) and low-latency task workers (Web Workers or WebSocket servers).
//!
//! Pure Zig with no OS or `std.Io` dependencies so it compiles identically on
//! native and `wasm32` targets.

const std = @import("std");
const Executor = @import("Executor.zig");
const Allocator = std.mem.Allocator;

pub const protocol_version: u32 = 1;

pub const Submit = struct {
    id: []const u8,
    node_id: []const u8,
    node_type: []const u8,
    timeout_ms: ?u64 = null,
    with: std.json.ObjectMap = .empty,
    inputs: []const Executor.Input = &.{},
    workflow_inputs: []const Executor.Input = &.{},
};

pub const ClientMessage = union(enum) {
    hello: struct { protocol: u32 = protocol_version },
    submit: Submit,
    cancel: struct { id: []const u8 },
    ping: struct { ts: i64 = 0 },
};

pub const Ready = struct {
    protocol: u32 = protocol_version,
    capabilities: []const []const u8,
    concurrency: usize,
};

pub const ResultPayload = struct {
    id: []const u8,
    output: []const u8 = "",
    failure: ?[]const u8 = null,
    usage: Executor.Usage = .{},
    duration_ms: u64 = 0,
};

pub const ServerMessage = union(enum) {
    ready: Ready,
    ack: struct { id: []const u8 },
    chunk: struct { id: []const u8, delta: []const u8 },
    result: ResultPayload,
    err: struct { id: ?[]const u8 = null, message: []const u8 },
    pong: struct { ts: i64 = 0 },
};

pub const Error = error{ InvalidMessage, OutOfMemory };

pub fn encodeClient(arena: Allocator, msg: ClientMessage) Allocator.Error![]const u8 {
    var out: std.Io.Writer.Allocating = .init(arena);
    var jw: std.json.Stringify = .{ .writer = &out.writer };
    writeClientJson(&jw, msg) catch return error.OutOfMemory;
    return out.written();
}

pub fn encodeServer(arena: Allocator, msg: ServerMessage) Allocator.Error![]const u8 {
    var out: std.Io.Writer.Allocating = .init(arena);
    var jw: std.json.Stringify = .{ .writer = &out.writer };
    writeServerJson(&jw, msg) catch return error.OutOfMemory;
    return out.written();
}

fn writeClientJson(jw: *std.json.Stringify, msg: ClientMessage) !void {
    try jw.beginObject();
    switch (msg) {
        .hello => |h| {
            try jw.objectField("type");
            try jw.write("hello");
            try jw.objectField("protocol");
            try jw.write(h.protocol);
        },
        .submit => |s| {
            try jw.objectField("type");
            try jw.write("submit");
            try jw.objectField("id");
            try jw.write(s.id);
            try jw.objectField("node_id");
            try jw.write(s.node_id);
            try jw.objectField("node_type");
            try jw.write(s.node_type);
            if (s.timeout_ms) |tms| {
                try jw.objectField("timeout_ms");
                try jw.write(tms);
            }
            try jw.objectField("with");
            try jw.write(std.json.Value{ .object = s.with });
            try jw.objectField("inputs");
            try jw.beginArray();
            for (s.inputs) |in| {
                try jw.beginObject();
                try jw.objectField("node");
                try jw.write(in.node);
                try jw.objectField("output");
                try jw.write(in.output);
                try jw.endObject();
            }
            try jw.endArray();
            if (s.workflow_inputs.len > 0) {
                try jw.objectField("workflow_inputs");
                try jw.beginArray();
                for (s.workflow_inputs) |wi| {
                    try jw.beginObject();
                    try jw.objectField("node");
                    try jw.write(wi.node);
                    try jw.objectField("output");
                    try jw.write(wi.output);
                    try jw.endObject();
                }
                try jw.endArray();
            }
        },
        .cancel => |c| {
            try jw.objectField("type");
            try jw.write("cancel");
            try jw.objectField("id");
            try jw.write(c.id);
        },
        .ping => |p| {
            try jw.objectField("type");
            try jw.write("ping");
            try jw.objectField("ts");
            try jw.write(p.ts);
        },
    }
    try jw.endObject();
}

fn writeServerJson(jw: *std.json.Stringify, msg: ServerMessage) !void {
    try jw.beginObject();
    switch (msg) {
        .ready => |r| {
            try jw.objectField("type");
            try jw.write("ready");
            try jw.objectField("protocol");
            try jw.write(r.protocol);
            try jw.objectField("capabilities");
            try jw.write(r.capabilities);
            try jw.objectField("concurrency");
            try jw.write(r.concurrency);
        },
        .ack => |a| {
            try jw.objectField("type");
            try jw.write("ack");
            try jw.objectField("id");
            try jw.write(a.id);
        },
        .chunk => |c| {
            try jw.objectField("type");
            try jw.write("chunk");
            try jw.objectField("id");
            try jw.write(c.id);
            try jw.objectField("delta");
            try jw.write(c.delta);
        },
        .result => |r| {
            try jw.objectField("type");
            try jw.write("result");
            try jw.objectField("id");
            try jw.write(r.id);
            if (r.output.len > 0) {
                try jw.objectField("output");
                try jw.write(r.output);
            }
            if (r.failure) |f| {
                try jw.objectField("failure");
                try jw.write(f);
            }
            if (!r.usage.isEmpty()) {
                try jw.objectField("usage");
                try jw.write(r.usage);
            }
            try jw.objectField("duration_ms");
            try jw.write(r.duration_ms);
        },
        .err => |e| {
            try jw.objectField("type");
            try jw.write("error");
            if (e.id) |id| {
                try jw.objectField("id");
                try jw.write(id);
            }
            try jw.objectField("message");
            try jw.write(e.message);
        },
        .pong => |p| {
            try jw.objectField("type");
            try jw.write("pong");
            try jw.objectField("ts");
            try jw.write(p.ts);
        },
    }
    try jw.endObject();
}

pub fn decodeClient(arena: Allocator, bytes: []const u8, diag: *[]const u8) Error!ClientMessage {
    const obj = try parseObjectRoot(arena, bytes, diag);
    const kind = try requireString(obj, "type", false, diag);

    if (std.mem.eql(u8, kind, "hello")) {
        try allowOnly(arena, obj, &.{ "type", "protocol" }, diag);
        const proto: u32 = if (obj.get("protocol")) |v| try requireU32(v, "protocol", diag) else protocol_version;
        if (proto != protocol_version) {
            diag.* = try std.fmt.allocPrint(arena, "unsupported protocol version {d}", .{proto});
            return error.InvalidMessage;
        }
        return .{ .hello = .{ .protocol = proto } };
    }
    if (std.mem.eql(u8, kind, "submit")) {
        try allowOnly(arena, obj, &.{ "type", "id", "node_id", "node_type", "timeout_ms", "with", "inputs", "workflow_inputs" }, diag);
        const id = try requireString(obj, "id", false, diag);
        const node_id = try requireString(obj, "node_id", false, diag);
        const node_type = try requireString(obj, "node_type", false, diag);
        const timeout_ms: ?u64 = if (obj.get("timeout_ms")) |tv| switch (tv) {
            .null => null,
            .integer => |i| blk: {
                if (i <= 0) return fail(diag, "\"timeout_ms\" must be a positive integer");
                break :blk @intCast(i);
            },
            else => return fail(diag, "\"timeout_ms\" must be a positive integer"),
        } else null;
        const with_map: std.json.ObjectMap = if (obj.get("with")) |w| switch (w) {
            .object => |m| m,
            .null => .empty,
            else => return fail(diag, "\"with\" must be an object"),
        } else .empty;

        const inputs = try parseInputArray(arena, obj.get("inputs"), "inputs", diag);
        const workflow_inputs = try parseInputArray(arena, obj.get("workflow_inputs"), "workflow_inputs", diag);

        return .{ .submit = .{
            .id = id,
            .node_id = node_id,
            .node_type = node_type,
            .timeout_ms = timeout_ms,
            .with = with_map,
            .inputs = inputs,
            .workflow_inputs = workflow_inputs,
        } };
    }
    if (std.mem.eql(u8, kind, "cancel")) {
        try allowOnly(arena, obj, &.{ "type", "id" }, diag);
        return .{ .cancel = .{ .id = try requireString(obj, "id", false, diag) } };
    }
    if (std.mem.eql(u8, kind, "ping")) {
        try allowOnly(arena, obj, &.{ "type", "ts" }, diag);
        const ts: i64 = if (obj.get("ts")) |v| switch (v) {
            .integer => |i| i,
            else => return fail(diag, "\"ts\" must be an integer"),
        } else 0;
        return .{ .ping = .{ .ts = ts } };
    }

    diag.* = try std.fmt.allocPrint(arena, "unknown client message type \"{s}\"", .{kind});
    return error.InvalidMessage;
}

pub fn decodeServer(arena: Allocator, bytes: []const u8, diag: *[]const u8) Error!ServerMessage {
    const obj = try parseObjectRoot(arena, bytes, diag);
    const kind = try requireString(obj, "type", false, diag);

    if (std.mem.eql(u8, kind, "ready")) {
        try allowOnly(arena, obj, &.{ "type", "protocol", "capabilities", "concurrency" }, diag);
        const proto: u32 = if (obj.get("protocol")) |v| try requireU32(v, "protocol", diag) else protocol_version;
        const caps_val = obj.get("capabilities") orelse return fail(diag, "missing \"capabilities\"");
        if (caps_val != .array) return fail(diag, "\"capabilities\" must be an array");
        const caps = try arena.alloc([]const u8, caps_val.array.items.len);
        for (caps_val.array.items, caps) |item, *dst| {
            if (item != .string or item.string.len == 0) return fail(diag, "capability must be a non-empty string");
            dst.* = item.string;
        }
        const conc_val = obj.get("concurrency") orelse return fail(diag, "missing \"concurrency\"");
        const conc = try requireU32(conc_val, "concurrency", diag);
        if (conc == 0) return fail(diag, "\"concurrency\" must be at least 1");
        return .{ .ready = .{ .protocol = proto, .capabilities = caps, .concurrency = conc } };
    }
    if (std.mem.eql(u8, kind, "ack")) {
        try allowOnly(arena, obj, &.{ "type", "id" }, diag);
        return .{ .ack = .{ .id = try requireString(obj, "id", false, diag) } };
    }
    if (std.mem.eql(u8, kind, "chunk")) {
        try allowOnly(arena, obj, &.{ "type", "id", "delta" }, diag);
        return .{ .chunk = .{
            .id = try requireString(obj, "id", false, diag),
            .delta = try requireString(obj, "delta", true, diag),
        } };
    }
    if (std.mem.eql(u8, kind, "result")) {
        try allowOnly(arena, obj, &.{ "type", "id", "output", "failure", "usage", "duration_ms" }, diag);
        var res: ResultPayload = .{ .id = try requireString(obj, "id", false, diag) };
        if (obj.get("output")) |v| {
            if (v != .string) return fail(diag, "\"output\" must be a string");
            res.output = v.string;
        }
        if (obj.get("failure")) |v| switch (v) {
            .string => |s| res.failure = s,
            .null => {},
            else => return fail(diag, "\"failure\" must be a string or null"),
        };
        if (obj.get("usage")) |v| switch (v) {
            .object => |u| res.usage = try parseUsage(arena, u, diag),
            .null => {},
            else => return fail(diag, "\"usage\" must be an object"),
        };
        if (obj.get("duration_ms")) |v| {
            if (v != .integer or v.integer < 0) return fail(diag, "\"duration_ms\" must be a non-negative integer");
            res.duration_ms = @intCast(v.integer);
        }
        return .{ .result = res };
    }
    if (std.mem.eql(u8, kind, "error")) {
        try allowOnly(arena, obj, &.{ "type", "id", "message" }, diag);
        const id: ?[]const u8 = if (obj.get("id")) |v| switch (v) {
            .string => |s| s,
            .null => null,
            else => return fail(diag, "\"id\" must be a string or null"),
        } else null;
        return .{ .err = .{ .id = id, .message = try requireString(obj, "message", false, diag) } };
    }
    if (std.mem.eql(u8, kind, "pong")) {
        try allowOnly(arena, obj, &.{ "type", "ts" }, diag);
        const ts: i64 = if (obj.get("ts")) |v| switch (v) {
            .integer => |i| i,
            else => return fail(diag, "\"ts\" must be an integer"),
        } else 0;
        return .{ .pong = .{ .ts = ts } };
    }

    diag.* = try std.fmt.allocPrint(arena, "unknown server message type \"{s}\"", .{kind});
    return error.InvalidMessage;
}

fn parseObjectRoot(arena: Allocator, bytes: []const u8, diag: *[]const u8) Error!std.json.ObjectMap {
    const val = std.json.parseFromSliceLeaky(std.json.Value, arena, bytes, .{}) catch {
        return fail(diag, "message is not valid JSON");
    };
    if (val != .object) return fail(diag, "message must be a JSON object");
    return val.object;
}

fn allowOnly(arena: Allocator, obj: std.json.ObjectMap, allowed: []const []const u8, diag: *[]const u8) Error!void {
    outer: for (obj.keys()) |key| {
        for (allowed) |ok| if (std.mem.eql(u8, key, ok)) continue :outer;
        diag.* = try std.fmt.allocPrint(arena, "unknown field \"{s}\"", .{key});
        return error.InvalidMessage;
    }
}

fn requireString(obj: std.json.ObjectMap, field: []const u8, allow_empty: bool, diag: *[]const u8) Error![]const u8 {
    const v = obj.get(field) orelse {
        diag.* = "missing required string field";
        return error.InvalidMessage;
    };
    if (v != .string or (!allow_empty and v.string.len == 0)) {
        diag.* = "invalid string field";
        return error.InvalidMessage;
    }
    return v.string;
}

fn requireU32(v: std.json.Value, _: []const u8, diag: *[]const u8) Error!u32 {
    if (v != .integer or v.integer < 0 or v.integer > std.math.maxInt(u32)) {
        return fail(diag, "expected non-negative 32-bit integer");
    }
    return @intCast(v.integer);
}

fn parseInputArray(
    arena: Allocator,
    maybe_val: ?std.json.Value,
    field_name: []const u8,
    diag: *[]const u8,
) Error![]const Executor.Input {
    const ins = maybe_val orelse return &.{};
    return switch (ins) {
        .array => |arr| blk: {
            const slice = try arena.alloc(Executor.Input, arr.items.len);
            for (arr.items, slice) |item, *dst| {
                if (item != .object) return fail(diag, "each input must be an object");
                try allowOnly(arena, item.object, &.{ "node", "output" }, diag);
                dst.* = .{
                    .node = try requireString(item.object, "node", false, diag),
                    .output = try requireString(item.object, "output", true, diag),
                };
            }
            break :blk slice;
        },
        .null => &.{},
        else => {
            diag.* = try std.fmt.allocPrint(arena, "\"{s}\" must be an array", .{field_name});
            return error.InvalidMessage;
        },
    };
}

fn parseUsage(arena: Allocator, obj: std.json.ObjectMap, diag: *[]const u8) Error!Executor.Usage {
    try allowOnly(arena, obj, &.{ "model", "input_tokens", "output_tokens" }, diag);
    var u: Executor.Usage = .{};
    if (obj.get("model")) |m| {
        if (m != .string) return fail(diag, "usage \"model\" must be a string");
        u.model = m.string;
    }
    if (obj.get("input_tokens")) |it| {
        if (it != .integer or it.integer < 0) return fail(diag, "usage \"input_tokens\" must be non-negative");
        u.input_tokens = @intCast(it.integer);
    }
    if (obj.get("output_tokens")) |ot| {
        if (ot != .integer or ot.integer < 0) return fail(diag, "usage \"output_tokens\" must be non-negative");
        u.output_tokens = @intCast(ot.integer);
    }
    return u;
}

fn fail(diag: *[]const u8, message: []const u8) Error {
    diag.* = message;
    return error.InvalidMessage;
}

const testing = std.testing;

test "round-trips client and server protocol frames and rejects unknown fields" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "command", .{ .string = "echo hi" });

    const submit_bytes = try encodeClient(a, .{ .submit = .{
        .id = "r1",
        .node_id = "fetch",
        .node_type = "shell",
        .timeout_ms = 2500,
        .with = with,
        .inputs = &.{.{ .node = "up", .output = "val" }},
        .workflow_inputs = &.{.{ .node = "topic", .output = "zig" }},
    } });
    const decoded_client = try decodeClient(a, submit_bytes, &diag);
    try testing.expectEqualStrings("r1", decoded_client.submit.id);
    try testing.expectEqualStrings("fetch", decoded_client.submit.node_id);
    try testing.expectEqual(2500, decoded_client.submit.timeout_ms.?);
    try testing.expectEqualStrings("echo hi", decoded_client.submit.with.get("command").?.string);
    try testing.expectEqualStrings("val", decoded_client.submit.inputs[0].output);
    try testing.expectEqual(1, decoded_client.submit.workflow_inputs.len);
    try testing.expectEqualStrings("topic", decoded_client.submit.workflow_inputs[0].node);
    try testing.expectEqualStrings("zig", decoded_client.submit.workflow_inputs[0].output);

    const res_bytes = try encodeServer(a, .{ .result = .{
        .id = "r1",
        .output = "hello",
        .usage = .{ .model = "gpt-4o", .input_tokens = 5, .output_tokens = 2 },
        .duration_ms = 19,
    } });
    const decoded_server = try decodeServer(a, res_bytes, &diag);
    try testing.expectEqualStrings("hello", decoded_server.result.output);
    try testing.expectEqual(5, decoded_server.result.usage.input_tokens.?);
    try testing.expectEqual(19, decoded_server.result.duration_ms);

    try testing.expectError(error.InvalidMessage, decodeClient(a, "{\"type\":\"ping\",\"extra\":true}", &diag));
    try testing.expect(std.mem.indexOf(u8, diag, "unknown field") != null);
}
