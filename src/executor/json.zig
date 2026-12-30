//! Extracts, merges, or reshapes JSON data from upstream node outputs.
//!
//! Portable across native and WASM targets. Supports RFC 6901 JSON Pointers
//! (`pointer: "/choices/0/message/content"`), object merging (`merge: true`),
//! fallback `default` values, and unquoted string extraction (`raw: true`).

const std = @import("std");
const Executor = @import("../Executor.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const executor: Executor = .{ .vtable = &.{ .validate = validateVTable, .execute = executeVTable } };

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        const known = std.mem.eql(u8, key, "from") or
            std.mem.eql(u8, key, "pointer") or
            std.mem.eql(u8, key, "merge") or
            std.mem.eql(u8, key, "raw") or
            std.mem.eql(u8, key, "default");
        if (!known) return try std.fmt.allocPrint(arena, "json: unknown option \"{s}\"", .{key});
    }

    var has_from = false;
    if (with.get("from")) |v| {
        if (v != .string or v.string.len == 0) return "json: \"from\" must be a non-empty string";
        has_from = true;
    }
    if (with.get("pointer")) |v| {
        if (v != .string) return "json: \"pointer\" must be a string";
        if (v.string.len > 0 and v.string[0] != '/') return "json: \"pointer\" must be empty or start with \"/\"";
    }
    if (with.get("merge")) |v| {
        if (v != .bool) return "json: \"merge\" must be a boolean";
        if (v.bool and has_from) return "json: \"merge\" cannot be combined with \"from\"";
    }
    if (with.get("raw")) |v| {
        if (v != .bool) return "json: \"raw\" must be a boolean";
    }
    return null;
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const merge = if (request.with.get("merge")) |v| v.bool else false;
    const raw = if (request.with.get("raw")) |v| v.bool else true;
    const pointer = if (request.with.get("pointer")) |v| v.string else "";

    const root: std.json.Value = root: {
        if (request.with.get("from")) |from_val| {
            const src = findInput(request.inputs, from_val.string) orelse return .{
                .failure = try std.fmt.allocPrint(arena, "unknown upstream input \"{s}\"", .{from_val.string}),
            };
            break :root std.json.parseFromSliceLeaky(std.json.Value, arena, src, .{}) catch {
                return .{ .failure = try std.fmt.allocPrint(arena, "input \"{s}\" is not valid JSON", .{from_val.string}) };
            };
        }
        if (merge) {
            var merged: std.json.ObjectMap = .empty;
            for (request.inputs) |in| {
                const val = std.json.parseFromSliceLeaky(std.json.Value, arena, in.output, .{}) catch {
                    return .{ .failure = try std.fmt.allocPrint(arena, "input \"{s}\" is not valid JSON", .{in.node}) };
                };
                if (val != .object) {
                    return .{ .failure = try std.fmt.allocPrint(arena, "input \"{s}\" must be a JSON object to merge", .{in.node}) };
                }
                for (val.object.keys()) |k| try merged.put(arena, k, val.object.get(k).?);
            }
            break :root .{ .object = merged };
        }
        var combined: std.json.ObjectMap = .empty;
        for (request.inputs) |in| {
            const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, in.output, .{}) catch
                std.json.Value{ .string = in.output };
            try combined.put(arena, in.node, parsed);
        }
        break :root .{ .object = combined };
    };

    const target = try resolvePointer(arena, root, pointer) orelse
        (request.with.get("default") orelse return .{
            .failure = try std.fmt.allocPrint(arena, "JSON pointer \"{s}\" not found", .{pointer}),
        });

    if (raw and target == .string) return .{ .output = target.string };
    return .{ .output = try std.json.Stringify.valueAlloc(arena, target, .{}) };
}

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn executeVTable(_: ?*const anyopaque, arena: Allocator, _: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    return eval(arena, request);
}

fn findInput(inputs: []const Executor.Input, name: []const u8) ?[]const u8 {
    for (inputs) |in| if (std.mem.eql(u8, in.node, name)) return in.output;
    return null;
}

fn resolvePointer(arena: Allocator, root: std.json.Value, pointer: []const u8) Allocator.Error!?std.json.Value {
    if (pointer.len == 0) return root;
    var current = root;
    var it = std.mem.splitScalar(u8, pointer[1..], '/');
    while (it.next()) |raw_token| {
        const token = try unescapePointerToken(arena, raw_token);
        switch (current) {
            .object => |obj| current = obj.get(token) orelse return null,
            .array => |arr| {
                const idx = std.fmt.parseInt(usize, token, 10) catch return null;
                if (idx >= arr.items.len) return null;
                current = arr.items[idx];
            },
            else => return null,
        }
    }
    return current;
}

fn unescapePointerToken(arena: Allocator, token: []const u8) Allocator.Error![]const u8 {
    if (std.mem.indexOfScalar(u8, token, '~') == null) return token;
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < token.len) : (i += 1) {
        if (token[i] == '~' and i + 1 < token.len) {
            if (token[i + 1] == '1') {
                try out.append(arena, '/');
                i += 1;
                continue;
            }
            if (token[i + 1] == '0') {
                try out.append(arena, '~');
                i += 1;
                continue;
            }
        }
        try out.append(arena, token[i]);
    }
    return out.items;
}

const testing = std.testing;

test "extracts RFC 6901 pointer, merges objects, and supports default" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "from", .{ .string = "api" });
    try with.put(a, "pointer", .{ .string = "/items/1/a~1b" });
    try testing.expectEqual(null, try validateConfig(a, with));

    const extracted = try eval(a, .{
        .node_id = "extract",
        .with = with,
        .inputs = &.{.{ .node = "api", .output = "{\"items\":[{},{\"a/b\":\"found\"}]}" }},
    });
    try testing.expectEqual(null, extracted.failure);
    try testing.expectEqualStrings("found", extracted.output);

    var merge_with: std.json.ObjectMap = .empty;
    try merge_with.put(a, "merge", .{ .bool = true });
    const merged = try eval(a, .{
        .node_id = "m",
        .with = merge_with,
        .inputs = &.{
            .{ .node = "a", .output = "{\"x\":1,\"y\":1}" },
            .{ .node = "b", .output = "{\"y\":2,\"z\":3}" },
        },
    });
    try testing.expectEqual(null, merged.failure);
    try testing.expectEqualStrings("{\"x\":1,\"y\":2,\"z\":3}", merged.output);

    var fallback_with: std.json.ObjectMap = .empty;
    try fallback_with.put(a, "from", .{ .string = "api" });
    try fallback_with.put(a, "pointer", .{ .string = "/missing" });
    try fallback_with.put(a, "default", .{ .string = "fallback" });
    const fallback = try eval(a, .{
        .node_id = "fb",
        .with = fallback_with,
        .inputs = &.{.{ .node = "api", .output = "{}" }},
    });
    try testing.expectEqualStrings("fallback", fallback.output);
}

test "validates options strictly" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var bad_ptr: std.json.ObjectMap = .empty;
    try bad_ptr.put(a, "pointer", .{ .string = "no_slash" });
    try testing.expect(try validateConfig(a, bad_ptr) != null);

    var conflict: std.json.ObjectMap = .empty;
    try conflict.put(a, "from", .{ .string = "a" });
    try conflict.put(a, "merge", .{ .bool = true });
    try testing.expect(try validateConfig(a, conflict) != null);
}
