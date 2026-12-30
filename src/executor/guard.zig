//! Validates untrusted upstream outputs before downstream nodes consume them.
//!
//! Portable across native and WASM targets. On success, forwards the checked
//! payload unchanged so downstream nodes can depend directly on the guard node.

const std = @import("std");
const Executor = @import("../Executor.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const executor: Executor = .{ .vtable = &.{ .validate = validateVTable, .execute = executeVTable } };

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    var checks: usize = 0;
    for (with.keys()) |key| {
        if (std.mem.eql(u8, key, "from")) {
            const v = with.get(key).?;
            if (v != .string or v.string.len == 0) return "guard: \"from\" must be a non-empty string";
        } else if (std.mem.eql(u8, key, "not_empty")) {
            if (with.get(key).? != .bool) return "guard: \"not_empty\" must be a boolean";
            checks += 1;
        } else if (std.mem.eql(u8, key, "max_bytes")) {
            const v = with.get(key).?;
            if (v != .integer or v.integer <= 0) return "guard: \"max_bytes\" must be a positive integer";
            checks += 1;
        } else if (std.mem.eql(u8, key, "contains")) {
            const v = with.get(key).?;
            if (v != .string or v.string.len == 0) return "guard: \"contains\" must be a non-empty string";
            checks += 1;
        } else if (std.mem.eql(u8, key, "forbid")) {
            const v = with.get(key).?;
            switch (v) {
                .string => |s| if (s.len == 0) return "guard: \"forbid\" string must not be empty",
                .array => |arr| {
                    if (arr.items.len == 0) return "guard: \"forbid\" list must not be empty";
                    for (arr.items) |item| {
                        if (item != .string or item.string.len == 0)
                            return "guard: \"forbid\" items must be non-empty strings";
                    }
                },
                else => return "guard: \"forbid\" must be a string or list of strings",
            }
            checks += 1;
        } else if (std.mem.eql(u8, key, "format")) {
            const v = with.get(key).?;
            if (v != .string) return "guard: \"format\" must be a string";
            const ok = std.mem.eql(u8, v.string, "json") or
                std.mem.eql(u8, v.string, "json_object") or
                std.mem.eql(u8, v.string, "json_array");
            if (!ok) return "guard: \"format\" must be \"json\", \"json_object\", or \"json_array\"";
            checks += 1;
        } else {
            return try std.fmt.allocPrint(arena, "guard: unknown option \"{s}\"", .{key});
        }
    }
    if (checks == 0) return "guard: specify at least one check";
    return null;
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const payload: []const u8 = payload: {
        if (request.with.get("from")) |from_val| {
            for (request.inputs) |in| {
                if (std.mem.eql(u8, in.node, from_val.string)) break :payload in.output;
            }
            return .{ .failure = try std.fmt.allocPrint(arena, "unknown upstream input \"{s}\"", .{from_val.string}) };
        }
        if (request.inputs.len != 1) {
            return .{ .failure = "guard requires \"from\" unless the node has exactly one dependency" };
        }
        break :payload request.inputs[0].output;
    };

    if (request.with.get("not_empty")) |v| {
        if (v.bool and std.mem.trim(u8, payload, &std.ascii.whitespace).len == 0) {
            return .{ .failure = "guard failed: output is empty" };
        }
    }
    if (request.with.get("max_bytes")) |v| {
        const limit: usize = @intCast(v.integer);
        if (payload.len > limit) {
            return .{
                .failure = try std.fmt.allocPrint(arena, "guard failed: output length {d} exceeds max_bytes {d}", .{ payload.len, limit }),
            };
        }
    }
    if (request.with.get("contains")) |v| {
        if (std.mem.indexOf(u8, payload, v.string) == null) {
            return .{
                .failure = try std.fmt.allocPrint(arena, "guard failed: output does not contain \"{s}\"", .{v.string}),
            };
        }
    }
    if (request.with.get("forbid")) |v| {
        switch (v) {
            .string => |needle| if (std.mem.indexOf(u8, payload, needle) != null) {
                return .{ .failure = try std.fmt.allocPrint(arena, "guard failed: forbidden text \"{s}\" present", .{needle}) };
            },
            .array => |arr| for (arr.items) |item| {
                if (std.mem.indexOf(u8, payload, item.string) != null) {
                    return .{ .failure = try std.fmt.allocPrint(arena, "guard failed: forbidden text \"{s}\" present", .{item.string}) };
                }
            },
            else => unreachable,
        }
    }
    if (request.with.get("format")) |v| {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, payload, .{}) catch {
            return .{ .failure = "guard failed: output is not valid JSON" };
        };
        if (std.mem.eql(u8, v.string, "json_object") and parsed != .object) {
            return .{ .failure = "guard failed: output is not a JSON object" };
        }
        if (std.mem.eql(u8, v.string, "json_array") and parsed != .array) {
            return .{ .failure = "guard failed: output is not a JSON array" };
        }
    }

    return .{ .output = payload };
}

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn executeVTable(_: ?*const anyopaque, arena: Allocator, _: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    return eval(arena, request);
}

const testing = std.testing;

test "forwards output when checks pass and fails clearly on violations" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "not_empty", .{ .bool = true });
    try with.put(a, "max_bytes", .{ .integer = 64 });
    try with.put(a, "format", .{ .string = "json_object" });
    try with.put(a, "forbid", .{ .string = "DROP TABLE" });
    try testing.expectEqual(null, try validateConfig(a, with));

    const ok = try eval(a, .{
        .node_id = "g",
        .with = with,
        .inputs = &.{.{ .node = "llm", .output = "{\"safe\":true}" }},
    });
    try testing.expectEqual(null, ok.failure);
    try testing.expectEqualStrings("{\"safe\":true}", ok.output);

    const forbidden = try eval(a, .{
        .node_id = "g",
        .with = with,
        .inputs = &.{.{ .node = "llm", .output = "{\"sql\":\"DROP TABLE users\"}" }},
    });
    try testing.expect(std.mem.indexOf(u8, forbidden.failure.?, "forbidden text") != null);

    const empty_cfg: std.json.ObjectMap = .empty;
    try testing.expect(try validateConfig(a, empty_cfg) != null);
}
