//! Merges converging conditional branches (`join: any`) by selecting the first
//! available upstream output according to a deterministic priority list.
//!
//! Portable across native and WASM targets so diamond joins execute zero-hop.

const std = @import("std");
const Executor = @import("../Executor.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const executor: Executor = .{
    .vtable = &.{
        .validate = validateVTable,
        .validateReferences = validateReferencesVTable,
        .execute = executeVTable,
    },
};

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        if (std.mem.eql(u8, key, "prefer")) {
            const v = with.get(key).?;
            if (v != .array or v.array.items.len == 0) {
                return "coalesce: \"prefer\" must be a non-empty list of upstream node IDs";
            }
            for (v.array.items, 0..) |item, idx| {
                if (item != .string or item.string.len == 0) {
                    return "coalesce: \"prefer\" items must be non-empty strings";
                }
                for (v.array.items[0..idx]) |prev| {
                    if (std.mem.eql(u8, prev.string, item.string)) {
                        return try std.fmt.allocPrint(
                            arena,
                            "coalesce: duplicate node \"{s}\" in \"prefer\"",
                            .{item.string},
                        );
                    }
                }
            }
        } else if (std.mem.eql(u8, key, "default")) {
            if (with.get(key).? != .string) {
                return "coalesce: \"default\" must be a string";
            }
        } else if (std.mem.eql(u8, key, "require_non_empty")) {
            if (with.get(key).? != .bool) {
                return "coalesce: \"require_non_empty\" must be a boolean";
            }
        } else if (std.mem.eql(u8, key, "format")) {
            const v = with.get(key).?;
            if (v != .string or (!std.mem.eql(u8, v.string, "raw") and !std.mem.eql(u8, v.string, "json"))) {
                return "coalesce: \"format\" must be \"raw\" or \"json\"";
            }
        } else {
            return try std.fmt.allocPrint(arena, "coalesce: unknown option \"{s}\"", .{key});
        }
    }
    return null;
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const require_non_empty = if (request.with.get("require_non_empty")) |v| v.bool else true;
    const format = if (request.with.get("format")) |v| v.string else "raw";

    const Selected = struct {
        source: []const u8,
        value: []const u8,
    };

    var chosen: ?Selected = null;

    if (request.with.get("prefer")) |pref| {
        outer: for (pref.array.items) |item| {
            for (request.inputs) |in| {
                if (std.mem.eql(u8, in.node, item.string)) {
                    if (!require_non_empty or std.mem.trim(u8, in.output, &std.ascii.whitespace).len > 0) {
                        chosen = .{ .source = in.node, .value = in.output };
                        break :outer;
                    }
                }
            }
        }
    } else {
        for (request.inputs) |in| {
            if (!require_non_empty or std.mem.trim(u8, in.output, &std.ascii.whitespace).len > 0) {
                chosen = .{ .source = in.node, .value = in.output };
                break;
            }
        }
    }

    if (chosen == null) {
        if (request.with.get("default")) |def| {
            chosen = .{ .source = "default", .value = def.string };
        }
    }

    const sel = chosen orelse {
        return .{ .failure = "coalesce: no upstream branch produced a usable output" };
    };

    if (std.mem.eql(u8, format, "json")) {
        const trimmed = std.mem.trim(u8, sel.value, &std.ascii.whitespace);
        const val: std.json.Value = if (trimmed.len > 0)
            std.json.parseFromSliceLeaky(std.json.Value, arena, trimmed, .{}) catch .{ .string = sel.value }
        else
            .{ .string = sel.value };

        const Envelope = struct {
            source: []const u8,
            value: std.json.Value,
        };
        const out = try std.json.Stringify.valueAlloc(arena, Envelope{
            .source = sel.source,
            .value = val,
        }, .{});
        return .{ .output = out };
    }

    return .{ .output = sel.value };
}

/// Checks upfront that upstream nodes in `prefer` exist.
pub fn validateConfigReferences(arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    const prefer = with.get("prefer") orelse return null;
    for (prefer.array.items) |item| {
        if (!refs.dependsOn(item.string)) {
            return try std.fmt.allocPrint(arena, "coalesce prefer \"{s}\" must be listed in depends_on", .{item.string});
        }
    }
    return null;
}

fn validateReferencesVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    return validateConfigReferences(arena, with, refs);
}

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn executeVTable(_: ?*const anyopaque, arena: Allocator, _: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    return eval(arena, request);
}

const testing = std.testing;

test "coalesce selects by prefer priority, falls back to default, and formats json envelope" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var prefer_arr: std.json.Array = .init(a);
    try prefer_arr.append(.{ .string = "fast_branch" });
    try prefer_arr.append(.{ .string = "deep_branch" });

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "prefer", .{ .array = prefer_arr });
    try with.put(a, "default", .{ .string = "fallback" });
    try testing.expectEqual(null, try validateConfig(a, with));

    // Only deep_branch succeeded (fast_branch was condition-skipped).
    const r1 = try eval(a, .{
        .node_id = "merge",
        .with = with,
        .inputs = &.{.{ .node = "deep_branch", .output = "deep answer" }},
    });
    try testing.expectEqual(null, r1.failure);
    try testing.expectEqualStrings("deep answer", r1.output);

    // Both succeeded: prefer order picks fast_branch even if deep_branch comes first alphabetically.
    const r2 = try eval(a, .{
        .node_id = "merge",
        .with = with,
        .inputs = &.{
            .{ .node = "deep_branch", .output = "deep answer" },
            .{ .node = "fast_branch", .output = "fast answer" },
        },
    });
    try testing.expectEqualStrings("fast answer", r2.output);

    // Empty output skipped when require_non_empty is true (default), falls back to second branch.
    const r3 = try eval(a, .{
        .node_id = "merge",
        .with = with,
        .inputs = &.{
            .{ .node = "fast_branch", .output = "   \n  " },
            .{ .node = "deep_branch", .output = "non-empty" },
        },
    });
    try testing.expectEqualStrings("non-empty", r3.output);

    // No branch succeeded / non-empty -> falls back to default.
    const r4 = try eval(a, .{
        .node_id = "merge",
        .with = with,
        .inputs = &.{},
    });
    try testing.expectEqualStrings("fallback", r4.output);

    // JSON envelope format embeds structured JSON values cleanly.
    try with.put(a, "format", .{ .string = "json" });
    const r5 = try eval(a, .{
        .node_id = "merge",
        .with = with,
        .inputs = &.{.{ .node = "deep_branch", .output = "{\"score\":99}" }},
    });
    try testing.expectEqualStrings("{\"source\":\"deep_branch\",\"value\":{\"score\":99}}", r5.output);
}

test "coalesce rejects invalid configuration options upfront" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var bad_unknown: std.json.ObjectMap = .empty;
    try bad_unknown.put(a, "bogus", .{ .bool = true });
    try testing.expect((try validateConfig(a, bad_unknown)) != null);

    var dup_arr: std.json.Array = .init(a);
    try dup_arr.append(.{ .string = "a" });
    try dup_arr.append(.{ .string = "a" });
    var bad_dup: std.json.ObjectMap = .empty;
    try bad_dup.put(a, "prefer", .{ .array = dup_arr });
    try testing.expect((try validateConfig(a, bad_dup)) != null);

    var bad_fmt: std.json.ObjectMap = .empty;
    try bad_fmt.put(a, "format", .{ .string = "xml" });
    try testing.expect((try validateConfig(a, bad_fmt)) != null);
}
