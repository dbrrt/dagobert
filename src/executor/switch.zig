//! Multi-way categorical value mapper (`switch`) over upstream outputs or templates.
//!
//! Portable across native and WASM targets (zero OS or network I/O). Evaluates
//! a selector from either a templated `on` expression or an upstream `from`
//! node (with optional RFC 6901 `pointer`), matches against `cases`, and emits
//! either the raw mapped value (`format: "raw"`) or a structured JSON envelope
//! (`format: "json"`).

const std = @import("std");
const Executor = @import("../Executor.zig");
const Scheduler = @import("../Scheduler.zig");
const workflow = @import("../workflow.zig");
const template = @import("template.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Format = enum {
    raw,
    json,
};

pub const executor: Executor = .{
    .vtable = &.{
        .validate = validateVTable,
        .validateReferences = validateReferencesVTable,
        .execute = executeVTable,
    },
};

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        const known = std.mem.eql(u8, key, "on") or
            std.mem.eql(u8, key, "from") or
            std.mem.eql(u8, key, "pointer") or
            std.mem.eql(u8, key, "cases") or
            std.mem.eql(u8, key, "default") or
            std.mem.eql(u8, key, "case_sensitive") or
            std.mem.eql(u8, key, "trim") or
            std.mem.eql(u8, key, "format");
        if (!known) return try std.fmt.allocPrint(arena, "switch: unknown option \"{s}\"", .{key});
    }

    const has_on = with.get("on") != null;
    const has_from = with.get("from") != null;
    if (has_on == has_from) {
        return "switch: specify exactly one of \"on\" or \"from\"";
    }

    if (with.get("on")) |on_val| {
        if (on_val != .string) return "switch: \"on\" must be a template string";
        if (try validateTemplateString(arena, on_val.string)) |problem| return problem;
    }

    if (with.get("from")) |from_val| {
        if (from_val != .string or from_val.string.len == 0) {
            return "switch: \"from\" must be a non-empty upstream node ID";
        }
    }

    if (with.get("pointer")) |ptr| {
        if (ptr != .string or !workflow.validateJsonPointer(ptr.string)) {
            return "switch: \"pointer\" must be a valid RFC 6901 JSON pointer";
        }
    }

    var case_sensitive = true;
    if (with.get("case_sensitive")) |cs| {
        if (cs != .bool) return "switch: \"case_sensitive\" must be a boolean";
        case_sensitive = cs.bool;
    }

    if (with.get("trim")) |tr| {
        if (tr != .bool) return "switch: \"trim\" must be a boolean";
    }

    if (with.get("format")) |fmt| {
        if (fmt != .string or std.meta.stringToEnum(Format, fmt.string) == null) {
            return "switch: \"format\" must be \"raw\" or \"json\"";
        }
    }

    const cases_val = with.get("cases") orelse return "switch: \"cases\" is required";
    if (cases_val != .object or cases_val.object.count() == 0) {
        return "switch: \"cases\" must be a non-empty mapping";
    }

    if (!case_sensitive) {
        const keys = cases_val.object.keys();
        for (keys, 0..) |k1, idx| {
            for (keys[idx + 1 ..]) |k2| {
                if (std.ascii.eqlIgnoreCase(k1, k2)) {
                    return try std.fmt.allocPrint(
                        arena,
                        "switch: duplicate case key \"{s}\" when case_sensitive is false",
                        .{k2},
                    );
                }
            }
        }
    }

    return null;
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const case_sensitive = if (request.with.get("case_sensitive")) |v| v.bool else true;
    const do_trim = if (request.with.get("trim")) |v| v.bool else true;
    const out_fmt: Format = if (request.with.get("format")) |v|
        std.meta.stringToEnum(Format, v.string).?
    else
        .raw;
    const cases = request.with.get("cases").?.object;
    const maybe_default = request.with.get("default");

    const source_raw: []const u8 = blk: {
        if (request.with.get("from")) |from_val| {
            break :blk findInput(request.inputs, from_val.string) orelse return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "switch: unknown upstream input \"{s}\"",
                    .{from_val.string},
                ),
            };
        }
        const rendered = try template.renderText(
            arena,
            request.with.get("on").?.string,
            request.inputs,
            request.workflow_inputs,
        );
        if (rendered.failure) |msg| return .{ .failure = msg };
        break :blk rendered.output;
    };

    var selector: []const u8 = source_raw;
    var pointer_missing = false;

    if (request.with.get("pointer")) |ptr_val| {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, source_raw, .{}) catch {
            return .{ .failure = "switch: selector source is not valid JSON" };
        };
        _ = parsed;
        if (try Scheduler.extractJsonPointer(arena, source_raw, ptr_val.string)) |extracted| {
            if (extracted == .null) {
                pointer_missing = true;
                selector = "";
            } else {
                selector = try jsonValueToScalar(arena, extracted);
            }
        } else {
            pointer_missing = true;
            selector = "";
        }
    }

    if (do_trim and !pointer_missing) {
        selector = std.mem.trim(u8, selector, &std.ascii.whitespace);
    }

    var matched_key: ?[]const u8 = null;
    var selected_val: ?std.json.Value = null;

    if (!pointer_missing) {
        for (cases.keys()) |key| {
            const candidate = if (do_trim) std.mem.trim(u8, key, &std.ascii.whitespace) else key;
            const eq = if (case_sensitive)
                std.mem.eql(u8, selector, candidate)
            else
                std.ascii.eqlIgnoreCase(selector, candidate);
            if (eq) {
                matched_key = key;
                selected_val = cases.get(key).?;
                break;
            }
        }
    }

    const final_val: std.json.Value = selected_val orelse (maybe_default orelse {
        if (pointer_missing) {
            return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "switch: JSON pointer \"{s}\" not found and no \"default\" configured",
                    .{request.with.get("pointer").?.string},
                ),
            };
        }
        return .{
            .failure = try std.fmt.allocPrint(
                arena,
                "switch: no case matched \"{s}\" and no \"default\" configured",
                .{selector},
            ),
        };
    });

    return switch (out_fmt) {
        .raw => .{ .output = try formatRawValue(arena, final_val) },
        .json => blk: {
            var env: std.json.ObjectMap = .empty;
            try env.put(arena, "selector", .{ .string = selector });
            try env.put(arena, "matched", .{ .bool = matched_key != null });
            try env.put(arena, "case", if (matched_key) |k| .{ .string = k } else .null);
            try env.put(arena, "value", final_val);
            const encoded = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = env }, .{});
            break :blk .{ .output = encoded };
        },
    };
}

fn formatRawValue(arena: Allocator, val: std.json.Value) Allocator.Error![]const u8 {
    return switch (val) {
        .string => |s| s,
        else => std.json.Stringify.valueAlloc(arena, val, .{}),
    };
}

fn jsonValueToScalar(arena: Allocator, v: std.json.Value) Allocator.Error![]const u8 {
    return switch (v) {
        .string => |s| s,
        .integer => |n| std.fmt.allocPrint(arena, "{d}", .{n}),
        .float => |n| std.fmt.allocPrint(arena, "{d}", .{n}),
        .number_string => |s| s,
        .bool => |b| if (b) "true" else "false",
        .null => "",
        .array, .object => std.json.Stringify.valueAlloc(arena, v, .{}),
    };
}

fn findInput(inputs: []const Executor.Input, name: []const u8) ?[]const u8 {
    for (inputs) |in| if (std.mem.eql(u8, in.node, name)) return in.output;
    return null;
}

fn validateTemplateString(arena: Allocator, text: []const u8) Allocator.Error!?[]const u8 {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    return template.validateConfig(arena, m);
}

/// Checks upfront that upstream nodes and placeholders exist.
pub fn validateConfigReferences(arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    if (with.get("from")) |from| {
        if (!refs.dependsOn(from.string)) {
            return try std.fmt.allocPrint(arena, "switch \"from\" node \"{s}\" must be listed in depends_on", .{from.string});
        }
    }
    return template.validateOptionReferences(arena, with, &.{"on"}, refs);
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

test "maps templated on selector, JSON from + pointer, case-insensitive keys, default, and json envelope" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Templated `on` with workflow_inputs and case-insensitive matching.
    const cfg1 = (try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{
        \\  "on": "{{inputs.mode}}",
        \\  "case_sensitive": false,
        \\  "cases": {
        \\    "semantic": "cosine",
        \\    "lexical": "bm25"
        \\  },
        \\  "default": "jaccard"
        \\}
    , .{})).object;
    try testing.expectEqual(null, try validateConfig(a, cfg1));

    const res1 = try eval(a, .{
        .node_id = "pick_metric",
        .with = cfg1,
        .workflow_inputs = &.{.{ .node = "mode", .output = "  SEMANTIC \n" }},
    });
    try testing.expectEqual(null, res1.failure);
    try testing.expectEqualStrings("cosine", res1.output);

    const res_def = try eval(a, .{
        .node_id = "pick_metric",
        .with = cfg1,
        .workflow_inputs = &.{.{ .node = "mode", .output = "hybrid" }},
    });
    try testing.expectEqual(null, res_def.failure);
    try testing.expectEqualStrings("jaccard", res_def.output);

    // 2. Upstream JSON `from` + RFC 6901 `pointer` + `format: "json"` envelope + structured object value.
    const cfg2 = (try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{
        \\  "from": "classify",
        \\  "pointer": "/route/intent",
        \\  "format": "json",
        \\  "cases": {
        \\    "billing": {"queue": "finance", "priority": 1},
        \\    "support": {"queue": "helpdesk", "priority": 2}
        \\  }
        \\}
    , .{})).object;
    try testing.expectEqual(null, try validateConfig(a, cfg2));

    const res2 = try eval(a, .{
        .node_id = "router",
        .with = cfg2,
        .inputs = &.{.{ .node = "classify", .output = "{\"route\":{\"intent\":\"billing\"}}" }},
    });
    try testing.expectEqual(null, res2.failure);
    const env = (try std.json.parseFromSliceLeaky(std.json.Value, a, res2.output, .{})).object;
    try testing.expectEqualStrings("billing", env.get("selector").?.string);
    try testing.expect(env.get("matched").?.bool);
    try testing.expectEqualStrings("billing", env.get("case").?.string);
    try testing.expectEqualStrings("finance", env.get("value").?.object.get("queue").?.string);

    // 3. Unmatched value without `default` fails descriptively.
    const res_miss = try eval(a, .{
        .node_id = "router",
        .with = cfg2,
        .inputs = &.{.{ .node = "classify", .output = "{\"route\":{\"intent\":\"sales\"}}" }},
    });
    try testing.expect(res_miss.failure != null);
    try testing.expect(std.mem.indexOf(u8, res_miss.failure.?, "no case matched \"sales\"") != null);
}

test "rejects invalid switch configurations upfront" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Both `on` and `from`.
    const both = (try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"on":"{{a}}","from":"a","cases":{"x":"y"}}
    , .{})).object;
    try testing.expect((try validateConfig(a, both)) != null);

    // Empty `cases`.
    const empty_cases = (try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"on":"x","cases":{}}
    , .{})).object;
    try testing.expect((try validateConfig(a, empty_cases)) != null);

    // Duplicate case-folded keys when `case_sensitive: false`.
    const dup_ci = (try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"on":"x","case_sensitive":false,"cases":{"Yes":"1","yes":"2"}}
    , .{})).object;
    try testing.expect((try validateConfig(a, dup_ci)) != null);

    // Invalid RFC 6901 pointer.
    const bad_ptr = (try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"from":"a","pointer":"missing_slash","cases":{"x":"y"}}
    , .{})).object;
    try testing.expect((try validateConfig(a, bad_ptr)) != null);

    // Unknown option.
    const unknown_opt = (try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"on":"x","cases":{"x":"y"},"extra":true}
    , .{})).object;
    try testing.expect((try validateConfig(a, unknown_opt)) != null);
}

test "rejects switch references to nodes outside depends_on" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "from", .{ .string = "classify" });
    try testing.expectEqual(null, try executor.validateReferences(a, with, .{ .depends_on = &.{"classify"} }));
    try testing.expect((try executor.validateReferences(a, with, .{})) != null);
}
