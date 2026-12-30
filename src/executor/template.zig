//! Renders text templates from upstream node outputs and static variables.
//!
//! Portable across native and WASM targets (no OS or I/O dependencies).
//! Placeholders use `{{name}}`, `{{inputs.node_id}}`, `{{vars.key}}`, or
//! `{{inputs}}` (JSON object of all direct inputs). Escape a literal `{{` as
//! `\{{`.

const std = @import("std");
const Executor = @import("../Executor.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const executor: Executor = .{ .vtable = &.{ .validate = validateVTable, .execute = executeVTable } };

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        const known = std.mem.eql(u8, key, "template") or
            std.mem.eql(u8, key, "vars") or
            std.mem.eql(u8, key, "strict") or
            std.mem.eql(u8, key, "trim");
        if (!known) return try std.fmt.allocPrint(arena, "template: unknown option \"{s}\"", .{key});
    }

    const tpl = with.get("template") orelse return "template: \"template\" is required";
    if (tpl != .string) return "template: \"template\" must be a string";
    if (checkSyntax(tpl.string)) |problem| return problem;

    if (with.get("vars")) |vars| {
        if (vars != .object) return "template: \"vars\" must be a mapping";
        for (vars.object.keys()) |k| {
            switch (vars.object.get(k).?) {
                .string, .integer, .float, .bool, .null => {},
                .array, .object, .number_string => return try std.fmt.allocPrint(
                    arena,
                    "template: \"vars.{s}\" must be a scalar",
                    .{k},
                ),
            }
        }
    }
    if (with.get("strict")) |v| if (v != .bool) return "template: \"strict\" must be a boolean";
    if (with.get("trim")) |v| if (v != .bool) return "template: \"trim\" must be a boolean";
    return null;
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const src = request.with.get("template").?.string;
    const strict = if (request.with.get("strict")) |v| v.bool else true;
    const trim = if (request.with.get("trim")) |v| v.bool else false;
    const vars: ?std.json.ObjectMap = if (request.with.get("vars")) |v| v.object else null;

    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < src.len) {
        if (i + 2 < src.len and src[i] == '\\' and src[i + 1] == '{' and src[i + 2] == '{') {
            try out.appendSlice(arena, "{{");
            i += 3;
            continue;
        }
        if (i + 1 < src.len and src[i] == '{' and src[i + 1] == '{') {
            const close = std.mem.indexOfPos(u8, src, i + 2, "}}").?; // Checked by validateConfig.
            const expr = std.mem.trim(u8, src[i + 2 .. close], &std.ascii.whitespace);
            if (try lookup(arena, expr, request.inputs, vars)) |val| {
                try out.appendSlice(arena, val);
            } else if (strict) {
                return .{
                    .failure = try std.fmt.allocPrint(arena, "missing template value \"{s}\"", .{expr}),
                };
            }
            i = close + 2;
            continue;
        }
        try out.append(arena, src[i]);
        i += 1;
    }

    const rendered = if (trim) std.mem.trim(u8, out.items, &std.ascii.whitespace) else out.items;
    return .{ .output = rendered };
}

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn executeVTable(_: ?*const anyopaque, arena: Allocator, _: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    return eval(arena, request);
}

fn checkSyntax(src: []const u8) ?[]const u8 {
    var i: usize = 0;
    while (i < src.len) {
        if (i + 2 < src.len and src[i] == '\\' and src[i + 1] == '{' and src[i + 2] == '{') {
            i += 3;
            continue;
        }
        if (i + 1 < src.len and src[i] == '{' and src[i + 1] == '{') {
            const close = std.mem.indexOfPos(u8, src, i + 2, "}}") orelse
                return "template: unclosed \"{{\" placeholder";
            const expr = std.mem.trim(u8, src[i + 2 .. close], &std.ascii.whitespace);
            if (expr.len == 0) return "template: empty \"{{}}\" placeholder";
            i = close + 2;
            continue;
        }
        i += 1;
    }
    return null;
}

fn lookup(
    arena: Allocator,
    expr: []const u8,
    inputs: []const Executor.Input,
    vars: ?std.json.ObjectMap,
) Allocator.Error!?[]const u8 {
    if (std.mem.eql(u8, expr, "inputs")) {
        var obj: std.json.ObjectMap = .empty;
        for (inputs) |in| try obj.put(arena, in.node, .{ .string = in.output });
        return try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = obj }, .{});
    }
    if (std.mem.startsWith(u8, expr, "inputs.")) {
        return findInput(inputs, expr["inputs.".len..]);
    }
    if (std.mem.startsWith(u8, expr, "vars.")) {
        const map = vars orelse return null;
        return try formatVar(arena, map.get(expr["vars.".len..]) orelse return null);
    }
    if (findInput(inputs, expr)) |val| return val;
    if (vars) |map| {
        if (map.get(expr)) |v| return try formatVar(arena, v);
    }
    return null;
}

fn findInput(inputs: []const Executor.Input, name: []const u8) ?[]const u8 {
    for (inputs) |in| {
        if (std.mem.eql(u8, in.node, name)) return in.output;
    }
    return null;
}

fn formatVar(arena: Allocator, v: std.json.Value) Allocator.Error![]const u8 {
    return switch (v) {
        .string => |s| s,
        .integer => |n| std.fmt.allocPrint(arena, "{d}", .{n}),
        .float => |n| std.fmt.allocPrint(arena, "{d}", .{n}),
        .bool => |b| if (b) "true" else "false",
        .null => "",
        else => unreachable,
    };
}

const testing = std.testing;

test "renders upstream inputs, vars, escaped braces, and JSON inputs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var vars: std.json.ObjectMap = .empty;
    try vars.put(a, "role", .{ .string = "reviewer" });
    try vars.put(a, "limit", .{ .integer = 3 });

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "template", .{ .string = "  Role={{vars.role}} ({{limit}}): {{ fetch }} | \\{{raw}} | {{inputs}}  " });
    try with.put(a, "vars", .{ .object = vars });
    try with.put(a, "trim", .{ .bool = true });

    try testing.expectEqual(null, try validateConfig(a, with));
    const outcome = try eval(a, .{
        .node_id = "prompt",
        .with = with,
        .inputs = &.{.{ .node = "fetch", .output = "hello" }},
    });
    try testing.expectEqual(null, outcome.failure);
    try testing.expectEqualStrings(
        \\Role=reviewer (3): hello | {{raw}} | {"fetch":"hello"}
    , outcome.output);
}

test "fails on missing placeholder in strict mode and validates syntax" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var bad: std.json.ObjectMap = .empty;
    try bad.put(a, "template", .{ .string = "hi {{unclosed" });
    try testing.expect(try validateConfig(a, bad) != null);

    var empty_expr: std.json.ObjectMap = .empty;
    try empty_expr.put(a, "template", .{ .string = "hi {{  }}" });
    try testing.expect(try validateConfig(a, empty_expr) != null);

    var strict_with: std.json.ObjectMap = .empty;
    try strict_with.put(a, "template", .{ .string = "hi {{missing}}" });
    const failed = try eval(a, .{ .node_id = "p", .with = strict_with });
    try testing.expectEqualStrings("missing template value \"missing\"", failed.failure.?);

    try strict_with.put(a, "strict", .{ .bool = false });
    const non_strict = try eval(a, .{ .node_id = "p", .with = strict_with });
    try testing.expectEqual(null, non_strict.failure);
    try testing.expectEqualStrings("hi ", non_strict.output);
}
