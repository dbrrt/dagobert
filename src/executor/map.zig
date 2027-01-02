//! Filters, sorts, slices, projects, and formats JSON arrays.
//!
//! Portable across native and WASM targets (zero OS or network I/O). Reuses
//! `Scheduler.evalPredicateValue` for `where` filtering across all 12 `WhenOp`
//! operators, supports numeric-aware stable `sort_by`, `offset`/`limit`
//! pagination, and `select` / `extract_pointer` / `template` projections with
//! bounded `max_bytes` output size enforcement.

const std = @import("std");
const Executor = @import("../Executor.zig");
const Scheduler = @import("../Scheduler.zig");
const workflow = @import("../workflow.zig");
const template = @import("template.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const SortOrder = enum {
    asc,
    desc,
};

pub const default_max_bytes: usize = 4 * 1024 * 1024;

pub const executor: Executor = .{
    .vtable = &.{
        .validate = validateVTable,
        .validateReferences = validateReferencesVTable,
        .execute = executeVTable,
    },
};

const MapPredicate = struct {
    pointer: ?[]const u8,
    op: workflow.WhenOp,
};

pub fn validateConfig(arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    for (with.keys()) |key| {
        const known = std.mem.eql(u8, key, "from") or
            std.mem.eql(u8, key, "items") or
            std.mem.eql(u8, key, "pointer") or
            std.mem.eql(u8, key, "where") or
            std.mem.eql(u8, key, "select") or
            std.mem.eql(u8, key, "extract_pointer") or
            std.mem.eql(u8, key, "template") or
            std.mem.eql(u8, key, "sort_by") or
            std.mem.eql(u8, key, "offset") or
            std.mem.eql(u8, key, "limit") or
            std.mem.eql(u8, key, "join_separator") or
            std.mem.eql(u8, key, "max_bytes");
        if (!known) return try std.fmt.allocPrint(arena, "map: unknown option \"{s}\"", .{key});
    }

    const has_from = with.get("from") != null;
    const has_items = with.get("items") != null;
    if (has_from == has_items) {
        return "map: specify exactly one of \"from\" or \"items\"";
    }

    if (with.get("from")) |f| {
        if (f != .string or f.string.len == 0) {
            return "map: \"from\" must be a non-empty upstream node ID";
        }
    }

    if (with.get("items")) |it| {
        switch (it) {
            .array => {},
            .string => |s| {
                if (try validateUpstreamTemplateSyntax(arena, s)) |problem| return problem;
            },
            else => return "map: \"items\" must be a JSON array or template string",
        }
    }

    if (with.get("pointer")) |ptr| {
        if (ptr != .string or !workflow.validateJsonPointer(ptr.string)) {
            return "map: \"pointer\" must be a valid RFC 6901 JSON pointer";
        }
    }

    if (with.get("where")) |w| {
        switch (w) {
            .object => |obj| {
                if (try validateWhereObject(arena, obj)) |problem| return problem;
            },
            .array => |arr| {
                if (arr.items.len == 0) return "map: \"where\" array must not be empty";
                for (arr.items) |elem| {
                    if (elem != .object) return "map: \"where\" list items must be predicate mappings";
                    if (try validateWhereObject(arena, elem.object)) |problem| return problem;
                }
            },
            else => return "map: \"where\" must be a predicate mapping or list of mappings",
        }
    }

    var proj_count: usize = 0;
    if (with.get("select")) |sel| {
        proj_count += 1;
        if (sel != .object or sel.object.count() == 0) {
            return "map: \"select\" must be a non-empty mapping of field names to JSON pointers";
        }
        for (sel.object.keys()) |field| {
            if (field.len == 0) return "map: \"select\" field names must not be empty";
            const target_ptr = sel.object.get(field).?;
            if (target_ptr != .string or !workflow.validateJsonPointer(target_ptr.string)) {
                return try std.fmt.allocPrint(
                    arena,
                    "map: \"select.{s}\" must be a valid RFC 6901 JSON pointer",
                    .{field},
                );
            }
        }
    }

    if (with.get("extract_pointer")) |ep| {
        proj_count += 1;
        if (ep != .string or !workflow.validateJsonPointer(ep.string)) {
            return "map: \"extract_pointer\" must be a valid RFC 6901 JSON pointer";
        }
    }

    if (with.get("template")) |tpl| {
        proj_count += 1;
        if (tpl != .string) return "map: \"template\" must be a string";
        if (checkItemTemplateSyntax(tpl.string)) |problem| return problem;
    }

    if (proj_count > 1) {
        return "map: specify at most one of \"select\", \"extract_pointer\", or \"template\"";
    }

    if (with.get("sort_by")) |sb| {
        if (sb != .object) return "map: \"sort_by\" must be a mapping";
        for (sb.object.keys()) |k| {
            const known = std.mem.eql(u8, k, "pointer") or std.mem.eql(u8, k, "order");
            if (!known) return try std.fmt.allocPrint(arena, "map: unknown sort_by field \"{s}\"", .{k});
        }
        if (sb.object.get("pointer")) |p| {
            if (p != .string or !workflow.validateJsonPointer(p.string)) {
                return "map: \"sort_by.pointer\" must be a valid RFC 6901 JSON pointer";
            }
        }
        if (sb.object.get("order")) |ord| {
            if (ord != .string or std.meta.stringToEnum(SortOrder, ord.string) == null) {
                return "map: \"sort_by.order\" must be \"asc\" or \"desc\"";
            }
        }
    }

    if (with.get("offset")) |off| {
        if (off != .integer or off.integer < 0) {
            return "map: \"offset\" must be a non-negative integer";
        }
    }

    if (with.get("limit")) |lim| {
        if (lim != .integer or lim.integer <= 0) {
            return "map: \"limit\" must be a positive integer";
        }
    }

    if (with.get("join_separator")) |sep| {
        if (sep != .string) return "map: \"join_separator\" must be a string";
    }

    if (with.get("max_bytes")) |mb| {
        if (mb != .integer or mb.integer <= 0) {
            return "map: \"max_bytes\" must be a positive integer";
        }
    }

    return null;
}

pub fn validateConfigReferences(
    arena: Allocator,
    with: std.json.ObjectMap,
    refs: Executor.References,
) Allocator.Error!?[]const u8 {
    if (with.get("from")) |from| {
        if (!refs.dependsOn(from.string)) {
            return try std.fmt.allocPrint(
                arena,
                "map \"from\" node \"{s}\" must be listed in depends_on",
                .{from.string},
            );
        }
    }

    if (try template.validateOptionReferences(arena, with, &.{"items"}, refs)) |problem| return problem;

    if (with.get("template")) |tpl| {
        if (try validateMapTemplateReferences(arena, tpl.string, refs)) |problem| return problem;
    }

    return null;
}

fn validateWhereObject(arena: Allocator, obj: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    switch (try decodeWhereObject(arena, obj)) {
        .ok => return null,
        .err => |msg| return msg,
    }
}

const DecodeWhereResult = union(enum) {
    ok: MapPredicate,
    err: []const u8,
};

fn decodeWhereObject(arena: Allocator, obj: std.json.ObjectMap) Allocator.Error!DecodeWhereResult {
    const Field = enum {
        pointer,
        equals,
        not_equals,
        contains,
        starts_with,
        ends_with,
        in,
        exists,
        is_empty,
        gt,
        gte,
        lt,
        lte,
    };

    var pointer: ?[]const u8 = null;
    var op: ?workflow.WhenOp = null;
    var op_count: usize = 0;

    for (obj.keys()) |key| {
        const field = std.meta.stringToEnum(Field, key) orelse {
            return .{ .err = try std.fmt.allocPrint(arena, "map: unknown where field \"{s}\"", .{key}) };
        };
        const val = obj.get(key).?;
        switch (field) {
            .pointer => {
                if (val != .string or !workflow.validateJsonPointer(val.string)) {
                    return .{ .err = "map: \"where.pointer\" must be a valid RFC 6901 JSON pointer" };
                }
                pointer = val.string;
            },
            .equals => {
                const s = (try jsonScalarString(arena, val)) orelse
                    return .{ .err = "map: \"where.equals\" must be a non-null scalar" };
                op = .{ .equals = s };
                op_count += 1;
            },
            .not_equals => {
                const s = (try jsonScalarString(arena, val)) orelse
                    return .{ .err = "map: \"where.not_equals\" must be a non-null scalar" };
                op = .{ .not_equals = s };
                op_count += 1;
            },
            .contains => {
                const s = (try jsonScalarString(arena, val)) orelse
                    return .{ .err = "map: \"where.contains\" must be a non-null scalar" };
                op = .{ .contains = s };
                op_count += 1;
            },
            .starts_with => {
                const s = (try jsonScalarString(arena, val)) orelse
                    return .{ .err = "map: \"where.starts_with\" must be a non-null scalar" };
                op = .{ .starts_with = s };
                op_count += 1;
            },
            .ends_with => {
                const s = (try jsonScalarString(arena, val)) orelse
                    return .{ .err = "map: \"where.ends_with\" must be a non-null scalar" };
                op = .{ .ends_with = s };
                op_count += 1;
            },
            .exists => {
                if (val != .bool) return .{ .err = "map: \"where.exists\" must be a boolean" };
                op = .{ .exists = val.bool };
                op_count += 1;
            },
            .is_empty => {
                if (val != .bool) return .{ .err = "map: \"where.is_empty\" must be a boolean" };
                op = .{ .is_empty = val.bool };
                op_count += 1;
            },
            .in => {
                if (val != .array or val.array.items.len == 0) {
                    return .{ .err = "map: \"where.in\" must be a non-empty list of scalars" };
                }
                const list = try arena.alloc([]const u8, val.array.items.len);
                for (val.array.items, list) |item, *dst| {
                    dst.* = (try jsonScalarString(arena, item)) orelse
                        return .{ .err = "map: \"where.in\" items must be non-null scalars" };
                }
                op = .{ .in = list };
                op_count += 1;
            },
            .gt => {
                const num = jsonFiniteFloat(val) orelse
                    return .{ .err = "map: \"where.gt\" must be a finite number" };
                op = .{ .gt = num };
                op_count += 1;
            },
            .gte => {
                const num = jsonFiniteFloat(val) orelse
                    return .{ .err = "map: \"where.gte\" must be a finite number" };
                op = .{ .gte = num };
                op_count += 1;
            },
            .lt => {
                const num = jsonFiniteFloat(val) orelse
                    return .{ .err = "map: \"where.lt\" must be a finite number" };
                op = .{ .lt = num };
                op_count += 1;
            },
            .lte => {
                const num = jsonFiniteFloat(val) orelse
                    return .{ .err = "map: \"where.lte\" must be a finite number" };
                op = .{ .lte = num };
                op_count += 1;
            },
        }
    }

    if (op_count == 0) {
        return .{ .err = "map: \"where\" requires an operator (equals, not_equals, contains, starts_with, ends_with, in, exists, is_empty, gt, gte, lt, or lte)" };
    }
    if (op_count > 1) {
        return .{ .err = "map: \"where\" predicate must specify only one operator" };
    }

    return .{ .ok = .{ .pointer = pointer, .op = op.? } };
}

fn jsonScalarString(arena: Allocator, val: std.json.Value) Allocator.Error!?[]const u8 {
    return switch (val) {
        .string => |s| s,
        .integer => |n| try std.fmt.allocPrint(arena, "{d}", .{n}),
        .float => |f| if (std.math.isFinite(f)) try std.fmt.allocPrint(arena, "{d}", .{f}) else null,
        .number_string => |s| s,
        .bool => |b| if (b) "true" else "false",
        .null, .array, .object => null,
    };
}

fn jsonFiniteFloat(val: std.json.Value) ?f64 {
    return switch (val) {
        .integer => |n| @floatFromInt(n),
        .float => |f| if (std.math.isFinite(f)) f else null,
        .number_string => |s| blk: {
            const parsed = std.fmt.parseFloat(f64, s) catch break :blk null;
            break :blk if (std.math.isFinite(parsed)) parsed else null;
        },
        else => null,
    };
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const max_bytes: usize = if (request.with.get("max_bytes")) |mb|
        @intCast(mb.integer)
    else
        default_max_bytes;

    const source_items: []const std.json.Value = switch (try resolveSourceArray(arena, request)) {
        .ok => |items| items,
        .fail => |msg| return .{ .failure = msg },
    };

    const predicates = try parsePredicates(arena, request.with.get("where"));

    var filtered: std.ArrayList(std.json.Value) = .empty;
    for (source_items) |elem| {
        if (predicates.len > 0) {
            const elem_json = try std.json.Stringify.valueAlloc(arena, elem, .{});
            var matched = true;
            for (predicates) |pred| {
                const ok = try Scheduler.evalPredicateValue(
                    arena,
                    true,
                    elem_json,
                    pred.pointer orelse "",
                    pred.op,
                );
                if (!ok) {
                    matched = false;
                    break;
                }
            }
            if (!matched) continue;
        }
        try filtered.append(arena, elem);
    }

    if (request.with.get("sort_by")) |sb| {
        const sort_ptr: ?[]const u8 = if (sb.object.get("pointer")) |p| p.string else null;
        const order: SortOrder = if (sb.object.get("order")) |o|
            std.meta.stringToEnum(SortOrder, o.string).?
        else
            .asc;
        try sortItems(arena, filtered.items, sort_ptr, order);
    }

    const offset: usize = if (request.with.get("offset")) |off| @intCast(off.integer) else 0;
    const limit: ?usize = if (request.with.get("limit")) |lim| @intCast(lim.integer) else null;

    const start = @min(offset, filtered.items.len);
    const after_offset = filtered.items[start..];
    const sliced = if (limit) |lim| after_offset[0..@min(lim, after_offset.len)] else after_offset;

    var projected: std.ArrayList(std.json.Value) = try .initCapacity(arena, sliced.len);
    for (sliced, 0..) |elem, idx| {
        const proj_val: std.json.Value = if (request.with.get("select")) |sel| blk: {
            var obj: std.json.ObjectMap = .empty;
            for (sel.object.keys()) |field| {
                const ptr = sel.object.get(field).?.string;
                const val = (try resolvePointer(arena, elem, ptr)) orelse .null;
                try obj.put(arena, field, val);
            }
            break :blk .{ .object = obj };
        } else if (request.with.get("extract_pointer")) |ep|
            (try resolvePointer(arena, elem, ep.string)) orelse .null
        else if (request.with.get("template")) |tpl| blk: {
            const rendered = switch (try renderItemTemplate(
                arena,
                tpl.string,
                elem,
                idx,
                request.inputs,
                request.workflow_inputs,
            )) {
                .ok => |s| s,
                .fail => |msg| return .{ .failure = msg },
            };
            break :blk .{ .string = rendered };
        } else elem;

        projected.appendAssumeCapacity(proj_val);
    }

    const output: []const u8 = if (request.with.get("join_separator")) |sep| blk: {
        var out: std.ArrayList(u8) = .empty;
        for (projected.items, 0..) |val, idx| {
            if (idx > 0) try out.appendSlice(arena, sep.string);
            const piece = try valueToText(arena, val);
            try out.appendSlice(arena, piece);
            if (out.items.len > max_bytes) {
                return .{
                    .failure = try std.fmt.allocPrint(
                        arena,
                        "map: output exceeds max_bytes ({d})",
                        .{max_bytes},
                    ),
                };
            }
        }
        break :blk out.items;
    } else blk: {
        const json_out = try std.json.Stringify.valueAlloc(arena, projected.items, .{});
        if (json_out.len > max_bytes) {
            return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "map: output size ({d} bytes) exceeds max_bytes ({d})",
                    .{ json_out.len, max_bytes },
                ),
            };
        }
        break :blk json_out;
    };

    return .{ .output = output };
}

fn parsePredicates(arena: Allocator, maybe_where: ?std.json.Value) Allocator.Error![]const MapPredicate {
    const w = maybe_where orelse return &.{};
    switch (w) {
        .object => |obj| {
            const list = try arena.alloc(MapPredicate, 1);
            list[0] = (try decodeWhereObject(arena, obj)).ok;
            return list;
        },
        .array => |arr| {
            const list = try arena.alloc(MapPredicate, arr.items.len);
            for (arr.items, list) |elem, *dst| {
                dst.* = (try decodeWhereObject(arena, elem.object)).ok;
            }
            return list;
        },
        else => unreachable,
    }
}

const ArrayResult = union(enum) {
    ok: []const std.json.Value,
    fail: []const u8,
};

fn resolveSourceArray(arena: Allocator, request: Executor.Request) Allocator.Error!ArrayResult {
    const root: std.json.Value = blk: {
        if (request.with.get("from")) |from_val| {
            const raw = findInput(request.inputs, from_val.string) orelse return .{
                .fail = try std.fmt.allocPrint(arena, "map: unknown upstream input \"{s}\"", .{from_val.string}),
            };
            break :blk std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch return .{
                .fail = try std.fmt.allocPrint(arena, "map: upstream \"{s}\" output is not valid JSON", .{from_val.string}),
            };
        }

        const items_val = request.with.get("items").?;
        switch (items_val) {
            .array => break :blk items_val,
            .string => |tpl_str| {
                const rendered = try template.renderText(arena, tpl_str, request.inputs, request.workflow_inputs);
                if (rendered.failure) |msg| return .{ .fail = msg };
                break :blk std.json.parseFromSliceLeaky(std.json.Value, arena, rendered.output, .{}) catch return .{
                    .fail = "map: rendered \"items\" is not valid JSON",
                };
            },
            else => unreachable,
        }
    };

    const target: std.json.Value = if (request.with.get("pointer")) |ptr|
        (try resolvePointer(arena, root, ptr.string)) orelse return .{
            .fail = try std.fmt.allocPrint(arena, "map: pointer \"{s}\" not found", .{ptr.string}),
        }
    else
        root;

    if (target != .array) {
        return .{ .fail = "map: target source must resolve to a JSON array" };
    }
    return .{ .ok = target.array.items };
}

const SortKey = union(enum) {
    bool_val: bool,
    number_val: f64,
    text_val: []const u8,
    composite_val: []const u8,
    missing,

    fn rank(k: SortKey) u8 {
        return switch (k) {
            .bool_val => 0,
            .number_val => 1,
            .text_val => 2,
            .composite_val => 3,
            .missing => 4,
        };
    }
};

const SortEntry = struct {
    val: std.json.Value,
    key: SortKey,
    orig_index: usize,
};

fn sortItems(
    arena: Allocator,
    items: []std.json.Value,
    pointer: ?[]const u8,
    order: SortOrder,
) Allocator.Error!void {
    if (items.len <= 1) return;

    const entries = try arena.alloc(SortEntry, items.len);
    for (items, entries, 0..) |item, *dst, idx| {
        const key_val: ?std.json.Value = if (pointer) |ptr|
            try resolvePointer(arena, item, ptr)
        else
            item;
        dst.* = .{
            .val = item,
            .key = try buildSortKey(arena, key_val),
            .orig_index = idx,
        };
    }

    std.mem.sort(SortEntry, entries, order, sortEntryLessThan);
    for (entries, items) |e, *dst| {
        dst.* = e.val;
    }
}

fn buildSortKey(arena: Allocator, maybe_val: ?std.json.Value) Allocator.Error!SortKey {
    const v = maybe_val orelse return .missing;
    return switch (v) {
        .null => .missing,
        .bool => |b| .{ .bool_val = b },
        .integer => |n| .{ .number_val = @floatFromInt(n) },
        .float => |f| if (std.math.isFinite(f)) .{ .number_val = f } else .missing,
        .number_string => |s| blk: {
            const parsed = std.fmt.parseFloat(f64, s) catch break :blk .{ .text_val = s };
            break :blk if (std.math.isFinite(parsed)) .{ .number_val = parsed } else .{ .text_val = s };
        },
        .string => |s| .{ .text_val = s },
        .array, .object => .{ .composite_val = try std.json.Stringify.valueAlloc(arena, v, .{}) },
    };
}

fn sortEntryLessThan(order: SortOrder, a: SortEntry, b: SortEntry) bool {
    // Missing/null values always sort last, preserving original index on ties.
    if (a.key == .missing and b.key == .missing) return a.orig_index < b.orig_index;
    if (a.key == .missing) return false;
    if (b.key == .missing) return true;

    const ord = comparePresentSortKeys(a.key, b.key);
    if (ord == .eq) return a.orig_index < b.orig_index;
    return switch (order) {
        .asc => ord == .lt,
        .desc => ord == .gt,
    };
}

fn comparePresentSortKeys(a: SortKey, b: SortKey) std.math.Order {
    const ra = a.rank();
    const rb = b.rank();
    if (ra != rb) return std.math.order(ra, rb);

    return switch (a) {
        .bool_val => |ba| std.math.order(@intFromBool(ba), @intFromBool(b.bool_val)),
        .number_val => |na| std.math.order(na, b.number_val),
        .text_val => |sa| std.mem.order(u8, sa, b.text_val),
        .composite_val => |ca| std.mem.order(u8, ca, b.composite_val),
        .missing => .eq,
    };
}

const RenderResult = union(enum) {
    ok: []const u8,
    fail: []const u8,
};

fn renderItemTemplate(
    arena: Allocator,
    src: []const u8,
    item: std.json.Value,
    index: usize,
    inputs: []const Executor.Input,
    workflow_inputs: []const Executor.Input,
) Allocator.Error!RenderResult {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < src.len) {
        if (i + 2 < src.len and src[i] == '\\' and src[i + 1] == '{' and src[i + 2] == '{') {
            try out.appendSlice(arena, "{{");
            i += 3;
            continue;
        }
        if (i + 1 < src.len and src[i] == '{' and src[i + 1] == '{') {
            const close = std.mem.indexOfPos(u8, src, i + 2, "}}").?;
            const expr = std.mem.trim(u8, src[i + 2 .. close], &std.ascii.whitespace);

            if (std.mem.eql(u8, expr, "item")) {
                try out.appendSlice(arena, try valueToText(arena, item));
            } else if (std.mem.eql(u8, expr, "index")) {
                const idx_str = try std.fmt.allocPrint(arena, "{d}", .{index});
                try out.appendSlice(arena, idx_str);
            } else if (std.mem.startsWith(u8, expr, "item.")) {
                const path = expr["item.".len..];
                switch (try resolveItemDotPath(arena, item, path)) {
                    .ok => |s| try out.appendSlice(arena, s),
                    .fail => |msg| return .{ .fail = msg },
                }
            } else if (std.mem.startsWith(u8, expr, "item/")) {
                const ptr = expr["item".len..];
                if (item != .object and item != .array and item != .null) {
                    return .{
                        .fail = try std.fmt.allocPrint(
                            arena,
                            "map: cannot access \"{{{{{s}}}}}\" on non-composite item",
                            .{expr},
                        ),
                    };
                }
                if (try resolvePointer(arena, item, ptr)) |v| {
                    try out.appendSlice(arena, try valueToText(arena, v));
                }
            } else if (try lookupUpstreamPlaceholder(arena, expr, inputs, workflow_inputs)) |val| {
                try out.appendSlice(arena, val);
            } else {
                return .{
                    .fail = try std.fmt.allocPrint(arena, "map: missing template value \"{s}\"", .{expr}),
                };
            }

            i = close + 2;
            continue;
        }
        try out.append(arena, src[i]);
        i += 1;
    }
    return .{ .ok = out.items };
}

fn resolveItemDotPath(arena: Allocator, root: std.json.Value, path: []const u8) Allocator.Error!RenderResult {
    var cur = root;
    var it = std.mem.splitScalar(u8, path, '.');
    while (it.next()) |seg| {
        cur = switch (cur) {
            .object => |obj| obj.get(seg) orelse return .{ .ok = "" },
            .array => |arr| blk: {
                const idx = std.fmt.parseInt(usize, seg, 10) catch return .{
                    .fail = try std.fmt.allocPrint(
                        arena,
                        "map: invalid array index \"{s}\" in \"{{{{item.{s}}}}}\"",
                        .{ seg, path },
                    ),
                };
                if (idx >= arr.items.len) return .{ .ok = "" };
                break :blk arr.items[idx];
            },
            .null => return .{ .ok = "" },
            else => return .{
                .fail = try std.fmt.allocPrint(
                    arena,
                    "map: cannot access \"{{{{item.{s}}}}}\" on scalar item",
                    .{path},
                ),
            },
        };
    }
    return .{ .ok = try valueToText(arena, cur) };
}

fn lookupUpstreamPlaceholder(
    arena: Allocator,
    expr: []const u8,
    inputs: []const Executor.Input,
    workflow_inputs: []const Executor.Input,
) Allocator.Error!?[]const u8 {
    if (std.mem.eql(u8, expr, "inputs")) {
        var obj: std.json.ObjectMap = .empty;
        for (workflow_inputs) |wi| try obj.put(arena, wi.node, .{ .string = wi.output });
        for (inputs) |in| try obj.put(arena, in.node, .{ .string = in.output });
        return try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = obj }, .{});
    }
    if (std.mem.startsWith(u8, expr, "inputs.")) {
        const key = expr["inputs.".len..];
        if (findInput(workflow_inputs, key)) |val| return val;
        return findInput(inputs, key);
    }
    if (findInput(inputs, expr)) |val| return val;
    if (findInput(workflow_inputs, expr)) |val| return val;
    return null;
}

fn valueToText(arena: Allocator, val: std.json.Value) Allocator.Error![]const u8 {
    return switch (val) {
        .string => |s| s,
        .integer => |n| std.fmt.allocPrint(arena, "{d}", .{n}),
        .float => |f| std.fmt.allocPrint(arena, "{d}", .{f}),
        .number_string => |s| s,
        .bool => |b| if (b) "true" else "false",
        .null => "",
        .array, .object => std.json.Stringify.valueAlloc(arena, val, .{}),
    };
}

fn checkItemTemplateSyntax(src: []const u8) ?[]const u8 {
    var i: usize = 0;
    while (i < src.len) {
        if (i + 2 < src.len and src[i] == '\\' and src[i + 1] == '{' and src[i + 2] == '{') {
            i += 3;
            continue;
        }
        if (i + 1 < src.len and src[i] == '{' and src[i + 1] == '{') {
            const close = std.mem.indexOfPos(u8, src, i + 2, "}}") orelse
                return "map: unclosed \"{{\" placeholder in \"template\"";
            const expr = std.mem.trim(u8, src[i + 2 .. close], &std.ascii.whitespace);
            if (expr.len == 0) return "map: empty \"{{}}\" placeholder in \"template\"";
            if (std.mem.startsWith(u8, expr, "item.")) {
                const path = expr["item.".len..];
                if (path.len == 0) return "map: invalid empty field in \"{{item.}}\"";
                var it = std.mem.splitScalar(u8, path, '.');
                while (it.next()) |seg| {
                    if (seg.len == 0) return "map: invalid empty segment in \"{{item.*}}\" placeholder";
                }
            } else if (std.mem.startsWith(u8, expr, "item/")) {
                const ptr = expr["item".len..];
                if (!workflow.validateJsonPointer(ptr)) {
                    return "map: invalid RFC 6901 JSON pointer in \"{{item/...}}\" placeholder";
                }
            }
            i = close + 2;
            continue;
        }
        i += 1;
    }
    return null;
}

fn validateMapTemplateReferences(
    arena: Allocator,
    src: []const u8,
    refs: Executor.References,
) Allocator.Error!?[]const u8 {
    var i: usize = 0;
    while (i < src.len) {
        if (i + 2 < src.len and src[i] == '\\' and src[i + 1] == '{' and src[i + 2] == '{') {
            i += 3;
            continue;
        }
        if (i + 1 < src.len and src[i] == '{' and src[i + 1] == '{') {
            const close = std.mem.indexOfPos(u8, src, i + 2, "}}") orelse
                return "map: unclosed \"{{\" placeholder in \"template\"";
            const expr = std.mem.trim(u8, src[i + 2 .. close], &std.ascii.whitespace);
            if (std.mem.eql(u8, expr, "item") or
                std.mem.eql(u8, expr, "index") or
                std.mem.startsWith(u8, expr, "item.") or
                std.mem.startsWith(u8, expr, "item/") or
                std.mem.eql(u8, expr, "inputs"))
            {
                // Valid built-in per-element or inputs binding.
            } else if (std.mem.startsWith(u8, expr, "inputs.")) {
                const key = expr["inputs.".len..];
                if (workflow.findInputSpec(refs.inputs, key) == null and !refs.dependsOn(key)) {
                    return try std.fmt.allocPrint(
                        arena,
                        "map: unknown template input \"{{{{{s}}}}}\": \"{s}\" is neither a declared workflow input nor in depends_on",
                        .{ expr, key },
                    );
                }
            } else {
                if (!refs.dependsOn(expr) and workflow.findInputSpec(refs.inputs, expr) == null) {
                    return try std.fmt.allocPrint(
                        arena,
                        "map: unknown template reference \"{{{{{s}}}}}\": not in depends_on or workflow inputs",
                        .{expr},
                    );
                }
            }
            i = close + 2;
            continue;
        }
        i += 1;
    }
    return null;
}

fn validateUpstreamTemplateSyntax(arena: Allocator, text: []const u8) Allocator.Error!?[]const u8 {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    if (try template.validateConfig(arena, m)) |problem| {
        return try std.fmt.allocPrint(arena, "map: {s}", .{problem});
    }
    return null;
}

fn findInput(inputs: []const Executor.Input, name: []const u8) ?[]const u8 {
    for (inputs) |in| {
        if (std.mem.eql(u8, in.node, name)) return in.output;
    }
    return null;
}

fn resolvePointer(arena: Allocator, root: std.json.Value, pointer: []const u8) Allocator.Error!?std.json.Value {
    if (pointer.len == 0) return root;
    var cur = root;
    var it = std.mem.splitScalar(u8, pointer[1..], '/');
    while (it.next()) |raw_tok| {
        const tok = try unescapePointerToken(arena, raw_tok);
        cur = switch (cur) {
            .object => |obj| obj.get(tok) orelse return null,
            .array => |arr| blk: {
                if (tok.len > 1 and tok[0] == '0') return null;
                const idx = std.fmt.parseInt(usize, tok, 10) catch return null;
                if (idx >= arr.items.len) return null;
                break :blk arr.items[idx];
            },
            else => return null,
        };
    }
    return cur;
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

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn validateReferencesVTable(
    _: ?*const anyopaque,
    arena: Allocator,
    with: std.json.ObjectMap,
    refs: Executor.References,
) Allocator.Error!?[]const u8 {
    return validateConfigReferences(arena, with, refs);
}

fn executeVTable(
    _: ?*const anyopaque,
    arena: Allocator,
    _: Io,
    request: Executor.Request,
) Executor.ExecuteError!Executor.Outcome {
    return eval(arena, request);
}

const testing = std.testing;

fn parseJsonObject(arena: Allocator, src: []const u8) !std.json.ObjectMap {
    const val = try std.json.parseFromSliceLeaky(std.json.Value, arena, src, .{});
    return val.object;
}

test "map validates config options and references strictly" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Must specify exactly one of from or items.
    try testing.expect((try validateConfig(a, try parseJsonObject(a, "{}"))) != null);
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","items":[1,2]}
    ))) != null);
    // Unknown option.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","unknown":true}
    ))) != null);
    // Multiple projections rejected.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","extract_pointer":"/id","template":"{{item.id}}"}
    ))) != null);
    // Invalid where (multiple operators or missing operator).
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","where":{"pointer":"/x"}}
    ))) != null);
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","where":{"equals":"a","contains":"b"}}
    ))) != null);
    // Invalid sort_by order.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","sort_by":{"order":"random"}}
    ))) != null);
    // Invalid item placeholder syntax.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","template":"{{item.}}"}
    ))) != null);

    // Valid template with {{item}}, {{index}}, {{item.*}}, {{item/...}}, and {{inputs.topic}}.
    const valid = try parseJsonObject(a,
        \\{"from":"ranked","template":"[{{index}}] ({{inputs.topic}}) {{item.title}} - {{item/meta/author}}: {{item}}"}
    );
    try testing.expectEqual(null, try validateConfig(a, valid));
    // Missing `ranked` in depends_on.
    try testing.expect((try validateConfigReferences(a, valid, .{
        .inputs = &.{.{ .name = "topic", .type = .string }},
        .depends_on = &.{},
    })) != null);
    // Missing `topic` in workflow inputs.
    try testing.expect((try validateConfigReferences(a, valid, .{
        .inputs = &.{},
        .depends_on = &.{"ranked"},
    })) != null);
    // Both present -> valid!
    try testing.expectEqual(null, try validateConfigReferences(a, valid, .{
        .inputs = &.{.{ .name = "topic", .type = .string }},
        .depends_on = &.{"ranked"},
    }));
}

test "map filters with where, sorts numerically and stably, slices with offset/limit, and projects with select" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const upstream_json =
        \\{"results":[
        \\  {"id":"doc-a","score":0.82,"tag":"prod","meta":{"owner":"ada"}},
        \\  {"id":"doc-b","score":0.95,"tag":"prod","meta":{"owner":"bob"}},
        \\  {"id":"doc-c","score":0.40,"tag":"prod","meta":{"owner":"cat"}},
        \\  {"id":"doc-d","score":0.82,"tag":"prod","meta":{"owner":"dan"}},
        \\  {"id":"doc-e","score":0.99,"tag":"draft","meta":{"owner":"eve"}}
        \\]}
    ;

    const with = try parseJsonObject(a,
        \\{
        \\  "from": "search",
        \\  "pointer": "/results",
        \\  "where": [
        \\    {"pointer": "/score", "gte": 0.5},
        \\    {"pointer": "/tag", "starts_with": "pr"}
        \\  ],
        \\  "sort_by": {"pointer": "/score", "order": "desc"},
        \\  "offset": 0,
        \\  "limit": 3,
        \\  "select": {
        \\    "id": "/id",
        \\    "score": "/score",
        \\    "owner": "/meta/owner"
        \\  }
        \\}
    );
    try testing.expectEqual(null, try validateConfig(a, with));

    const out = try eval(a, .{
        .node_id = "top_prod",
        .with = with,
        .inputs = &.{.{ .node = "search", .output = upstream_json }},
    });
    try testing.expectEqual(null, out.failure);
    // Notice doc-a and doc-d tie at 0.82 and preserve stable original order (doc-a before doc-d).
    try testing.expectEqualStrings(
        \\[{"id":"doc-b","score":0.95,"owner":"bob"},{"id":"doc-a","score":0.82,"owner":"ada"},{"id":"doc-d","score":0.82,"owner":"dan"}]
    , out.output);
}

test "map supports inline items, extract_pointer, template with join_separator, and max_bytes guard" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Template rendering + join_separator + offset/limit.
    const with_tpl = try parseJsonObject(a,
        \\{
        \\  "items": [
        \\    {"name": "zeta", "note": ""},
        \\    {"name": "alpha", "note": "first"},
        \\    {"name": "beta", "note": "second"}
        \\  ],
        \\  "where": {"pointer": "/note", "is_empty": false},
        \\  "sort_by": {"pointer": "/name", "order": "asc"},
        \\  "template": "- #{{index}} [{{inputs.env}}] {{item.name}}: {{item/note}}",
        \\  "join_separator": "\n"
        \\}
    );
    try testing.expectEqual(null, try validateConfig(a, with_tpl));
    const res_tpl = try eval(a, .{
        .node_id = "bullets",
        .with = with_tpl,
        .workflow_inputs = &.{.{ .node = "env", .output = "prod" }},
    });
    try testing.expectEqual(null, res_tpl.failure);
    try testing.expectEqualStrings(
        "- #0 [prod] alpha: first\n- #1 [prod] beta: second",
        res_tpl.output,
    );

    // extract_pointer on filtered items.
    const with_ep = try parseJsonObject(a,
        \\{
        \\  "items": [{"k": 10}, {"k": 2}, {"k": 7}],
        \\  "sort_by": {"pointer": "/k", "order": "asc"},
        \\  "offset": 1,
        \\  "extract_pointer": "/k"
        \\}
    );
    const res_ep = try eval(a, .{ .node_id = "ep", .with = with_ep });
    try testing.expectEqual(null, res_ep.failure);
    try testing.expectEqualStrings("[7,10]", res_ep.output);

    // max_bytes enforcement.
    const with_cap = try parseJsonObject(a,
        \\{"items":["abcdefghij","klmnopqrst"],"max_bytes":10}
    );
    const res_cap = try eval(a, .{ .node_id = "cap", .with = with_cap });
    try testing.expect(res_cap.failure != null);
    try testing.expect(std.mem.indexOf(u8, res_cap.failure.?, "max_bytes") != null);
}
