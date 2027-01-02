//! Reduces upstream node outputs or JSON arrays via `collect`, `concat`,
//! `flatten`, numeric `stats`, or categorical majority `vote`.
//!
//! Portable across native and WASM targets (zero OS or network I/O). Pairs
//! directly with parallel `rank` branches (hybrid retrieval deduplication via
//! `op: flatten` + `dedupe_pointer: "/id"`), numeric `when` routing (`op: stats`
//! + `value_pointer: "/score"`), and multi-judge consensus (`op: vote`).

const std = @import("std");
const Executor = @import("../Executor.zig");
const workflow = @import("../workflow.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Op = enum {
    collect,
    concat,
    flatten,
    stats,
    vote,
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
        const known = std.mem.eql(u8, key, "op") or
            std.mem.eql(u8, key, "from") or
            std.mem.eql(u8, key, "sources") or
            std.mem.eql(u8, key, "pointer") or
            std.mem.eql(u8, key, "value_pointer") or
            std.mem.eql(u8, key, "dedupe_pointer") or
            std.mem.eql(u8, key, "dedupe") or
            std.mem.eql(u8, key, "separator") or
            std.mem.eql(u8, key, "limit") or
            std.mem.eql(u8, key, "keyed") or
            std.mem.eql(u8, key, "trim");
        if (!known) return try std.fmt.allocPrint(arena, "aggregate: unknown option \"{s}\"", .{key});
    }

    var op: Op = .collect;
    if (with.get("op")) |op_val| {
        if (op_val != .string) {
            return "aggregate: \"op\" must be \"collect\", \"concat\", \"flatten\", \"stats\", or \"vote\"";
        }
        op = std.meta.stringToEnum(Op, op_val.string) orelse
            return "aggregate: \"op\" must be \"collect\", \"concat\", \"flatten\", \"stats\", or \"vote\"";
    }

    const has_from = with.get("from") != null;
    const has_sources = with.get("sources") != null;
    if (has_from and has_sources) {
        return "aggregate: cannot combine \"from\" and \"sources\"";
    }

    if (with.get("from")) |f| {
        if (f != .string or f.string.len == 0) {
            return "aggregate: \"from\" must be a non-empty upstream node ID";
        }
    }

    if (with.get("sources")) |s| {
        if (s != .array or s.array.items.len == 0) {
            return "aggregate: \"sources\" must be a non-empty list of upstream node IDs";
        }
        for (s.array.items, 0..) |item, idx| {
            if (item != .string or item.string.len == 0) {
                return "aggregate: \"sources\" items must be non-empty strings";
            }
            for (s.array.items[0..idx]) |prev| {
                if (std.mem.eql(u8, prev.string, item.string)) {
                    return try std.fmt.allocPrint(
                        arena,
                        "aggregate: duplicate node \"{s}\" in \"sources\"",
                        .{item.string},
                    );
                }
            }
        }
    }

    inline for (.{
        .{ "pointer", "aggregate: \"pointer\" must be a valid RFC 6901 JSON pointer" },
        .{ "value_pointer", "aggregate: \"value_pointer\" must be a valid RFC 6901 JSON pointer" },
        .{ "dedupe_pointer", "aggregate: \"dedupe_pointer\" must be a valid RFC 6901 JSON pointer" },
    }) |pair| {
        if (with.get(pair[0])) |v| {
            if (v != .string or !workflow.validateJsonPointer(v.string)) return pair[1];
        }
    }

    if (with.get("dedupe")) |d| {
        if (d != .bool) return "aggregate: \"dedupe\" must be a boolean";
    }

    if (with.get("separator")) |sep| {
        if (sep != .string) return "aggregate: \"separator\" must be a string";
    }

    if (with.get("limit")) |lim| {
        if (lim != .integer or lim.integer <= 0) {
            return "aggregate: \"limit\" must be a positive integer";
        }
    }

    if (with.get("keyed")) |k| {
        if (k != .bool) return "aggregate: \"keyed\" must be a boolean";
        if (k.bool and op != .collect) {
            return "aggregate: \"keyed\" is only supported when \"op\" is \"collect\"";
        }
    }

    if (with.get("trim")) |tr| {
        if (tr != .bool) return "aggregate: \"trim\" must be a boolean";
    }

    return null;
}

pub fn validateConfigReferences(arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    if (refs.depends_on.len == 0) {
        return "aggregate node must declare at least one upstream dependency in depends_on";
    }
    if (with.get("from")) |from| {
        if (!refs.dependsOn(from.string)) {
            return try std.fmt.allocPrint(
                arena,
                "aggregate \"from\" node \"{s}\" must be listed in depends_on",
                .{from.string},
            );
        }
    }
    if (with.get("sources")) |sources| {
        for (sources.array.items) |item| {
            if (!refs.dependsOn(item.string)) {
                return try std.fmt.allocPrint(
                    arena,
                    "aggregate \"sources\" node \"{s}\" must be listed in depends_on",
                    .{item.string},
                );
            }
        }
    }
    return null;
}

const SourceItem = struct {
    node: []const u8,
    val: std.json.Value,
};

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const op: Op = if (request.with.get("op")) |v|
        std.meta.stringToEnum(Op, v.string).?
    else
        .collect;
    const pointer: ?[]const u8 = if (request.with.get("pointer")) |v| v.string else null;
    const value_pointer: ?[]const u8 = if (request.with.get("value_pointer")) |v| v.string else null;
    const dedupe_pointer: ?[]const u8 = if (request.with.get("dedupe_pointer")) |v| v.string else null;
    const dedupe: bool = if (request.with.get("dedupe")) |v| v.bool else (dedupe_pointer != null);
    const separator: []const u8 = if (request.with.get("separator")) |v| v.string else "\n";
    const limit: ?usize = if (request.with.get("limit")) |v| @intCast(v.integer) else null;
    const keyed: bool = if (request.with.get("keyed")) |v| v.bool else false;
    const do_trim: bool = if (request.with.get("trim")) |v| v.bool else (op == .vote);

    const collected = switch (try collectSourceItems(arena, request, op, pointer)) {
        .ok => |items| items,
        .fail => |msg| return .{ .failure = msg },
    };

    return switch (op) {
        .collect => evalCollect(arena, collected, value_pointer, dedupe, dedupe_pointer, limit, keyed, do_trim),
        .concat => evalConcat(arena, collected, value_pointer, dedupe, dedupe_pointer, limit, separator, do_trim),
        .flatten => evalFlatten(arena, collected, dedupe, dedupe_pointer, limit),
        .stats => evalStats(arena, collected, value_pointer, dedupe, dedupe_pointer, limit),
        .vote => evalVote(arena, collected, value_pointer, dedupe, dedupe_pointer, limit, do_trim),
    };
}

const ItemsResult = union(enum) {
    ok: []const SourceItem,
    fail: []const u8,
};

fn collectSourceItems(
    arena: Allocator,
    request: Executor.Request,
    op: Op,
    pointer: ?[]const u8,
) Allocator.Error!ItemsResult {
    var list: std.ArrayList(SourceItem) = .empty;

    if (request.with.get("from")) |from_val| {
        const raw = findInput(request.inputs, from_val.string) orelse return .{
            .fail = try std.fmt.allocPrint(
                arena,
                "aggregate: unknown upstream input \"{s}\"",
                .{from_val.string},
            ),
        };
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch return .{
            .fail = try std.fmt.allocPrint(
                arena,
                "aggregate: upstream \"{s}\" output is not valid JSON",
                .{from_val.string},
            ),
        };
        const target = if (pointer) |ptr|
            (try resolvePointer(arena, parsed, ptr)) orelse return .{
                .fail = try std.fmt.allocPrint(
                    arena,
                    "aggregate: pointer \"{s}\" not found in \"{s}\"",
                    .{ ptr, from_val.string },
                ),
            }
        else
            parsed;

        if (target != .array) {
            return .{
                .fail = try std.fmt.allocPrint(
                    arena,
                    "aggregate: \"from\" source \"{s}\" must resolve to a JSON array",
                    .{from_val.string},
                ),
            };
        }
        for (target.array.items) |elem| {
            try list.append(arena, .{ .node = from_val.string, .val = elem });
        }
        return .{ .ok = list.items };
    }

    if (request.with.get("sources")) |sources_val| {
        for (sources_val.array.items) |src_name| {
            const raw = findInput(request.inputs, src_name.string) orelse continue;
            if (try appendNodeInput(arena, src_name.string, raw, op, pointer, &list)) |err_msg| {
                return .{ .fail = err_msg };
            }
        }
        return .{ .ok = list.items };
    }

    for (request.inputs) |in| {
        if (try appendNodeInput(arena, in.node, in.output, op, pointer, &list)) |err_msg| {
            return .{ .fail = err_msg };
        }
    }
    return .{ .ok = list.items };
}

fn appendNodeInput(
    arena: Allocator,
    node_id: []const u8,
    raw: []const u8,
    op: Op,
    pointer: ?[]const u8,
    list: *std.ArrayList(SourceItem),
) Allocator.Error!?[]const u8 {
    if (pointer) |ptr| {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch {
            return try std.fmt.allocPrint(
                arena,
                "aggregate: upstream \"{s}\" output is not valid JSON for pointer \"{s}\"",
                .{ node_id, ptr },
            );
        };
        const pointed = (try resolvePointer(arena, parsed, ptr)) orelse {
            return try std.fmt.allocPrint(
                arena,
                "aggregate: pointer \"{s}\" not found in \"{s}\"",
                .{ ptr, node_id },
            );
        };
        if ((op == .stats or op == .vote) and pointed == .array) {
            for (pointed.array.items) |elem| {
                try list.append(arena, .{ .node = node_id, .val = elem });
            }
        } else {
            try list.append(arena, .{ .node = node_id, .val = pointed });
        }
        return null;
    }

    const trimmed = std.mem.trim(u8, raw, &std.ascii.whitespace);
    if (op == .flatten) {
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, trimmed, .{}) catch {
            return try std.fmt.allocPrint(
                arena,
                "aggregate: flatten source \"{s}\" is not valid JSON",
                .{node_id},
            );
        };
        if (parsed != .array) {
            return try std.fmt.allocPrint(
                arena,
                "aggregate: flatten source \"{s}\" must be a JSON array",
                .{node_id},
            );
        }
        try list.append(arena, .{ .node = node_id, .val = parsed });
        return null;
    }

    const val: std.json.Value = if (trimmed.len > 0)
        std.json.parseFromSliceLeaky(std.json.Value, arena, trimmed, .{}) catch .{ .string = raw }
    else
        .{ .string = raw };

    if ((op == .stats or op == .vote) and val == .array) {
        for (val.array.items) |elem| {
            try list.append(arena, .{ .node = node_id, .val = elem });
        }
    } else {
        try list.append(arena, .{ .node = node_id, .val = val });
    }
    return null;
}

fn evalCollect(
    arena: Allocator,
    items: []const SourceItem,
    value_pointer: ?[]const u8,
    dedupe: bool,
    dedupe_pointer: ?[]const u8,
    limit: ?usize,
    keyed: bool,
    do_trim: bool,
) Allocator.Error!Executor.Outcome {
    var mapped: std.ArrayList(SourceItem) = .empty;
    for (items) |it| {
        const extracted = if (value_pointer) |vp|
            (try resolvePointer(arena, it.val, vp)) orelse return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "aggregate: value_pointer \"{s}\" not found in \"{s}\"",
                    .{ vp, it.node },
                ),
            }
        else
            it.val;
        const final_val: std.json.Value = if (do_trim and extracted == .string)
            .{ .string = std.mem.trim(u8, extracted.string, &std.ascii.whitespace) }
        else
            extracted;
        try mapped.append(arena, .{ .node = it.node, .val = final_val });
    }

    const filtered = try filterDedupeAndLimit(arena, mapped.items, dedupe, dedupe_pointer, limit);

    if (keyed) {
        const KeyedEntry = struct {
            node: []const u8,
            value: std.json.Value,
        };
        const out = try arena.alloc(KeyedEntry, filtered.len);
        for (filtered, out) |it, *dst| {
            dst.* = .{ .node = it.node, .value = it.val };
        }
        return .{ .output = try std.json.Stringify.valueAlloc(arena, out, .{}) };
    }

    const out = try arena.alloc(std.json.Value, filtered.len);
    for (filtered, out) |it, *dst| dst.* = it.val;
    return .{ .output = try std.json.Stringify.valueAlloc(arena, out, .{}) };
}

fn evalConcat(
    arena: Allocator,
    items: []const SourceItem,
    value_pointer: ?[]const u8,
    dedupe: bool,
    dedupe_pointer: ?[]const u8,
    limit: ?usize,
    separator: []const u8,
    do_trim: bool,
) Allocator.Error!Executor.Outcome {
    const pre_filtered = if (dedupe_pointer != null)
        try filterDedupeAndLimit(arena, items, dedupe, dedupe_pointer, null)
    else
        items;

    var pieces: std.ArrayList([]const u8) = .empty;
    for (pre_filtered) |it| {
        const target = if (value_pointer) |vp|
            (try resolvePointer(arena, it.val, vp)) orelse return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "aggregate: value_pointer \"{s}\" not found in \"{s}\"",
                    .{ vp, it.node },
                ),
            }
        else
            it.val;

        const raw_str = try jsonValueToText(arena, target);
        const piece = if (do_trim) std.mem.trim(u8, raw_str, &std.ascii.whitespace) else raw_str;

        if (dedupe and dedupe_pointer == null) {
            var seen = false;
            for (pieces.items) |existing| {
                if (std.mem.eql(u8, existing, piece)) {
                    seen = true;
                    break;
                }
            }
            if (seen) continue;
        }
        try pieces.append(arena, piece);
        if (limit) |lim| {
            if (pieces.items.len >= lim) break;
        }
    }

    var buf: std.ArrayList(u8) = .empty;
    for (pieces.items, 0..) |piece, idx| {
        if (idx > 0) try buf.appendSlice(arena, separator);
        try buf.appendSlice(arena, piece);
    }
    return .{ .output = buf.items };
}

fn evalFlatten(
    arena: Allocator,
    items: []const SourceItem,
    dedupe: bool,
    dedupe_pointer: ?[]const u8,
    limit: ?usize,
) Allocator.Error!Executor.Outcome {
    var flat: std.ArrayList(SourceItem) = .empty;
    for (items) |it| {
        if (it.val != .array) {
            return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "aggregate: flatten source \"{s}\" must be a JSON array",
                    .{it.node},
                ),
            };
        }
        for (it.val.array.items) |elem| {
            try flat.append(arena, .{ .node = it.node, .val = elem });
        }
    }

    const filtered = try filterDedupeAndLimit(arena, flat.items, dedupe, dedupe_pointer, limit);
    const out = try arena.alloc(std.json.Value, filtered.len);
    for (filtered, out) |it, *dst| dst.* = it.val;
    return .{ .output = try std.json.Stringify.valueAlloc(arena, out, .{}) };
}

fn evalStats(
    arena: Allocator,
    items: []const SourceItem,
    value_pointer: ?[]const u8,
    dedupe: bool,
    dedupe_pointer: ?[]const u8,
    limit: ?usize,
) Allocator.Error!Executor.Outcome {
    const filtered = try filterDedupeAndLimit(arena, items, dedupe, dedupe_pointer, limit);
    if (filtered.len == 0) {
        return .{ .failure = "aggregate: stats requires at least one numeric value" };
    }

    var sum: f64 = 0.0;
    var min_v: f64 = std.math.inf(f64);
    var max_v: f64 = -std.math.inf(f64);

    for (filtered, 0..) |it, idx| {
        const target = if (value_pointer) |vp|
            (try resolvePointer(arena, it.val, vp)) orelse return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "aggregate: stats item {d} missing value_pointer \"{s}\"",
                    .{ idx, vp },
                ),
            }
        else
            it.val;

        const num = parseFiniteNumber(target) orelse return .{
            .failure = try std.fmt.allocPrint(
                arena,
                "aggregate: stats item {d} from \"{s}\" is not a finite number",
                .{ idx, it.node },
            ),
        };
        sum += num;
        if (num < min_v) min_v = num;
        if (num > max_v) max_v = num;
    }

    const count = filtered.len;
    const mean = sum / @as(f64, @floatFromInt(count));

    const StatsPayload = struct {
        count: usize,
        sum: f64,
        min: f64,
        max: f64,
        mean: f64,

        pub fn jsonStringify(s: @This(), jw: anytype) !void {
            try jw.beginObject();
            try jw.objectField("count");
            try jw.write(s.count);
            try jw.objectField("sum");
            try jw.write(cleanFloat(s.sum));
            try jw.objectField("min");
            try jw.write(cleanFloat(s.min));
            try jw.objectField("max");
            try jw.write(cleanFloat(s.max));
            try jw.objectField("mean");
            try jw.write(cleanFloat(s.mean));
            try jw.endObject();
        }
    };

    return .{
        .output = try std.json.Stringify.valueAlloc(arena, StatsPayload{
            .count = count,
            .sum = sum,
            .min = min_v,
            .max = max_v,
            .mean = mean,
        }, .{}),
    };
}

fn evalVote(
    arena: Allocator,
    items: []const SourceItem,
    value_pointer: ?[]const u8,
    dedupe: bool,
    dedupe_pointer: ?[]const u8,
    limit: ?usize,
    do_trim: bool,
) Allocator.Error!Executor.Outcome {
    const filtered = try filterDedupeAndLimit(arena, items, dedupe, dedupe_pointer, limit);
    if (filtered.len == 0) {
        return .{ .failure = "aggregate: vote requires at least one candidate value" };
    }

    const TallyItem = struct {
        label: []const u8,
        count: usize,

        fn lessThan(_: void, a: @This(), b: @This()) bool {
            return std.mem.lessThan(u8, a.label, b.label);
        }
    };

    var tallies: std.ArrayList(TallyItem) = .empty;
    for (filtered, 0..) |it, idx| {
        const target = if (value_pointer) |vp|
            (try resolvePointer(arena, it.val, vp)) orelse return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "aggregate: vote item {d} missing value_pointer \"{s}\"",
                    .{ idx, vp },
                ),
            }
        else
            it.val;

        const raw_label = (try scalarToVoteLabel(arena, target)) orelse return .{
            .failure = try std.fmt.allocPrint(
                arena,
                "aggregate: vote item {d} from \"{s}\" must be a string or scalar",
                .{ idx, it.node },
            ),
        };
        const label = if (do_trim) std.mem.trim(u8, raw_label, &std.ascii.whitespace) else raw_label;
        if (label.len == 0) {
            return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "aggregate: vote item {d} from \"{s}\" must not be empty",
                    .{ idx, it.node },
                ),
            };
        }

        var found = false;
        for (tallies.items) |*entry| {
            if (std.mem.eql(u8, entry.label, label)) {
                entry.count += 1;
                found = true;
                break;
            }
        }
        if (!found) {
            try tallies.append(arena, .{ .label = label, .count = 1 });
        }
    }

    // Sort lexicographically so ties break deterministically and tally object order is stable.
    std.mem.sort(TallyItem, tallies.items, {}, TallyItem.lessThan);

    var winner = tallies.items[0];
    for (tallies.items[1..]) |entry| {
        if (entry.count > winner.count) {
            winner = entry;
        }
    }

    var tally_map: std.json.ObjectMap = .empty;
    for (tallies.items) |entry| {
        try tally_map.put(arena, entry.label, .{ .integer = @intCast(entry.count) });
    }

    const total = filtered.len;
    const VotePayload = struct {
        winner: []const u8,
        count: usize,
        total: usize,
        unanimous: bool,
        tally: std.json.Value,
    };

    return .{
        .output = try std.json.Stringify.valueAlloc(arena, VotePayload{
            .winner = winner.label,
            .count = winner.count,
            .total = total,
            .unanimous = winner.count == total,
            .tally = .{ .object = tally_map },
        }, .{}),
    };
}

fn filterDedupeAndLimit(
    arena: Allocator,
    items: []const SourceItem,
    dedupe: bool,
    dedupe_pointer: ?[]const u8,
    limit: ?usize,
) Allocator.Error![]const SourceItem {
    if (!dedupe and dedupe_pointer == null and limit == null) return items;

    var out: std.ArrayList(SourceItem) = .empty;
    var seen_keys: std.ArrayList([]const u8) = .empty;

    for (items) |it| {
        if (dedupe or dedupe_pointer != null) {
            const maybe_key: ?[]const u8 = if (dedupe_pointer) |dp| blk: {
                const pointed = (try resolvePointer(arena, it.val, dp)) orelse break :blk null;
                if (pointed == .null) break :blk null;
                break :blk try canonicalKey(arena, pointed);
            } else try canonicalKey(arena, it.val);

            if (maybe_key) |key| {
                var duplicate = false;
                for (seen_keys.items) |prev| {
                    if (std.mem.eql(u8, prev, key)) {
                        duplicate = true;
                        break;
                    }
                }
                if (duplicate) continue;
                try seen_keys.append(arena, key);
            }
        }

        try out.append(arena, it);
        if (limit) |lim| {
            if (out.items.len >= lim) break;
        }
    }
    return out.items;
}

fn canonicalKey(arena: Allocator, val: std.json.Value) Allocator.Error![]const u8 {
    return switch (val) {
        .string => |s| try std.fmt.allocPrint(arena, "s:{s}", .{s}),
        .integer => |n| try std.fmt.allocPrint(arena, "n:{d}", .{n}),
        .float => |f| try std.fmt.allocPrint(arena, "n:{d}", .{cleanFloat(f)}),
        .number_string => |s| try std.fmt.allocPrint(arena, "n:{s}", .{s}),
        .bool => |b| if (b) "b:true" else "b:false",
        .null => "null",
        .array, .object => try std.fmt.allocPrint(
            arena,
            "j:{s}",
            .{try std.json.Stringify.valueAlloc(arena, val, .{})},
        ),
    };
}

fn jsonValueToText(arena: Allocator, val: std.json.Value) Allocator.Error![]const u8 {
    return switch (val) {
        .string => |s| s,
        .integer => |n| std.fmt.allocPrint(arena, "{d}", .{n}),
        .float => |f| std.fmt.allocPrint(arena, "{d}", .{cleanFloat(f)}),
        .number_string => |s| s,
        .bool => |b| if (b) "true" else "false",
        .null => "",
        .array, .object => std.json.Stringify.valueAlloc(arena, val, .{}),
    };
}

fn scalarToVoteLabel(arena: Allocator, val: std.json.Value) Allocator.Error!?[]const u8 {
    return switch (val) {
        .string => |s| s,
        .integer => |n| try std.fmt.allocPrint(arena, "{d}", .{n}),
        .float => |f| try std.fmt.allocPrint(arena, "{d}", .{cleanFloat(f)}),
        .number_string => |s| s,
        .bool => |b| if (b) "true" else "false",
        .null, .array, .object => null,
    };
}

fn parseFiniteNumber(val: std.json.Value) ?f64 {
    const num: f64 = switch (val) {
        .float => |f| f,
        .integer => |i| @floatFromInt(i),
        .number_string => |s| std.fmt.parseFloat(f64, s) catch return null,
        .string => |s| blk: {
            const trimmed = std.mem.trim(u8, s, &std.ascii.whitespace);
            if (trimmed.len == 0) return null;
            break :blk std.fmt.parseFloat(f64, trimmed) catch return null;
        },
        else => return null,
    };
    return if (std.math.isFinite(num)) num else null;
}

fn cleanFloat(v: f64) f64 {
    if (!std.math.isFinite(v)) return 0.0;
    const r = @round(v * 1_000_000_000.0) / 1_000_000_000.0;
    return if (r == 0.0) 0.0 else r;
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
                if (token.len > 1 and token[0] == '0') return null;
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

fn validateVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap) Allocator.Error!?[]const u8 {
    return validateConfig(arena, with);
}

fn validateReferencesVTable(_: ?*const anyopaque, arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    return validateConfigReferences(arena, with, refs);
}

fn executeVTable(_: ?*const anyopaque, arena: Allocator, _: Io, request: Executor.Request) Executor.ExecuteError!Executor.Outcome {
    return eval(arena, request);
}

const testing = std.testing;

fn parseJsonMap(arena: Allocator, src: []const u8) !std.json.ObjectMap {
    const val = try std.json.parseFromSliceLeaky(std.json.Value, arena, src, .{});
    return val.object;
}

test "aggregate validates config options and depends_on references" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"unknown\":true}"))) != null);
    try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"op\":\"median\"}"))) != null);
    try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"from\":\"a\",\"sources\":[\"b\"]}"))) != null);
    try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"sources\":[]}"))) != null);
    try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"sources\":[\"a\",\"a\"]}"))) != null);
    try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"dedupe_pointer\":\"bad\"}"))) != null);
    try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"limit\":0}"))) != null);
    try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"op\":\"flatten\",\"keyed\":true}"))) != null);

    const valid_sources = try parseJsonMap(a, "{\"op\":\"collect\",\"sources\":[\"b\",\"a\"],\"keyed\":true}");
    try testing.expectEqual(@as(?[]const u8, null), try validateConfig(a, valid_sources));

    // Requires at least one dependency and every source in depends_on
    try testing.expect((try validateConfigReferences(a, valid_sources, .{ .inputs = &.{}, .depends_on = &.{} })) != null);
    try testing.expect((try validateConfigReferences(a, valid_sources, .{ .inputs = &.{}, .depends_on = &.{"a"} })) != null);
    try testing.expectEqual(
        @as(?[]const u8, null),
        try validateConfigReferences(a, valid_sources, .{ .inputs = &.{}, .depends_on = &.{ "a", "b" } }),
    );
}

test "aggregate collect and concat support sources ordering, keyed objects, dedupe, and limit" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const inputs = [_]Executor.Input{
        .{ .node = "a", .output = "{\"msg\":\"alpha\"}" },
        .{ .node = "b", .output = "{\"msg\":\"beta\"}" },
        .{ .node = "c", .output = "{\"msg\":\"alpha\"}" },
    };

    // Keyed collect in explicit `sources` order `[b, a]`
    const keyed_cfg = try parseJsonMap(a, "{\"op\":\"collect\",\"sources\":[\"b\",\"a\"],\"pointer\":\"/msg\",\"keyed\":true}");
    const keyed_res = try eval(a, .{ .node_id = "agg", .with = keyed_cfg, .inputs = &inputs });
    try testing.expectEqual(@as(?[]const u8, null), keyed_res.failure);
    try testing.expectEqualStrings(
        "[{\"node\":\"b\",\"value\":\"beta\"},{\"node\":\"a\",\"value\":\"alpha\"}]",
        keyed_res.output,
    );

    // Concat with pointer, dedupe, and custom separator
    const concat_cfg = try parseJsonMap(a, "{\"op\":\"concat\",\"pointer\":\"/msg\",\"dedupe\":true,\"separator\":\" | \"}");
    const concat_res = try eval(a, .{ .node_id = "cat", .with = concat_cfg, .inputs = &inputs });
    try testing.expectEqual(@as(?[]const u8, null), concat_res.failure);
    try testing.expectEqualStrings("alpha | beta", concat_res.output);
}

test "aggregate flatten merges arrays with dedupe_pointer and limit" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const bm25_out =
        \\[{"id":"chunk-1","score":1.42,"text":"Token budgets"},{"id":"chunk-2","score":0.91,"text":"JSON Schema"}]
    ;
    const jaccard_out =
        \\[{"id":"chunk-2","score":0.55,"text":"JSON Schema"},{"id":"chunk-0","score":0.44,"text":"Numeric when"},{"id":"chunk-3","score":0.2,"text":"Extra"}]
    ;

    const cfg = try parseJsonMap(a,
        \\{
        \\  "op": "flatten",
        \\  "sources": ["bm25", "jaccard"],
        \\  "dedupe_pointer": "/id",
        \\  "limit": 3
        \\}
    );
    const res = try eval(a, .{
        .node_id = "hybrid",
        .with = cfg,
        .inputs = &.{
            .{ .node = "bm25", .output = bm25_out },
            .{ .node = "jaccard", .output = jaccard_out },
        },
    });
    try testing.expectEqual(@as(?[]const u8, null), res.failure);

    const arr = (try std.json.parseFromSliceLeaky(std.json.Value, a, res.output, .{})).array.items;
    try testing.expectEqual(@as(usize, 3), arr.len);
    // Preserves bm25's chunk-2 (score 0.91) and drops duplicate chunk-2 from jaccard!
    try testing.expectEqualStrings("chunk-1", arr[0].object.get("id").?.string);
    try testing.expectEqualStrings("chunk-2", arr[1].object.get("id").?.string);
    try testing.expectApproxEqAbs(@as(f64, 0.91), arr[1].object.get("score").?.float, 1e-6);
    try testing.expectEqualStrings("chunk-0", arr[2].object.get("id").?.string);
}

test "aggregate stats and vote compute summaries, break ties lexicographically, and reject invalid inputs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Numeric stats over single-node `from` JSON array via `value_pointer`
    const hits_json =
        \\[{"id":"c1","score":0.9},{"id":"c2","score":0.6},{"id":"c3","score":0.3}]
    ;
    const stats_cfg = try parseJsonMap(a, "{\"op\":\"stats\",\"from\":\"hits\",\"value_pointer\":\"/score\"}");
    const stats_res = try eval(a, .{
        .node_id = "st",
        .with = stats_cfg,
        .inputs = &.{.{ .node = "hits", .output = hits_json }},
    });
    try testing.expectEqual(@as(?[]const u8, null), stats_res.failure);
    const st_obj = (try std.json.parseFromSliceLeaky(std.json.Value, a, stats_res.output, .{})).object;
    try testing.expectEqual(@as(i64, 3), st_obj.get("count").?.integer);
    try testing.expectApproxEqAbs(@as(f64, 1.8), parseFiniteNumber(st_obj.get("sum").?).?, 1e-6);
    try testing.expectApproxEqAbs(@as(f64, 0.3), parseFiniteNumber(st_obj.get("min").?).?, 1e-6);
    try testing.expectApproxEqAbs(@as(f64, 0.9), parseFiniteNumber(st_obj.get("max").?).?, 1e-6);
    try testing.expectApproxEqAbs(@as(f64, 0.6), parseFiniteNumber(st_obj.get("mean").?).?, 1e-6);

    // Empty and non-numeric stats failures
    const empty_stats = try eval(a, .{
        .node_id = "st_empty",
        .with = stats_cfg,
        .inputs = &.{.{ .node = "hits", .output = "[]" }},
    });
    try testing.expect(empty_stats.failure != null);

    const bad_num_stats = try eval(a, .{
        .node_id = "st_nan",
        .with = stats_cfg,
        .inputs = &.{.{ .node = "hits", .output = "[{\"score\":\"not-a-number\"}]" }},
    });
    try testing.expect(bad_num_stats.failure != null);

    // 2. Categorical vote with tie-breaking ("approve" vs "review" tied at 2 -> "approve" wins lexicographically)
    const vote_cfg = try parseJsonMap(a, "{\"op\":\"vote\",\"pointer\":\"/verdict\"}");
    const vote_res = try eval(a, .{
        .node_id = "consensus",
        .with = vote_cfg,
        .inputs = &.{
            .{ .node = "j1", .output = "{\"verdict\":\"review\"}" },
            .{ .node = "j2", .output = "{\"verdict\":\" approve \\n\"}" },
            .{ .node = "j3", .output = "{\"verdict\":\"review\"}" },
            .{ .node = "j4", .output = "{\"verdict\":\"approve\"}" },
        },
    });
    try testing.expectEqual(@as(?[]const u8, null), vote_res.failure);
    const v_obj = (try std.json.parseFromSliceLeaky(std.json.Value, a, vote_res.output, .{})).object;
    try testing.expectEqualStrings("approve", v_obj.get("winner").?.string);
    try testing.expectEqual(@as(i64, 2), v_obj.get("count").?.integer);
    try testing.expectEqual(@as(i64, 4), v_obj.get("total").?.integer);
    try testing.expect(!v_obj.get("unanimous").?.bool);
    try testing.expectEqual(@as(i64, 2), v_obj.get("tally").?.object.get("approve").?.integer);
    try testing.expectEqual(@as(i64, 2), v_obj.get("tally").?.object.get("review").?.integer);
}
