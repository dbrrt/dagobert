//! Deterministic, sans-I/O content-addressed node output memoization store.
//!
//! Computes SHA-256 keys over a node's `type`, canonical key-sorted `with`
//! JSON configuration, sorted upstream `inputs`, and sorted `workflow_inputs`.
//! Owned exclusively by the single scheduler task in `Engine.runOptions` or a
//! WASM `Session`, so zero locks or shared thread state are required. Secrets
//! are never read from the environment or written into cache payloads.

const std = @import("std");
const Executor = @import("Executor.zig");
const Scheduler = @import("Scheduler.zig");
const Allocator = std.mem.Allocator;

const Cache = @This();

pub const current_version: u32 = 1;

pub const Entry = struct {
    key: []const u8,
    node_type: []const u8,
    output: []const u8,
    usage: Executor.Usage = .{},

    pub fn jsonStringify(e: Entry, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("key");
        try jw.write(e.key);
        try jw.objectField("node_type");
        try jw.write(e.node_type);
        try jw.objectField("output");
        try jw.write(e.output);
        if (!e.usage.isEmpty()) {
            try jw.objectField("usage");
            try jw.write(e.usage);
        }
        try jw.endObject();
    }
};

pub const Error = error{ InvalidCache, OutOfMemory };

arena: std.heap.ArenaAllocator,
map: std.StringHashMapUnmanaged(Entry) = .empty,

pub fn init(backing: Allocator) Cache {
    return .{ .arena = .init(backing) };
}

pub fn deinit(c: *Cache) void {
    c.arena.deinit();
    c.* = undefined;
}

pub fn count(c: *const Cache) usize {
    return c.map.count();
}

pub fn get(c: *const Cache, key: []const u8) ?Entry {
    return c.map.get(key);
}

fn dupeUtf8(arena: Allocator, bytes: []const u8) Allocator.Error![]const u8 {
    if (bytes.len == 0) return "";
    if (std.unicode.utf8ValidateSlice(bytes)) return arena.dupe(u8, bytes);
    return std.fmt.allocPrint(arena, "{f}", .{std.unicode.fmtUtf8(bytes)});
}

/// Inserts or updates a cache entry, duplicating all strings into the cache's
/// internal arena as valid UTF-8 so entries outlive individual run arenas.
pub fn put(c: *Cache, entry: Entry) Allocator.Error!void {
    const a = c.arena.allocator();
    const owned_key = if (c.map.getKey(entry.key)) |existing|
        existing
    else
        try a.dupe(u8, entry.key);

    const safe_entry: Entry = .{
        .key = owned_key,
        .node_type = try dupeUtf8(a, entry.node_type),
        .output = try dupeUtf8(a, entry.output),
        .usage = .{
            .model = try dupeUtf8(a, entry.usage.model),
            .input_tokens = entry.usage.input_tokens,
            .output_tokens = entry.usage.output_tokens,
        },
    };
    try c.map.put(a, owned_key, safe_entry);
}

/// Computes a collision-resistant 64-character lowercase hex SHA-256 digest
/// uniquely identifying a node execution's declarative configuration and
/// resolved runtime inputs.
pub fn computeKey(
    arena: Allocator,
    node_type: []const u8,
    with: std.json.ObjectMap,
    inputs: []const Executor.Input,
    workflow_inputs: []const Executor.Input,
) Allocator.Error![]const u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("dagobert-cache-v1\n");
    hashBytes(&hasher, node_type);
    try hashCanonicalJson(&hasher, arena, .{ .object = with });
    try hashSortedInputs(&hasher, arena, 'I', inputs);
    try hashSortedInputs(&hasher, arena, 'W', workflow_inputs);

    var digest: [32]u8 = undefined;
    hasher.final(&digest);

    const hex_chars = "0123456789abcdef";
    const out = try arena.alloc(u8, 64);
    for (digest, 0..) |b, i| {
        out[i * 2] = hex_chars[b >> 4];
        out[i * 2 + 1] = hex_chars[b & 0x0f];
    }
    return out;
}

/// Returns all stored entries sorted lexicographically by `key`.
pub fn entriesSorted(c: *const Cache, arena: Allocator) Allocator.Error![]const Entry {
    const list = try arena.alloc(Entry, c.map.count());
    var it = c.map.valueIterator();
    var pos: usize = 0;
    while (it.next()) |val| : (pos += 1) {
        list[pos] = val.*;
    }
    std.mem.sort(Entry, list, {}, entryLessThan);
    return list;
}

/// Serializes the cache into deterministic indented JSON.
pub fn formatJson(c: *const Cache, arena: Allocator) Allocator.Error![]const u8 {
    const entries = try c.entriesSorted(arena);
    const Envelope = struct {
        version: u32 = current_version,
        entries: []const Entry,
    };
    return std.json.Stringify.valueAlloc(arena, Envelope{ .entries = entries }, .{ .whitespace = .indent_2 });
}

/// Decodes and validates a JSON cache document. Rejects unknown fields,
/// unsupported versions, and malformed SHA-256 keys before any node runs.
pub fn parseJson(backing: Allocator, diag_arena: Allocator, json_bytes: []const u8, diag: *[]const u8) Error!Cache {
    var scratch: std.heap.ArenaAllocator = .init(backing);
    defer scratch.deinit();
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, scratch.allocator(), json_bytes, .{}) catch {
        diag.* = "cache is not valid JSON";
        return error.InvalidCache;
    };
    return parseValue(backing, diag_arena, parsed, diag);
}

/// Decodes a `Cache` from an already-parsed JSON value (either the full
/// `{"version": 1, "entries": [...]}` envelope or an array of entry objects).
pub fn parseValue(backing: Allocator, diag_arena: Allocator, root: std.json.Value, diag: *[]const u8) Error!Cache {
    const items: []const std.json.Value = switch (root) {
        .array => |arr| arr.items,
        .object => |obj| blk: {
            for (obj.keys()) |k| {
                if (!std.mem.eql(u8, k, "version") and !std.mem.eql(u8, k, "entries")) {
                    diag.* = try std.fmt.allocPrint(diag_arena, "cache has unknown field \"{s}\"", .{k});
                    return error.InvalidCache;
                }
            }
            if (obj.get("version")) |ver| {
                if (ver != .integer or ver.integer != current_version) {
                    diag.* = "cache \"version\" must be 1";
                    return error.InvalidCache;
                }
            }
            const ents = obj.get("entries") orelse {
                diag.* = "cache missing \"entries\"";
                return error.InvalidCache;
            };
            if (ents != .array) {
                diag.* = "cache \"entries\" must be a JSON array";
                return error.InvalidCache;
            }
            break :blk ents.array.items;
        },
        else => {
            diag.* = "cache root must be a JSON object or array";
            return error.InvalidCache;
        },
    };

    var cache: Cache = .init(backing);
    errdefer cache.deinit();
    for (items) |item| {
        if (item != .object) {
            diag.* = "cache entry must be a JSON object";
            return error.InvalidCache;
        }
        const entry = try parseEntryObject(diag_arena, item.object, diag);
        try cache.put(entry);
    }
    return cache;
}

fn parseEntryObject(diag_arena: Allocator, obj: std.json.ObjectMap, diag: *[]const u8) Error!Entry {
    for (obj.keys()) |k| {
        const known = std.mem.eql(u8, k, "key") or
            std.mem.eql(u8, k, "node_type") or
            std.mem.eql(u8, k, "output") or
            std.mem.eql(u8, k, "usage");
        if (!known) {
            diag.* = try std.fmt.allocPrint(diag_arena, "cache entry has unknown field \"{s}\"", .{k});
            return error.InvalidCache;
        }
    }

    const key_val = obj.get("key") orelse {
        diag.* = "cache entry missing \"key\"";
        return error.InvalidCache;
    };
    if (key_val != .string or !isHexKey64(key_val.string)) {
        diag.* = "cache entry \"key\" must be a 64-character lowercase hex SHA-256 digest";
        return error.InvalidCache;
    }

    const type_val = obj.get("node_type") orelse {
        diag.* = "cache entry missing \"node_type\"";
        return error.InvalidCache;
    };
    if (type_val != .string or type_val.string.len == 0) {
        diag.* = "cache entry \"node_type\" must be a non-empty string";
        return error.InvalidCache;
    }

    const out_val = obj.get("output") orelse {
        diag.* = "cache entry missing \"output\"";
        return error.InvalidCache;
    };
    if (out_val != .string) {
        diag.* = "cache entry \"output\" must be a string";
        return error.InvalidCache;
    }

    var usage: Executor.Usage = .{};
    if (obj.get("usage")) |u_val| {
        if (u_val != .object) {
            diag.* = "cache entry \"usage\" must be an object";
            return error.InvalidCache;
        }
        for (u_val.object.keys()) |uk| {
            if (std.mem.eql(u8, uk, "model")) {
                const mv = u_val.object.get(uk).?;
                if (mv != .string) {
                    diag.* = "cache usage \"model\" must be a string";
                    return error.InvalidCache;
                }
                usage.model = mv.string;
            } else if (std.mem.eql(u8, uk, "input_tokens")) {
                const iv = u_val.object.get(uk).?;
                if (iv != .integer or iv.integer < 0) {
                    diag.* = "cache usage \"input_tokens\" must be a non-negative integer";
                    return error.InvalidCache;
                }
                usage.input_tokens = @intCast(iv.integer);
            } else if (std.mem.eql(u8, uk, "output_tokens")) {
                const ov = u_val.object.get(uk).?;
                if (ov != .integer or ov.integer < 0) {
                    diag.* = "cache usage \"output_tokens\" must be a non-negative integer";
                    return error.InvalidCache;
                }
                usage.output_tokens = @intCast(ov.integer);
            } else {
                diag.* = try std.fmt.allocPrint(diag_arena, "cache usage has unknown field \"{s}\"", .{uk});
                return error.InvalidCache;
            }
        }
    }

    return .{
        .key = key_val.string,
        .node_type = type_val.string,
        .output = out_val.string,
        .usage = usage,
    };
}

fn isHexKey64(s: []const u8) bool {
    if (s.len != 64) return false;
    for (s) |ch| {
        const ok = (ch >= '0' and ch <= '9') or (ch >= 'a' and ch <= 'f');
        if (!ok) return false;
    }
    return true;
}

fn hashU64(hasher: *std.crypto.hash.sha2.Sha256, v: u64) void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, v, .little);
    hasher.update(&buf);
}

fn hashBytes(hasher: *std.crypto.hash.sha2.Sha256, bytes: []const u8) void {
    hashU64(hasher, bytes.len);
    hasher.update(bytes);
}

fn hashCanonicalJson(
    hasher: *std.crypto.hash.sha2.Sha256,
    arena: Allocator,
    val: std.json.Value,
) Allocator.Error!void {
    switch (val) {
        .null => hasher.update("N"),
        .bool => |b| hasher.update(if (b) "T" else "F"),
        .integer => |i| {
            hasher.update("I");
            var buf: [8]u8 = undefined;
            std.mem.writeInt(i64, &buf, i, .little);
            hasher.update(&buf);
        },
        .float => |f| {
            hasher.update("D");
            const normalized: f64 = if (f == 0.0) 0.0 else f;
            var buf: [8]u8 = undefined;
            std.mem.writeInt(u64, &buf, @bitCast(normalized), .little);
            hasher.update(&buf);
        },
        .number_string => |s| {
            hasher.update("S");
            hashBytes(hasher, s);
        },
        .string => |s| {
            hasher.update("U");
            hashBytes(hasher, s);
        },
        .array => |arr| {
            hasher.update("[");
            hashU64(hasher, arr.items.len);
            for (arr.items) |item| {
                try hashCanonicalJson(hasher, arena, item);
            }
            hasher.update("]");
        },
        .object => |obj| {
            hasher.update("{");
            const keys = try arena.dupe([]const u8, obj.keys());
            std.mem.sort([]const u8, keys, {}, strLessThan);
            hashU64(hasher, keys.len);
            for (keys) |k| {
                hashBytes(hasher, k);
                try hashCanonicalJson(hasher, arena, obj.get(k).?);
            }
            hasher.update("}");
        },
    }
}

fn hashSortedInputs(
    hasher: *std.crypto.hash.sha2.Sha256,
    arena: Allocator,
    tag: u8,
    inputs: []const Executor.Input,
) Allocator.Error!void {
    hasher.update(&.{tag});
    const copy = try arena.dupe(Executor.Input, inputs);
    std.mem.sort(Executor.Input, copy, {}, inputLessThan);
    hashU64(hasher, copy.len);
    for (copy) |inp| {
        hashBytes(hasher, inp.node);
        hashBytes(hasher, inp.output);
    }
}

fn strLessThan(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}

fn inputLessThan(_: void, a: Executor.Input, b: Executor.Input) bool {
    if (!std.mem.eql(u8, a.node, b.node)) return std.mem.lessThan(u8, a.node, b.node);
    return std.mem.lessThan(u8, a.output, b.output);
}

fn entryLessThan(_: void, a: Entry, b: Entry) bool {
    return std.mem.lessThan(u8, a.key, b.key);
}

const testing = std.testing;

test "computeKey is invariant to nested object key order and sensitive to config or input changes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const w1 = try std.json.parseFromSliceLeaky(
        std.json.Value,
        a,
        "{\"model\":\"gpt-4o-mini\",\"prompt\":\"Hi {{inputs.topic}}\",\"meta\":{\"b\":2,\"a\":1}}",
        .{},
    );
    const w2 = try std.json.parseFromSliceLeaky(
        std.json.Value,
        a,
        "{\"meta\":{\"a\":1,\"b\":2},\"prompt\":\"Hi {{inputs.topic}}\",\"model\":\"gpt-4o-mini\"}",
        .{},
    );

    const k1 = try computeKey(
        a,
        "llm",
        w1.object,
        &.{
            .{ .node = "dep_b", .output = "two" },
            .{ .node = "dep_a", .output = "one" },
        },
        &.{.{ .node = "topic", .output = "zig" }},
    );
    const k2 = try computeKey(
        a,
        "llm",
        w2.object,
        &.{
            .{ .node = "dep_a", .output = "one" },
            .{ .node = "dep_b", .output = "two" },
        },
        &.{.{ .node = "topic", .output = "zig" }},
    );
    try testing.expectEqual(64, k1.len);
    try testing.expectEqualStrings(k1, k2);

    const k_diff_input = try computeKey(
        a,
        "llm",
        w1.object,
        &.{
            .{ .node = "dep_a", .output = "one" },
            .{ .node = "dep_b", .output = "two" },
        },
        &.{.{ .node = "topic", .output = "wasm" }},
    );
    try testing.expect(!std.mem.eql(u8, k1, k_diff_input));

    const k_diff_type = try computeKey(
        a,
        "template",
        w1.object,
        &.{
            .{ .node = "dep_a", .output = "one" },
            .{ .node = "dep_b", .output = "two" },
        },
        &.{.{ .node = "topic", .output = "zig" }},
    );
    try testing.expect(!std.mem.eql(u8, k1, k_diff_type));
}

test "round-trips JSON deterministically and rejects malformed cache files" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var cache: Cache = .init(testing.allocator);
    defer cache.deinit();

    var empty_with: std.json.ObjectMap = .empty;
    const key_a = try computeKey(a, "template", empty_with, &.{}, &.{.{ .node = "x", .output = "1" }});
    try empty_with.put(a, "template", .{ .string = "hi" });
    const key_b = try computeKey(a, "template", empty_with, &.{}, &.{.{ .node = "x", .output = "2" }});

    try cache.put(.{
        .key = key_b,
        .node_type = "template",
        .output = "second",
    });
    try cache.put(.{
        .key = key_a,
        .node_type = "llm",
        .output = "first",
        .usage = .{ .model = "claude-3-5-haiku-latest", .input_tokens = 14, .output_tokens = 9 },
    });

    const encoded = try cache.formatJson(a);
    var diag: []const u8 = "";
    var decoded = try parseJson(testing.allocator, a, encoded, &diag);
    defer decoded.deinit();

    try testing.expectEqual(2, decoded.count());
    try testing.expectEqualStrings("first", decoded.get(key_a).?.output);
    try testing.expectEqualStrings("claude-3-5-haiku-latest", decoded.get(key_a).?.usage.model);
    try testing.expectEqual(14, decoded.get(key_a).?.usage.input_tokens.?);
    try testing.expectEqualStrings("second", decoded.get(key_b).?.output);

    try testing.expectError(
        error.InvalidCache,
        parseJson(testing.allocator, a, "{\"version\":1,\"entries\":[{\"key\":\"short\",\"node_type\":\"llm\",\"output\":\"x\"}]}", &diag),
    );
    try testing.expect(std.mem.indexOf(u8, diag, "64-character") != null);

    try testing.expectError(
        error.InvalidCache,
        parseJson(testing.allocator, a, "{\"version\":1,\"entries\":[],\"bogus\":true}", &diag),
    );
    try testing.expect(std.mem.indexOf(u8, diag, "unknown field \"bogus\"") != null);
}
