//! Single-owner Chrome Trace Event Format (`chrome://tracing` / Perfetto)
//! execution timeline collector.
//!
//! Mutated exclusively on `Engine.runOptions`'s single scheduler-owner task so
//! zero locks or cross-thread synchronization are required. Records structural
//! DAG spans, retry backoffs, condition-skip markers, and token usage while
//! omitting prompts, node configs, outputs, and environment secrets.

const std = @import("std");
const Executor = @import("Executor.zig");
const Scheduler = @import("Scheduler.zig");
const Allocator = std.mem.Allocator;

const Trace = @This();

pub const Args = struct {
    node: ?[]const u8 = null,
    type: ?[]const u8 = null,
    attempt: ?u32 = null,
    status: ?[]const u8 = null,
    reason: ?[]const u8 = null,
    backoff_ms: ?u64 = null,
    model: ?[]const u8 = null,
    input_tokens: ?u64 = null,
    output_tokens: ?u64 = null,
    failed: ?usize = null,
    skipped: ?usize = null,
    condition_skipped: ?usize = null,
    cached_nodes: ?usize = null,
    fallbacks_used: ?usize = null,
    cached: ?bool = null,
    fallback_used: ?bool = null,
    canceled: ?bool = null,
    budget_exceeded: ?[]const u8 = null,

    pub fn jsonStringify(a: Args, jw: anytype) !void {
        try jw.beginObject();
        if (a.node) |v| {
            try jw.objectField("node");
            try jw.write(v);
        }
        if (a.type) |v| {
            try jw.objectField("type");
            try jw.write(v);
        }
        if (a.attempt) |v| {
            try jw.objectField("attempt");
            try jw.write(v);
        }
        if (a.status) |v| {
            try jw.objectField("status");
            try jw.write(v);
        }
        if (a.reason) |v| {
            try jw.objectField("reason");
            try jw.write(v);
        }
        if (a.backoff_ms) |v| {
            try jw.objectField("backoff_ms");
            try jw.write(v);
        }
        if (a.model) |v| {
            if (v.len > 0) {
                try jw.objectField("model");
                try jw.write(v);
            }
        }
        if (a.input_tokens) |v| {
            try jw.objectField("input_tokens");
            try jw.write(v);
        }
        if (a.output_tokens) |v| {
            try jw.objectField("output_tokens");
            try jw.write(v);
        }
        if (a.failed) |v| {
            try jw.objectField("failed");
            try jw.write(v);
        }
        if (a.skipped) |v| {
            try jw.objectField("skipped");
            try jw.write(v);
        }
        if (a.condition_skipped) |v| {
            try jw.objectField("condition_skipped");
            try jw.write(v);
        }
        if (a.cached_nodes) |v| {
            try jw.objectField("cached_nodes");
            try jw.write(v);
        }
        if (a.fallbacks_used) |v| {
            try jw.objectField("fallbacks_used");
            try jw.write(v);
        }
        if (a.cached) |v| {
            try jw.objectField("cached");
            try jw.write(v);
        }
        if (a.fallback_used) |v| {
            try jw.objectField("fallback_used");
            try jw.write(v);
        }
        if (a.canceled) |v| {
            try jw.objectField("canceled");
            try jw.write(v);
        }
        if (a.budget_exceeded) |v| {
            try jw.objectField("budget_exceeded");
            try jw.write(v);
        }
        try jw.endObject();
    }
};

pub const Event = struct {
    name: []const u8,
    cat: []const u8,
    ph: []const u8,
    ts: u64 = 0,
    dur: ?u64 = null,
    s: ?[]const u8 = null,
    pid: u32 = 1,
    tid: u32 = 0,
    args: Args = .{},

    pub fn jsonStringify(ev: Event, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("name");
        try jw.write(ev.name);
        try jw.objectField("cat");
        try jw.write(ev.cat);
        try jw.objectField("ph");
        try jw.write(ev.ph);
        if (!std.mem.eql(u8, ev.ph, "M")) {
            try jw.objectField("ts");
            try jw.write(ev.ts);
        }
        if (ev.dur) |d| {
            try jw.objectField("dur");
            try jw.write(d);
        }
        if (ev.s) |scope| {
            try jw.objectField("s");
            try jw.write(scope);
        }
        try jw.objectField("pid");
        try jw.write(ev.pid);
        try jw.objectField("tid");
        try jw.write(ev.tid);
        try jw.objectField("args");
        if (std.mem.eql(u8, ev.ph, "M")) {
            const ThreadMeta = struct { name: []const u8 };
            try jw.write(ThreadMeta{ .name = ev.args.node orelse "" });
        } else {
            try jw.write(ev.args);
        }
        try jw.endObject();
    }
};

events: std.ArrayList(Event) = .empty,

pub const empty: Trace = .{};

pub fn recordLaneName(t: *Trace, arena: Allocator, tid: u32, label: []const u8) Allocator.Error!void {
    try t.events.append(arena, .{
        .name = "thread_name",
        .cat = "__metadata",
        .ph = "M",
        .tid = tid,
        .args = .{ .node = try sanitizeText(arena, label) },
    });
}

pub fn recordNodeAttempt(
    t: *Trace,
    arena: Allocator,
    node_index: usize,
    node_id: []const u8,
    node_type: []const u8,
    attempt: u32,
    ts_us: u64,
    dur_us: u64,
    status: []const u8,
    reason: ?[]const u8,
    usage: Executor.Usage,
) Allocator.Error!void {
    try t.events.append(arena, .{
        .name = try arena.dupe(u8, node_id),
        .cat = "node",
        .ph = "X",
        .ts = ts_us,
        .dur = @max(1, dur_us),
        .tid = @intCast(node_index + 1),
        .args = .{
            .node = try arena.dupe(u8, node_id),
            .type = try arena.dupe(u8, node_type),
            .attempt = attempt,
            .status = status,
            .fallback_used = if (std.mem.eql(u8, status, "fallback")) true else null,
            .reason = if (reason) |r| try sanitizeText(arena, r) else null,
            .model = if (usage.model.len > 0) try sanitizeText(arena, usage.model) else null,
            .input_tokens = usage.input_tokens,
            .output_tokens = usage.output_tokens,
        },
    });
}

pub fn recordRetryBackoff(
    t: *Trace,
    arena: Allocator,
    node_index: usize,
    node_id: []const u8,
    node_type: []const u8,
    attempt: u32,
    backoff_ms: u64,
    ts_us: u64,
    dur_us: u64,
    reason: []const u8,
) Allocator.Error!void {
    try t.events.append(arena, .{
        .name = try std.fmt.allocPrint(arena, "{s} (retry backoff)", .{node_id}),
        .cat = "retry",
        .ph = "X",
        .ts = ts_us,
        .dur = @max(1, dur_us),
        .tid = @intCast(node_index + 1),
        .args = .{
            .node = try arena.dupe(u8, node_id),
            .type = try arena.dupe(u8, node_type),
            .attempt = attempt,
            .status = "backoff",
            .backoff_ms = backoff_ms,
            .reason = try sanitizeText(arena, reason),
        },
    });
}

pub fn recordSkip(
    t: *Trace,
    arena: Allocator,
    node_index: usize,
    node_id: []const u8,
    node_type: []const u8,
    ts_us: u64,
    reason: []const u8,
) Allocator.Error!void {
    try t.events.append(arena, .{
        .name = try std.fmt.allocPrint(arena, "{s} (skipped)", .{node_id}),
        .cat = "skip",
        .ph = "i",
        .ts = ts_us,
        .s = "t",
        .tid = @intCast(node_index + 1),
        .args = .{
            .node = try arena.dupe(u8, node_id),
            .type = try arena.dupe(u8, node_type),
            .status = "skipped",
            .reason = try sanitizeText(arena, reason),
        },
    });
}

pub fn recordCacheHit(
    t: *Trace,
    arena: Allocator,
    node_index: usize,
    node_id: []const u8,
    node_type: []const u8,
    ts_us: u64,
    model: []const u8,
) Allocator.Error!void {
    try t.events.append(arena, .{
        .name = try std.fmt.allocPrint(arena, "{s} (cached)", .{node_id}),
        .cat = "cache",
        .ph = "X",
        .ts = ts_us,
        .dur = 1,
        .tid = @intCast(node_index + 1),
        .args = .{
            .node = try arena.dupe(u8, node_id),
            .type = try arena.dupe(u8, node_type),
            .status = "cached",
            .cached = true,
            .model = if (model.len > 0) try sanitizeText(arena, model) else null,
        },
    });
}

pub fn recordWorkflowSpan(
    t: *Trace,
    arena: Allocator,
    workflow_name: []const u8,
    dur_us: u64,
    report: Scheduler.Report,
) Allocator.Error!void {
    try t.events.append(arena, .{
        .name = try sanitizeText(arena, workflow_name),
        .cat = "workflow",
        .ph = "X",
        .ts = 0,
        .dur = @max(1, dur_us),
        .tid = 0,
        .args = .{
            .status = if (report.canceled)
                "canceled"
            else if (report.budget_exceeded != null)
                "budget_exceeded"
            else if (report.succeeded())
                "succeeded"
            else
                "failed",
            .input_tokens = if (report.total_input_tokens > 0) report.total_input_tokens else null,
            .output_tokens = if (report.total_output_tokens > 0) report.total_output_tokens else null,
            .failed = report.failed,
            .skipped = report.skipped,
            .condition_skipped = report.condition_skipped,
            .cached_nodes = if (report.cached > 0) report.cached else null,
            .fallbacks_used = if (report.fallbacks_used > 0) report.fallbacks_used else null,
            .canceled = report.canceled,
            .budget_exceeded = if (report.budget_exceeded) |b| try sanitizeText(arena, b) else null,
        },
    });
}

pub fn toJson(t: Trace, arena: Allocator) Allocator.Error![]const u8 {
    const Root = struct {
        displayTimeUnit: []const u8 = "ms",
        traceEvents: []const Event,
    };
    return std.json.Stringify.valueAlloc(arena, Root{
        .traceEvents = t.events.items,
    }, .{});
}

fn sanitizeText(arena: Allocator, raw: []const u8) Allocator.Error![]const u8 {
    if (raw.len == 0) return "";
    const clipped = raw[0..@min(raw.len, 256)];
    if (std.unicode.utf8ValidateSlice(clipped)) return arena.dupe(u8, clipped);
    return std.fmt.allocPrint(arena, "{f}", .{std.unicode.fmtUtf8(clipped)});
}

const testing = std.testing;

test "serializes Chrome Trace Event Format spans, skips, retries, and usage without secrets" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var tr: Trace = .empty;
    try tr.recordLaneName(a, 0, "workflow: demo");
    try tr.recordLaneName(a, 1, "classify [llm]");
    try tr.recordNodeAttempt(a, 0, "classify", "llm", 1, 10, 500, "retrying", "HTTP 503", .{ .model = "gpt-4o-mini" });
    try tr.recordRetryBackoff(a, 0, "classify", "llm", 1, 25, 510, 25_000, "HTTP 503");
    try tr.recordNodeAttempt(a, 0, "classify", "llm", 2, 25_510, 800, "succeeded", null, .{
        .model = "gpt-4o-mini",
        .input_tokens = 42,
        .output_tokens = 11,
    });
    try tr.recordSkip(a, 1, "untaken", "template", 26_310, "when condition false");
    try tr.recordWorkflowSpan(a, "demo", 26_400, .{
        .results = &.{},
        .skipped = 1,
        .condition_skipped = 1,
        .total_input_tokens = 42,
        .total_output_tokens = 11,
    });

    const json = try tr.toJson(a);
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, json, .{});
    try testing.expectEqualStrings("ms", parsed.object.get("displayTimeUnit").?.string);
    const evs = parsed.object.get("traceEvents").?.array.items;
    try testing.expectEqual(@as(usize, 7), evs.len);
    try testing.expectEqualStrings("M", evs[0].object.get("ph").?.string);
    try testing.expectEqualStrings("X", evs[2].object.get("ph").?.string);
    try testing.expectEqual(@as(i64, 42), evs[4].object.get("args").?.object.get("input_tokens").?.integer);
    try testing.expectEqualStrings("i", evs[5].object.get("ph").?.string);
    try testing.expectEqualStrings("succeeded", evs[6].object.get("args").?.object.get("status").?.string);
    try testing.expect(evs[6].object.get("args").?.object.get("budget_exceeded") == null);
}

test "serializes budget_exceeded status and reason on workflow span when tripped" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var tr: Trace = .empty;
    try tr.recordWorkflowSpan(a, "capped", 1_500, .{
        .results = &.{},
        .skipped = 2,
        .total_input_tokens = 80,
        .total_output_tokens = 50,
        .budget_exceeded = "max_total_tokens budget exceeded (130 > 100)",
    });

    const json = try tr.toJson(a);
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, json, .{});
    const evs = parsed.object.get("traceEvents").?.array.items;
    try testing.expectEqual(@as(usize, 1), evs.len);
    const args = evs[0].object.get("args").?.object;
    try testing.expectEqualStrings("budget_exceeded", args.get("status").?.string);
    try testing.expectEqualStrings("max_total_tokens budget exceeded (130 > 100)", args.get("budget_exceeded").?.string);
}
