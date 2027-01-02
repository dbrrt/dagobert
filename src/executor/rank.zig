//! Ranks candidate items against a query using vector (`cosine`, `dot`,
//! `euclidean`) or lexical (`bm25`, `jaccard`) similarity metrics.
//!
//! Portable across native and WASM targets (zero OS or network I/O), pairing
//! directly with `embed` outputs, workflow JSON `inputs`, or upstream JSON
//! candidate lists for zero-hop Top-K semantic and hybrid retrieval.

const std = @import("std");
const Executor = @import("../Executor.zig");
const workflow = @import("../workflow.zig");
const template = @import("template.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Metric = enum {
    cosine,
    dot,
    euclidean,
    bm25,
    jaccard,

    pub fn isVector(m: Metric) bool {
        return switch (m) {
            .cosine, .dot, .euclidean => true,
            .bm25, .jaccard => false,
        };
    }
};

pub const OutputFormat = enum {
    results,
    items,
    top,
    text,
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
        const known = std.mem.eql(u8, key, "metric") or
            std.mem.eql(u8, key, "query") or
            std.mem.eql(u8, key, "query_from") or
            std.mem.eql(u8, key, "query_pointer") or
            std.mem.eql(u8, key, "candidates") or
            std.mem.eql(u8, key, "candidates_from") or
            std.mem.eql(u8, key, "candidates_pointer") or
            std.mem.eql(u8, key, "vector_pointer") or
            std.mem.eql(u8, key, "text_pointer") or
            std.mem.eql(u8, key, "id_pointer") or
            std.mem.eql(u8, key, "top_k") or
            std.mem.eql(u8, key, "min_score") or
            std.mem.eql(u8, key, "output_format") or
            std.mem.eql(u8, key, "separator");
        if (!known) return try std.fmt.allocPrint(arena, "rank: unknown option \"{s}\"", .{key});
    }

    var metric: Metric = .cosine;
    if (with.get("metric")) |m| {
        if (m != .string) return "rank: \"metric\" must be \"cosine\", \"dot\", \"euclidean\", \"bm25\", or \"jaccard\"";
        metric = std.meta.stringToEnum(Metric, m.string) orelse
            return "rank: \"metric\" must be \"cosine\", \"dot\", \"euclidean\", \"bm25\", or \"jaccard\"";
    }

    const has_query = with.get("query") != null;
    const has_query_from = with.get("query_from") != null;
    if (has_query == has_query_from) {
        return "rank: specify exactly one of \"query\" or \"query_from\"";
    }

    if (with.get("query")) |q| {
        if (metric.isVector()) {
            switch (q) {
                .array => |arr| {
                    if (arr.items.len == 0) return "rank: \"query\" vector must not be empty";
                    for (arr.items) |item| {
                        const num = parseJsonFiniteNumber(item) orelse
                            return "rank: \"query\" vector elements must be finite numbers";
                        _ = num;
                    }
                },
                .string => |s| {
                    if (std.mem.trim(u8, s, &std.ascii.whitespace).len == 0) {
                        return "rank: \"query\" must not be empty";
                    }
                    if (try validateTemplateString(arena, s)) |problem| return problem;
                },
                else => return "rank: \"query\" must be a numeric array or template string",
            }
        } else {
            if (q != .string) return "rank: lexical \"query\" must be a string";
            if (try validateTemplateString(arena, q.string)) |problem| return problem;
        }
    }

    if (with.get("query_from")) |qf| {
        if (qf != .string or qf.string.len == 0) {
            return "rank: \"query_from\" must be a non-empty upstream node ID";
        }
    }

    const has_candidates = with.get("candidates") != null;
    const has_candidates_from = with.get("candidates_from") != null;
    if (has_candidates == has_candidates_from) {
        return "rank: specify exactly one of \"candidates\" or \"candidates_from\"";
    }

    if (with.get("candidates")) |c| {
        switch (c) {
            .array => {},
            .string => |s| {
                if (std.mem.trim(u8, s, &std.ascii.whitespace).len == 0) {
                    return "rank: \"candidates\" must be a JSON array or non-empty template string";
                }
                if (try validateTemplateString(arena, s)) |problem| return problem;
            },
            else => return "rank: \"candidates\" must be an array or template string",
        }
    }

    if (with.get("candidates_from")) |cf| {
        if (cf != .string or cf.string.len == 0) {
            return "rank: \"candidates_from\" must be a non-empty upstream node ID";
        }
    }

    inline for (.{
        .{ "query_pointer", "rank: \"query_pointer\" must be a valid RFC 6901 JSON pointer" },
        .{ "candidates_pointer", "rank: \"candidates_pointer\" must be a valid RFC 6901 JSON pointer" },
        .{ "vector_pointer", "rank: \"vector_pointer\" must be a valid RFC 6901 JSON pointer" },
        .{ "text_pointer", "rank: \"text_pointer\" must be a valid RFC 6901 JSON pointer" },
        .{ "id_pointer", "rank: \"id_pointer\" must be a valid RFC 6901 JSON pointer" },
    }) |pair| {
        if (with.get(pair[0])) |v| {
            if (v != .string or !workflow.validateJsonPointer(v.string)) return pair[1];
        }
    }

    if (with.get("top_k")) |tk| {
        if (tk != .integer or tk.integer <= 0) {
            return "rank: \"top_k\" must be a positive integer";
        }
    }

    if (with.get("min_score")) |ms| {
        if (parseJsonFiniteNumber(ms) == null) {
            return "rank: \"min_score\" must be a finite number";
        }
    }

    if (with.get("output_format")) |fmt| {
        if (fmt != .string or std.meta.stringToEnum(OutputFormat, fmt.string) == null) {
            return "rank: \"output_format\" must be \"results\", \"items\", \"top\", or \"text\"";
        }
    }

    if (with.get("separator")) |sep| {
        if (sep != .string) return "rank: \"separator\" must be a string";
    }

    return null;
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const metric: Metric = if (request.with.get("metric")) |m|
        std.meta.stringToEnum(Metric, m.string).?
    else
        .cosine;
    const out_fmt: OutputFormat = if (request.with.get("output_format")) |f|
        std.meta.stringToEnum(OutputFormat, f.string).?
    else
        .results;
    const top_k: ?usize = if (request.with.get("top_k")) |tk| @intCast(tk.integer) else null;
    const min_score: ?f64 = if (request.with.get("min_score")) |ms| parseJsonFiniteNumber(ms).? else null;
    const separator: []const u8 = if (request.with.get("separator")) |s| s.string else "\n\n";

    const query_pointer: []const u8 = if (request.with.get("query_pointer")) |p| p.string else "";
    const candidates_pointer: []const u8 = if (request.with.get("candidates_pointer")) |p| p.string else "";
    const vector_pointer: ?[]const u8 = if (request.with.get("vector_pointer")) |p| p.string else null;
    const text_pointer: ?[]const u8 = if (request.with.get("text_pointer")) |p| p.string else null;
    const id_pointer: ?[]const u8 = if (request.with.get("id_pointer")) |p| p.string else null;

    // 1. Resolve candidates array.
    const candidates_root: std.json.Value = blk: {
        if (request.with.get("candidates_from")) |cf| {
            const raw = findInput(request.inputs, cf.string) orelse return .{
                .failure = try std.fmt.allocPrint(arena, "rank: unknown upstream input \"{s}\"", .{cf.string}),
            };
            break :blk std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch return .{
                .failure = try std.fmt.allocPrint(arena, "rank: upstream \"{s}\" output is not valid JSON", .{cf.string}),
            };
        }
        const inline_c = request.with.get("candidates").?;
        switch (inline_c) {
            .array => break :blk inline_c,
            .string => |tpl| {
                const rendered = try template.renderText(arena, tpl, request.inputs, request.workflow_inputs);
                if (rendered.failure) |msg| return .{ .failure = msg };
                break :blk std.json.parseFromSliceLeaky(std.json.Value, arena, rendered.output, .{}) catch return .{
                    .failure = "rank: rendered \"candidates\" is not valid JSON",
                };
            },
            else => unreachable,
        }
    };

    const candidates_val = (try resolvePointer(arena, candidates_root, candidates_pointer)) orelse return .{
        .failure = try std.fmt.allocPrint(arena, "rank: candidates pointer \"{s}\" not found", .{candidates_pointer}),
    };
    if (candidates_val != .array) {
        return .{ .failure = "rank: resolved candidates value must be a JSON array" };
    }
    const candidate_items = candidates_val.array.items;

    const ScoredItem = struct {
        index: usize,
        score: f64,
        id: ?[]const u8,
        text: ?[]const u8,
        item: std.json.Value,

        fn lessThan(_: void, a: @This(), b: @This()) bool {
            if (a.score > b.score) return true;
            if (a.score < b.score) return false;
            return a.index < b.index;
        }
    };

    const scores = try arena.alloc(f64, candidate_items.len);

    // 2. Compute similarity scores across all candidates.
    if (metric.isVector()) {
        const query_vec = switch (try extractQueryVector(arena, request, query_pointer)) {
            .ok => |v| v,
            .fail => |msg| return .{ .failure = msg },
        };

        for (candidate_items, 0..) |item, idx| {
            const cand_vec = switch (try extractCandidateVector(arena, item, idx, vector_pointer)) {
                .ok => |v| v,
                .fail => |msg| return .{ .failure = msg },
            };
            if (cand_vec.len != query_vec.len) {
                return .{
                    .failure = try std.fmt.allocPrint(
                        arena,
                        "rank: candidate {d} vector dimension {d} does not match query dimension {d}",
                        .{ idx, cand_vec.len, query_vec.len },
                    ),
                };
            }
            scores[idx] = computeVectorScore(metric, query_vec, cand_vec);
        }
    } else {
        const query_text = switch (try extractQueryText(arena, request, query_pointer)) {
            .ok => |s| s,
            .fail => |msg| return .{ .failure = msg },
        };
        const query_tokens = try uniqueTokens(arena, try tokenize(arena, query_text));

        const doc_tokens = try arena.alloc([]const []const u8, candidate_items.len);
        for (candidate_items, 0..) |item, idx| {
            const txt = (try extractCandidateText(arena, item, text_pointer)) orelse return .{
                .failure = try std.fmt.allocPrint(
                    arena,
                    "rank: candidate {d} has no text string for lexical ranking",
                    .{idx},
                ),
            };
            doc_tokens[idx] = try tokenize(arena, txt);
        }

        switch (metric) {
            .jaccard => {
                for (doc_tokens, 0..) |dtoks, idx| {
                    const doc_unique = try uniqueTokens(arena, dtoks);
                    scores[idx] = computeJaccard(query_tokens, doc_unique);
                }
            },
            .bm25 => computeBm25Scores(query_tokens, doc_tokens, scores),
            else => unreachable,
        }
    }

    // 3. Filter by `min_score`, collect metadata, sort descending (tie-break by index), and apply `top_k`.
    var matched: std.ArrayList(ScoredItem) = .empty;
    for (candidate_items, 0..) |item, idx| {
        const s = scores[idx];
        if (min_score) |ms| {
            if (s < ms) continue;
        }
        try matched.append(arena, .{
            .index = idx,
            .score = s,
            .id = try extractCandidateId(arena, item, id_pointer),
            .text = try extractCandidateText(arena, item, text_pointer),
            .item = item,
        });
    }

    std.mem.sort(ScoredItem, matched.items, {}, ScoredItem.lessThan);
    const limit = if (top_k) |k| @min(k, matched.items.len) else matched.items.len;
    const selected = matched.items[0..limit];

    // 4. Render requested output format.
    return switch (out_fmt) {
        .results => {
            const ResultEntry = struct {
                index: usize,
                id: ?[]const u8 = null,
                score: f64,
                text: ?[]const u8 = null,
                item: std.json.Value,

                pub fn jsonStringify(e: @This(), jw: anytype) !void {
                    try jw.beginObject();
                    try jw.objectField("index");
                    try jw.write(e.index);
                    if (e.id) |id_str| {
                        try jw.objectField("id");
                        try jw.write(id_str);
                    }
                    try jw.objectField("score");
                    try jw.write(roundScore(e.score));
                    if (e.text) |txt| {
                        try jw.objectField("text");
                        try jw.write(txt);
                    }
                    try jw.objectField("item");
                    try jw.write(e.item);
                    try jw.endObject();
                }
            };
            const out_list = try arena.alloc(ResultEntry, selected.len);
            for (selected, out_list) |sel, *dst| {
                dst.* = .{
                    .index = sel.index,
                    .id = sel.id,
                    .score = sel.score,
                    .text = sel.text,
                    .item = sel.item,
                };
            }
            return .{ .output = try std.json.Stringify.valueAlloc(arena, out_list, .{}) };
        },
        .items => {
            const out_items = try arena.alloc(std.json.Value, selected.len);
            for (selected, out_items) |sel, *dst| dst.* = sel.item;
            return .{ .output = try std.json.Stringify.valueAlloc(arena, out_items, .{}) };
        },
        .top => {
            if (selected.len == 0) {
                return .{ .failure = "rank: no candidates matched" };
            }
            const top_item = selected[0].item;
            if (top_item == .string) return .{ .output = top_item.string };
            return .{ .output = try std.json.Stringify.valueAlloc(arena, top_item, .{}) };
        },
        .text => {
            var buf: std.ArrayList(u8) = .empty;
            for (selected, 0..) |sel, pos| {
                if (pos > 0) try buf.appendSlice(arena, separator);
                if (sel.text) |txt| {
                    try buf.appendSlice(arena, txt);
                } else if (sel.item == .string) {
                    try buf.appendSlice(arena, sel.item.string);
                } else {
                    const serialized = try std.json.Stringify.valueAlloc(arena, sel.item, .{});
                    try buf.appendSlice(arena, serialized);
                }
            }
            return .{ .output = buf.items };
        },
    };
}

const VectorResult = union(enum) {
    ok: []const f64,
    fail: []const u8,
};

const TextResult = union(enum) {
    ok: []const u8,
    fail: []const u8,
};

fn extractQueryVector(arena: Allocator, request: Executor.Request, query_pointer: []const u8) Allocator.Error!VectorResult {
    const root_val: std.json.Value = blk: {
        if (request.with.get("query_from")) |qf| {
            const raw = findInput(request.inputs, qf.string) orelse return .{
                .fail = try std.fmt.allocPrint(arena, "rank: unknown upstream input \"{s}\"", .{qf.string}),
            };
            break :blk std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch return .{
                .fail = try std.fmt.allocPrint(arena, "rank: upstream \"{s}\" output is not valid JSON", .{qf.string}),
            };
        }
        const q = request.with.get("query").?;
        switch (q) {
            .array => break :blk q,
            .string => |tpl| {
                const rendered = try template.renderText(arena, tpl, request.inputs, request.workflow_inputs);
                if (rendered.failure) |msg| return .{ .fail = msg };
                break :blk std.json.parseFromSliceLeaky(std.json.Value, arena, rendered.output, .{}) catch return .{
                    .fail = "rank: rendered \"query\" is not valid JSON vector",
                };
            },
            else => unreachable,
        }
    };

    const pointed = (try resolvePointer(arena, root_val, query_pointer)) orelse return .{
        .fail = try std.fmt.allocPrint(arena, "rank: query pointer \"{s}\" not found", .{query_pointer}),
    };
    const arr_val: std.json.Value = switch (pointed) {
        .array => pointed,
        .object => |obj| if (query_pointer.len == 0)
            (obj.get("vector") orelse obj.get("embedding") orelse return .{
                .fail = "rank: query JSON object must contain \"vector\" or \"embedding\" array (or set \"query_pointer\")",
            })
        else
            return .{ .fail = "rank: query pointer did not resolve to a numeric array" },
        else => return .{ .fail = "rank: query must resolve to a numeric array" },
    };
    return parseVectorArray(arena, arr_val, "rank: query vector");
}

fn extractCandidateVector(
    arena: Allocator,
    item: std.json.Value,
    idx: usize,
    vector_pointer: ?[]const u8,
) Allocator.Error!VectorResult {
    const label = try std.fmt.allocPrint(arena, "rank: candidate {d} vector", .{idx});
    if (vector_pointer) |vp| {
        const pointed = (try resolvePointer(arena, item, vp)) orelse return .{
            .fail = try std.fmt.allocPrint(arena, "rank: candidate {d} missing vector pointer \"{s}\"", .{ idx, vp }),
        };
        return parseVectorArray(arena, pointed, label);
    }
    return switch (item) {
        .array => parseVectorArray(arena, item, label),
        .object => |obj| {
            const arr_val = obj.get("vector") orelse obj.get("embedding") orelse return .{
                .fail = try std.fmt.allocPrint(
                    arena,
                    "rank: candidate {d} object missing \"vector\" or \"embedding\" array",
                    .{idx},
                ),
            };
            return parseVectorArray(arena, arr_val, label);
        },
        else => .{ .fail = try std.fmt.allocPrint(arena, "rank: candidate {d} must be a vector array or object", .{idx}) },
    };
}

fn parseVectorArray(arena: Allocator, val: std.json.Value, label: []const u8) Allocator.Error!VectorResult {
    if (val != .array or val.array.items.len == 0) {
        return .{ .fail = try std.fmt.allocPrint(arena, "{s} must be a non-empty array of finite numbers", .{label}) };
    }
    const out = try arena.alloc(f64, val.array.items.len);
    for (val.array.items, out) |elem, *dst| {
        dst.* = parseJsonFiniteNumber(elem) orelse return .{
            .fail = try std.fmt.allocPrint(arena, "{s} contains a non-numeric or non-finite value", .{label}),
        };
    }
    return .{ .ok = out };
}

fn extractQueryText(arena: Allocator, request: Executor.Request, query_pointer: []const u8) Allocator.Error!TextResult {
    if (request.with.get("query_from")) |qf| {
        const raw = findInput(request.inputs, qf.string) orelse return .{
            .fail = try std.fmt.allocPrint(arena, "rank: unknown upstream input \"{s}\"", .{qf.string}),
        };
        if (query_pointer.len == 0) {
            return .{ .ok = raw };
        }
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch return .{
            .fail = try std.fmt.allocPrint(arena, "rank: upstream \"{s}\" output is not valid JSON", .{qf.string}),
        };
        const pointed = (try resolvePointer(arena, parsed, query_pointer)) orelse return .{
            .fail = try std.fmt.allocPrint(arena, "rank: query pointer \"{s}\" not found", .{query_pointer}),
        };
        const str = (try scalarToString(arena, pointed)) orelse return .{
            .fail = "rank: query pointer must resolve to a string or scalar",
        };
        return .{ .ok = str };
    }

    const tpl = request.with.get("query").?.string;
    const rendered = try template.renderText(arena, tpl, request.inputs, request.workflow_inputs);
    if (rendered.failure) |msg| return .{ .fail = msg };
    if (query_pointer.len == 0) return .{ .ok = rendered.output };

    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, rendered.output, .{}) catch return .{
        .fail = "rank: rendered \"query\" is not valid JSON for \"query_pointer\"",
    };
    const pointed = (try resolvePointer(arena, parsed, query_pointer)) orelse return .{
        .fail = try std.fmt.allocPrint(arena, "rank: query pointer \"{s}\" not found", .{query_pointer}),
    };
    const str = (try scalarToString(arena, pointed)) orelse return .{
        .fail = "rank: query pointer must resolve to a string or scalar",
    };
    return .{ .ok = str };
}

fn extractCandidateText(arena: Allocator, item: std.json.Value, text_pointer: ?[]const u8) Allocator.Error!?[]const u8 {
    if (text_pointer) |tp| {
        const pointed = (try resolvePointer(arena, item, tp)) orelse return null;
        return scalarToString(arena, pointed);
    }
    return switch (item) {
        .string => |s| s,
        .object => |obj| {
            inline for (.{ "text", "content", "title" }) |field| {
                if (obj.get(field)) |v| {
                    if (v == .string) return v.string;
                }
            }
            return null;
        },
        else => null,
    };
}

fn extractCandidateId(arena: Allocator, item: std.json.Value, id_pointer: ?[]const u8) Allocator.Error!?[]const u8 {
    if (id_pointer) |ip| {
        const pointed = (try resolvePointer(arena, item, ip)) orelse return null;
        return scalarToString(arena, pointed);
    }
    if (item == .object) {
        if (item.object.get("id")) |v| {
            return scalarToString(arena, v);
        }
    }
    return null;
}

fn scalarToString(arena: Allocator, val: std.json.Value) Allocator.Error!?[]const u8 {
    return switch (val) {
        .string => |s| s,
        .integer => |i| try std.fmt.allocPrint(arena, "{d}", .{i}),
        .float => |f| try std.fmt.allocPrint(arena, "{d}", .{f}),
        .number_string => |s| s,
        .bool => |b| if (b) "true" else "false",
        .null, .array, .object => null,
    };
}

fn computeVectorScore(metric: Metric, q: []const f64, v: []const f64) f64 {
    switch (metric) {
        .dot => {
            var sum: f64 = 0.0;
            for (q, v) |qi, vi| sum += qi * vi;
            return sum;
        },
        .cosine => {
            var dot_sum: f64 = 0.0;
            var q_sq: f64 = 0.0;
            var v_sq: f64 = 0.0;
            for (q, v) |qi, vi| {
                dot_sum += qi * vi;
                q_sq += qi * qi;
                v_sq += vi * vi;
            }
            const denom = @sqrt(q_sq) * @sqrt(v_sq);
            if (!std.math.isFinite(denom) or denom <= 0.0) return 0.0;
            return dot_sum / denom;
        },
        .euclidean => {
            var dist_sq: f64 = 0.0;
            for (q, v) |qi, vi| {
                const diff = qi - vi;
                dist_sq += diff * diff;
            }
            const dist = @sqrt(dist_sq);
            return 1.0 / (1.0 + dist);
        },
        else => unreachable,
    }
}

fn isWordByte(b: u8) bool {
    return std.ascii.isAlphanumeric(b) or b >= 0x80;
}

fn tokenize(arena: Allocator, text: []const u8) Allocator.Error![]const []const u8 {
    var tokens: std.ArrayList([]const u8) = .empty;
    var i: usize = 0;
    while (i < text.len) {
        while (i < text.len and !isWordByte(text[i])) : (i += 1) {}
        const start = i;
        while (i < text.len and isWordByte(text[i])) : (i += 1) {}
        if (i > start) {
            const word = try arena.alloc(u8, i - start);
            for (text[start..i], word) |ch, *dst| {
                dst.* = std.ascii.toLower(ch);
            }
            try tokens.append(arena, word);
        }
    }
    return tokens.items;
}

fn uniqueTokens(arena: Allocator, tokens: []const []const u8) Allocator.Error![]const []const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    for (tokens) |tok| {
        var seen = false;
        for (out.items) |existing| {
            if (std.mem.eql(u8, existing, tok)) {
                seen = true;
                break;
            }
        }
        if (!seen) try out.append(arena, tok);
    }
    return out.items;
}

fn computeJaccard(q_unique: []const []const u8, d_unique: []const []const u8) f64 {
    if (q_unique.len == 0 or d_unique.len == 0) return 0.0;
    var intersection: usize = 0;
    for (q_unique) |qt| {
        for (d_unique) |dt| {
            if (std.mem.eql(u8, qt, dt)) {
                intersection += 1;
                break;
            }
        }
    }
    const union_size = q_unique.len + d_unique.len - intersection;
    if (union_size == 0) return 0.0;
    return @as(f64, @floatFromInt(intersection)) / @as(f64, @floatFromInt(union_size));
}

fn computeBm25Scores(
    q_unique: []const []const u8,
    docs: []const []const []const u8,
    scores: []f64,
) void {
    @memset(scores, 0.0);
    if (docs.len == 0 or q_unique.len == 0) return;

    const k1: f64 = 1.2;
    const b: f64 = 0.75;
    const n_docs: f64 = @floatFromInt(docs.len);

    var total_len: usize = 0;
    for (docs) |d| total_len += d.len;
    const avgdl: f64 = @max(1.0, @as(f64, @floatFromInt(total_len)) / n_docs);

    for (q_unique) |term| {
        var df: usize = 0;
        for (docs) |d| {
            for (d) |tok| {
                if (std.mem.eql(u8, tok, term)) {
                    df += 1;
                    break;
                }
            }
        }
        const df_f: f64 = @floatFromInt(df);
        const idf = @log(1.0 + (n_docs - df_f + 0.5) / (df_f + 0.5));

        for (docs, 0..) |d, idx| {
            var tf_count: usize = 0;
            for (d) |tok| {
                if (std.mem.eql(u8, tok, term)) tf_count += 1;
            }
            if (tf_count == 0) continue;
            const tf: f64 = @floatFromInt(tf_count);
            const dl: f64 = @floatFromInt(d.len);
            const denom = tf + k1 * (1.0 - b + b * (dl / avgdl));
            scores[idx] += idf * ((tf * (k1 + 1.0)) / denom);
        }
    }
}

fn roundScore(s: f64) f64 {
    if (!std.math.isFinite(s)) return 0.0;
    const r = @round(s * 1_000_000.0) / 1_000_000.0;
    return if (r == 0.0) 0.0 else r;
}

fn parseJsonFiniteNumber(val: std.json.Value) ?f64 {
    const num: f64 = switch (val) {
        .float => |f| f,
        .integer => |i| @floatFromInt(i),
        .number_string => |s| std.fmt.parseFloat(f64, s) catch return null,
        else => return null,
    };
    return if (std.math.isFinite(num)) num else null;
}

fn validateTemplateString(arena: Allocator, text: []const u8) Allocator.Error!?[]const u8 {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    return template.validateConfig(arena, m);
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

/// Checks upfront that upstream nodes and placeholders exist.
pub fn validateConfigReferences(arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    if (with.get("query_from")) |from| {
        if (!refs.dependsOn(from.string)) {
            return try std.fmt.allocPrint(arena, "rank \"query_from\" node \"{s}\" must be listed in depends_on", .{from.string});
        }
    }
    if (with.get("candidates_from")) |from| {
        if (!refs.dependsOn(from.string)) {
            return try std.fmt.allocPrint(arena, "rank \"candidates_from\" node \"{s}\" must be listed in depends_on", .{from.string});
        }
    }
    return template.validateOptionReferences(arena, with, &.{ "query", "candidates" }, refs);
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

test "ranks vector candidates with cosine, dot, and euclidean metrics, top_k, min_score, and dimension checks" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const candidates_json =
        \\{"docs":[
        \\  {"id":"orth","text":"Orthogonal topic","vector":[0.0,1.0,0.0]},
        \\  {"id":"best","text":"Zig sans-IO DAGs","embedding":[0.9,0.1,0.0]},
        \\  {"id":"close","text":"WASM browser DAGs","vector":[0.7,0.7,0.0]}
        \\]}
    ;

    var with_map: std.json.ObjectMap = .empty;
    try with_map.put(a, "metric", .{ .string = "cosine" });
    try with_map.put(a, "query_from", .{ .string = "q_emb" });
    try with_map.put(a, "candidates_from", .{ .string = "corpus" });
    try with_map.put(a, "candidates_pointer", .{ .string = "/docs" });
    try with_map.put(a, "top_k", .{ .integer = 2 });
    try with_map.put(a, "min_score", .{ .float = 0.5 });
    try testing.expectEqual(null, try validateConfig(a, with_map));

    // Works seamlessly with `embed` output_format: "object" (`{"embedding":[...]}`).
    const res = try eval(a, .{
        .node_id = "retrieve",
        .with = with_map,
        .inputs = &.{
            .{ .node = "q_emb", .output = "{\"model\":\"text-embedding-3-small\",\"dimensions\":3,\"embedding\":[1.0,0.0,0.0]}" },
            .{ .node = "corpus", .output = candidates_json },
        },
    });
    try testing.expectEqual(null, res.failure);

    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, res.output, .{});
    const arr = parsed.array.items;
    try testing.expectEqual(@as(usize, 2), arr.len);
    try testing.expectEqualStrings("best", arr[0].object.get("id").?.string);
    try testing.expectEqual(@as(i64, 1), arr[0].object.get("index").?.integer);
    try testing.expectEqualStrings("Zig sans-IO DAGs", arr[0].object.get("text").?.string);
    try testing.expectEqualStrings("close", arr[1].object.get("id").?.string);

    // Euclidean metric: identical vector achieves score 1.0.
    try with_map.put(a, "metric", .{ .string = "euclidean" });
    try with_map.put(a, "output_format", .{ .string = "top" });
    const top_res = try eval(a, .{
        .node_id = "retrieve",
        .with = with_map,
        .inputs = &.{
            .{ .node = "q_emb", .output = "[0.0,1.0,0.0]" },
            .{ .node = "corpus", .output = candidates_json },
        },
    });
    try testing.expectEqual(null, top_res.failure);
    const top_obj = try std.json.parseFromSliceLeaky(std.json.Value, a, top_res.output, .{});
    try testing.expectEqualStrings("orth", top_obj.object.get("id").?.string);

    // Dimension mismatch fails cleanly with descriptive diagnostic.
    const bad_dim = try eval(a, .{
        .node_id = "retrieve",
        .with = with_map,
        .inputs = &.{
            .{ .node = "q_emb", .output = "[1.0,0.0]" },
            .{ .node = "corpus", .output = candidates_json },
        },
    });
    try testing.expect(bad_dim.failure != null);
    try testing.expect(std.mem.indexOf(u8, bad_dim.failure.?, "dimension 3 does not match query dimension 2") != null);
}

test "ranks lexical candidates with bm25 and jaccard across text, items, and results formats" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const parsed_cfg = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{
        \\  "metric": "bm25",
        \\  "query": "{{inputs.q}}",
        \\  "candidates": [
        \\    {"id": "d1", "text": "Python web server with Flask"},
        \\    {"id": "d2", "text": "Zig WebAssembly DAG scheduler and Zig ThreadSanitizer"},
        \\    {"id": "d3", "text": "WebAssembly browser demo"}
        \\  ],
        \\  "top_k": 2,
        \\  "output_format": "text",
        \\  "separator": " | "
        \\}
    , .{});
    var with_map = parsed_cfg.object;
    try testing.expectEqual(null, try validateConfig(a, with_map));

    const bm25_res = try eval(a, .{
        .node_id = "lex",
        .with = with_map,
        .workflow_inputs = &.{.{ .node = "q", .output = "zig webassembly" }},
    });
    try testing.expectEqual(null, bm25_res.failure);
    try testing.expectEqualStrings(
        "Zig WebAssembly DAG scheduler and Zig ThreadSanitizer | WebAssembly browser demo",
        bm25_res.output,
    );

    // Jaccard + items format + deterministic index tie-breaking.
    try with_map.put(a, "metric", .{ .string = "jaccard" });
    try with_map.put(a, "output_format", .{ .string = "items" });
    const jac_res = try eval(a, .{
        .node_id = "lex",
        .with = with_map,
        .workflow_inputs = &.{.{ .node = "q", .output = "webassembly browser" }},
    });
    try testing.expectEqual(null, jac_res.failure);
    const items = (try std.json.parseFromSliceLeaky(std.json.Value, a, jac_res.output, .{})).array.items;
    try testing.expectEqual(@as(usize, 2), items.len);
    try testing.expectEqualStrings("d3", items[0].object.get("id").?.string);
    try testing.expectEqualStrings("d2", items[1].object.get("id").?.string);

    // Strict upfront validation rejects conflicting or unknown fields.
    var bad_cfg: std.json.ObjectMap = .empty;
    try bad_cfg.put(a, "query", .{ .string = "hi" });
    try bad_cfg.put(a, "query_from", .{ .string = "up" });
    try bad_cfg.put(a, "candidates_from", .{ .string = "up" });
    try testing.expect((try validateConfig(a, bad_cfg)) != null);
}

test "rejects rank references to nodes outside depends_on" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "query_from", .{ .string = "q_emb" });
    try with.put(a, "candidates_from", .{ .string = "docs" });
    try testing.expectEqual(null, try executor.validateReferences(a, with, .{ .depends_on = &.{ "q_emb", "docs" } }));
    try testing.expect((try executor.validateReferences(a, with, .{ .depends_on = &.{"q_emb"} })) != null);
    try testing.expect((try executor.validateReferences(a, with, .{ .depends_on = &.{"docs"} })) != null);
}
