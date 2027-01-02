//! Extracts structured JSON values, Markdown fenced code blocks, delimited
//! spans, or prefix-filtered lines from upstream text or LLM prose.
//!
//! Portable across native and WASM targets (zero OS or network I/O). Uses
//! deterministic linear-time scanners (no backtracking regexes) so untrusted
//! model outputs cannot trigger catastrophic ReDoS latency.

const std = @import("std");
const Executor = @import("../Executor.zig");
const workflow = @import("../workflow.zig");
const template = @import("template.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Mode = enum {
    json,
    fenced,
    between,
    lines,
};

pub const Occurrence = union(enum) {
    first,
    last,
    index: usize, // 1-based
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
        const known = std.mem.eql(u8, key, "text") or
            std.mem.eql(u8, key, "from") or
            std.mem.eql(u8, key, "pointer") or
            std.mem.eql(u8, key, "mode") or
            std.mem.eql(u8, key, "language") or
            std.mem.eql(u8, key, "start_delimiter") or
            std.mem.eql(u8, key, "end_delimiter") or
            std.mem.eql(u8, key, "prefix") or
            std.mem.eql(u8, key, "strip_prefix") or
            std.mem.eql(u8, key, "occurrence") or
            std.mem.eql(u8, key, "all") or
            std.mem.eql(u8, key, "trim") or
            std.mem.eql(u8, key, "required") or
            std.mem.eql(u8, key, "default");
        if (!known) return try std.fmt.allocPrint(arena, "extract: unknown option \"{s}\"", .{key});
    }

    const has_text = with.get("text") != null;
    const has_from = with.get("from") != null;
    if (has_text == has_from) {
        return "extract: specify exactly one of \"text\" or \"from\"";
    }

    if (with.get("text")) |t| {
        if (t != .string) return "extract: \"text\" must be a string";
        if (try validateTemplateString(arena, t.string)) |problem| return problem;
    }

    if (with.get("from")) |f| {
        if (f != .string or f.string.len == 0) {
            return "extract: \"from\" must be a non-empty upstream node ID";
        }
    }

    if (with.get("pointer")) |ptr| {
        if (ptr != .string or !workflow.validateJsonPointer(ptr.string)) {
            return "extract: \"pointer\" must be a valid RFC 6901 JSON pointer";
        }
    }

    var mode: Mode = .json;
    if (with.get("mode")) |m| {
        if (m != .string) {
            return "extract: \"mode\" must be \"json\", \"fenced\", \"between\", or \"lines\"";
        }
        mode = std.meta.stringToEnum(Mode, m.string) orelse
            return "extract: \"mode\" must be \"json\", \"fenced\", \"between\", or \"lines\"";
    }

    if (with.get("language")) |lang| {
        if (mode != .fenced) {
            return "extract: \"language\" is only supported when \"mode\" is \"fenced\"";
        }
        if (lang != .string or std.mem.trim(u8, lang.string, &std.ascii.whitespace).len == 0) {
            return "extract: \"language\" must be a non-empty string";
        }
    }

    const has_start = with.get("start_delimiter") != null;
    const has_end = with.get("end_delimiter") != null;
    if (mode == .between) {
        if (!has_start or !has_end) {
            return "extract: \"between\" mode requires both \"start_delimiter\" and \"end_delimiter\"";
        }
        const s = with.get("start_delimiter").?;
        const e = with.get("end_delimiter").?;
        if (s != .string or s.string.len == 0) {
            return "extract: \"start_delimiter\" must be a non-empty string";
        }
        if (e != .string or e.string.len == 0) {
            return "extract: \"end_delimiter\" must be a non-empty string";
        }
    } else if (has_start or has_end) {
        return "extract: \"start_delimiter\" and \"end_delimiter\" are only supported when \"mode\" is \"between\"";
    }

    if (mode == .lines) {
        const p = with.get("prefix") orelse
            return "extract: \"lines\" mode requires \"prefix\"";
        if (p != .string or p.string.len == 0) {
            return "extract: \"prefix\" must be a non-empty string";
        }
        if (with.get("strip_prefix")) |sp| {
            if (sp != .bool) return "extract: \"strip_prefix\" must be a boolean";
        }
    } else {
        if (with.get("prefix") != null) {
            return "extract: \"prefix\" is only supported when \"mode\" is \"lines\"";
        }
        if (with.get("strip_prefix") != null) {
            return "extract: \"strip_prefix\" is only supported when \"mode\" is \"lines\"";
        }
    }

    var all = false;
    if (with.get("all")) |a| {
        if (a != .bool) return "extract: \"all\" must be a boolean";
        all = a.bool;
    }

    if (with.get("occurrence")) |occ| {
        if (all) {
            return "extract: cannot combine \"occurrence\" with \"all: true\"";
        }
        if (parseOccurrence(occ) == null) {
            return "extract: \"occurrence\" must be \"first\", \"last\", or a positive integer";
        }
    }

    if (with.get("trim")) |tr| {
        if (tr != .bool) return "extract: \"trim\" must be a boolean";
    }

    if (with.get("required")) |req| {
        if (req != .bool) return "extract: \"required\" must be a boolean";
        if (req.bool and with.get("default") != null) {
            return "extract: cannot combine \"default\" with \"required: true\"";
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
                "extract \"from\" node \"{s}\" must be listed in depends_on",
                .{from.string},
            );
        }
    }
    if (try template.validateOptionReferences(arena, with, &.{"text"}, refs)) |problem| return problem;
    return null;
}

fn parseOccurrence(val: std.json.Value) ?Occurrence {
    return switch (val) {
        .string => |s| if (std.mem.eql(u8, s, "first"))
            .first
        else if (std.mem.eql(u8, s, "last"))
            .last
        else
            null,
        .integer => |n| if (n >= 1) .{ .index = @intCast(n) } else null,
        else => null,
    };
}

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const mode: Mode = if (request.with.get("mode")) |m|
        std.meta.stringToEnum(Mode, m.string).?
    else
        .json;
    const all: bool = if (request.with.get("all")) |a| a.bool else false;
    const has_explicit_occ = request.with.get("occurrence") != null;
    const occ: Occurrence = if (request.with.get("occurrence")) |o|
        parseOccurrence(o).?
    else
        .first;
    const do_trim: bool = if (request.with.get("trim")) |tr| tr.bool else true;
    const default_val = request.with.get("default");
    const required: bool = if (request.with.get("required")) |r|
        r.bool
    else
        (default_val == null);

    const source: []const u8 = switch (try extractSourceText(arena, request)) {
        .ok => |s| s,
        .fail => |msg| return .{ .failure = msg },
    };

    var matches: std.ArrayList([]const u8) = .empty;
    switch (mode) {
        .json => try collectJsonMatches(arena, source, &matches),
        .fenced => {
            const want_lang: ?[]const u8 = if (request.with.get("language")) |l|
                std.mem.trim(u8, l.string, &std.ascii.whitespace)
            else
                null;
            try collectFencedMatches(arena, source, want_lang, do_trim, &matches);
        },
        .between => {
            const start_delim = request.with.get("start_delimiter").?.string;
            const end_delim = request.with.get("end_delimiter").?.string;
            try collectBetweenMatches(arena, source, start_delim, end_delim, do_trim, &matches);
        },
        .lines => {
            const prefix = request.with.get("prefix").?.string;
            const strip_prefix = if (request.with.get("strip_prefix")) |sp| sp.bool else true;
            try collectLinesMatches(arena, source, prefix, strip_prefix, do_trim, &matches);
        },
    }

    if (all) {
        if (matches.items.len == 0) {
            if (required) {
                return .{ .failure = try formatNoMatchError(arena, mode, request.with) };
            }
            return .{ .output = try resolveDefaultOutput(arena, default_val, true) };
        }
        return switch (mode) {
            .json => .{ .output = try joinJsonValuesAsArray(arena, matches.items) },
            .fenced, .between, .lines => .{
                .output = try std.json.Stringify.valueAlloc(arena, matches.items, .{}),
            },
        };
    }

    // Special case: `mode: lines` with `all: false` and no explicit `occurrence`
    // joins all filtered lines with "\n".
    if (mode == .lines and !has_explicit_occ) {
        if (matches.items.len == 0) {
            if (required) {
                return .{ .failure = try formatNoMatchError(arena, mode, request.with) };
            }
            return .{ .output = try resolveDefaultOutput(arena, default_val, false) };
        }
        return .{ .output = try std.mem.join(arena, "\n", matches.items) };
    }

    const chosen: ?[]const u8 = switch (occ) {
        .first => if (matches.items.len > 0) matches.items[0] else null,
        .last => if (matches.items.len > 0) matches.items[matches.items.len - 1] else null,
        .index => |idx1| if (idx1 >= 1 and idx1 <= matches.items.len) matches.items[idx1 - 1] else null,
    };

    if (chosen) |val| {
        return .{ .output = val };
    }
    if (required) {
        if (matches.items.len > 0) {
            if (occ == .index) {
                return .{
                    .failure = try std.fmt.allocPrint(
                        arena,
                        "extract: requested occurrence {d}, but only {d} match(es) found",
                        .{ occ.index, matches.items.len },
                    ),
                };
            }
        }
        return .{ .failure = try formatNoMatchError(arena, mode, request.with) };
    }
    return .{ .output = try resolveDefaultOutput(arena, default_val, false) };
}

fn formatNoMatchError(arena: Allocator, mode: Mode, with: std.json.ObjectMap) Allocator.Error![]const u8 {
    return switch (mode) {
        .json => "extract: no valid JSON object or array found in input",
        .fenced => if (with.get("language")) |l|
            try std.fmt.allocPrint(arena, "extract: no fenced \"{s}\" code block found in input", .{l.string})
        else
            "extract: no fenced code block found in input",
        .between => try std.fmt.allocPrint(
            arena,
            "extract: no span found between \"{s}\" and \"{s}\"",
            .{ with.get("start_delimiter").?.string, with.get("end_delimiter").?.string },
        ),
        .lines => try std.fmt.allocPrint(
            arena,
            "extract: no lines matching prefix \"{s}\"",
            .{with.get("prefix").?.string},
        ),
    };
}

fn resolveDefaultOutput(arena: Allocator, default_val: ?std.json.Value, all: bool) Allocator.Error![]const u8 {
    const dv = default_val orelse return if (all) "[]" else "";
    return switch (dv) {
        .string => |s| s,
        else => try std.json.Stringify.valueAlloc(arena, dv, .{}),
    };
}

fn joinJsonValuesAsArray(arena: Allocator, slices: []const []const u8) Allocator.Error![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.append(arena, '[');
    for (slices, 0..) |sl, idx| {
        if (idx > 0) try out.append(arena, ',');
        try out.appendSlice(arena, sl);
    }
    try out.append(arena, ']');
    return out.items;
}

const FencedBlock = struct {
    lang: []const u8,
    content: []const u8,
};

fn scanFencedBlocks(arena: Allocator, source: []const u8) Allocator.Error![]const FencedBlock {
    var blocks: std.ArrayList(FencedBlock) = .empty;
    var pos: usize = 0;

    while (pos < source.len) {
        const line_end_nl = std.mem.indexOfScalarPos(u8, source, pos, '\n');
        const raw_line_end = line_end_nl orelse source.len;
        const clean_line_end = if (raw_line_end > pos and source[raw_line_end - 1] == '\r')
            raw_line_end - 1
        else
            raw_line_end;
        const next_line_start = if (line_end_nl) |nl| nl + 1 else source.len;

        if (parseFenceOpenLine(source[pos..clean_line_end])) |open| {
            const content_start = next_line_start;
            var scan_pos = next_line_start;
            var found_close = false;
            var content_end: usize = content_start;

            while (scan_pos < source.len) {
                const cl_nl = std.mem.indexOfScalarPos(u8, source, scan_pos, '\n');
                const cl_raw_end = cl_nl orelse source.len;
                const cl_clean_end = if (cl_raw_end > scan_pos and source[cl_raw_end - 1] == '\r')
                    cl_raw_end - 1
                else
                    cl_raw_end;
                const cl_next = if (cl_nl) |nl| nl + 1 else source.len;

                if (isFenceCloseLine(source[scan_pos..cl_clean_end], open.ch, open.count)) {
                    found_close = true;
                    content_end = scan_pos;
                    if (content_end > content_start and source[content_end - 1] == '\n') {
                        content_end -= 1;
                        if (content_end > content_start and source[content_end - 1] == '\r') {
                            content_end -= 1;
                        }
                    }
                    pos = cl_next;
                    break;
                }
                scan_pos = cl_next;
            }

            if (found_close) {
                try blocks.append(arena, .{
                    .lang = open.lang,
                    .content = source[content_start..content_end],
                });
                continue;
            }
        }

        pos = next_line_start;
    }

    return blocks.items;
}

const FenceOpen = struct {
    ch: u8,
    count: usize,
    lang: []const u8,
};

fn parseFenceOpenLine(line: []const u8) ?FenceOpen {
    var i: usize = 0;
    while (i < line.len and (line[i] == ' ' or line[i] == '\t')) : (i += 1) {}
    if (i >= line.len) return null;
    const ch = line[i];
    if (ch != '`' and ch != '~') return null;

    var count: usize = 0;
    while (i < line.len and line[i] == ch) : (i += 1) {
        count += 1;
    }
    if (count < 3) return null;

    const rest = line[i..];
    // CommonMark: backtick fence info strings cannot contain backticks.
    if (ch == '`' and std.mem.indexOfScalar(u8, rest, '`') != null) return null;

    const trimmed = std.mem.trim(u8, rest, " \t");
    var tok_end: usize = 0;
    while (tok_end < trimmed.len and
        trimmed[tok_end] != ' ' and
        trimmed[tok_end] != '\t' and
        trimmed[tok_end] != ',' and
        trimmed[tok_end] != '{') : (tok_end += 1)
    {}
    return .{
        .ch = ch,
        .count = count,
        .lang = trimmed[0..tok_end],
    };
}

fn isFenceCloseLine(line: []const u8, want_ch: u8, min_count: usize) bool {
    var i: usize = 0;
    while (i < line.len and (line[i] == ' ' or line[i] == '\t')) : (i += 1) {}
    var count: usize = 0;
    while (i < line.len and line[i] == want_ch) : (i += 1) {
        count += 1;
    }
    if (count < min_count) return false;
    while (i < line.len) : (i += 1) {
        if (line[i] != ' ' and line[i] != '\t') return false;
    }
    return true;
}

fn collectFencedMatches(
    arena: Allocator,
    source: []const u8,
    want_lang: ?[]const u8,
    do_trim: bool,
    out: *std.ArrayList([]const u8),
) Allocator.Error!void {
    const blocks = try scanFencedBlocks(arena, source);
    for (blocks) |b| {
        if (want_lang) |wl| {
            if (!std.ascii.eqlIgnoreCase(b.lang, wl)) continue;
        }
        const piece = if (do_trim) std.mem.trim(u8, b.content, &std.ascii.whitespace) else b.content;
        try out.append(arena, piece);
    }
}

fn collectJsonMatches(
    arena: Allocator,
    source: []const u8,
    out: *std.ArrayList([]const u8),
) Allocator.Error!void {
    const blocks = try scanFencedBlocks(arena, source);
    if (blocks.len > 0) {
        // 1. Prefer explicitly json/jsonc-tagged fenced blocks first.
        for (blocks) |b| {
            if (std.ascii.eqlIgnoreCase(b.lang, "json") or std.ascii.eqlIgnoreCase(b.lang, "jsonc")) {
                try scanBalancedJsonInText(arena, b.content, out);
            }
        }
        if (out.items.len > 0) return;

        // 2. Next check untagged fenced blocks.
        for (blocks) |b| {
            if (b.lang.len == 0) {
                try scanBalancedJsonInText(arena, b.content, out);
            }
        }
        if (out.items.len > 0) return;
    }

    // 3. Fall back to linear-time balanced JSON scanner over raw text.
    try scanBalancedJsonInText(arena, source, out);
}

const OpenBracket = struct {
    ch: u8,
    pos: usize,
};

const ByteSpan = struct {
    start: usize,
    end: usize,
};

/// Linear-time quote/escape-aware balanced `{...}` / `[...]` JSON extractor.
/// Verified against `std.json` with a strict $O(N)$ validation byte budget so
/// deeply nested adversarial prose can never trigger quadratic rescanning.
fn scanBalancedJsonInText(
    arena: Allocator,
    text: []const u8,
    out: *std.ArrayList([]const u8),
) Allocator.Error!void {
    var stack: std.ArrayList(OpenBracket) = .empty;
    var inner_candidates: std.ArrayList(ByteSpan) = .empty;
    var in_string = false;
    var validation_budget: usize = text.len *| 4 +| 1024;

    var i: usize = 0;
    while (i < text.len) {
        const c = text[i];
        if (in_string) {
            if (c == '\\') {
                i += if (i + 1 < text.len) 2 else 1;
                continue;
            }
            if (c == '"') {
                in_string = false;
                i += 1;
                continue;
            }
            if (c < 0x20) {
                // RFC 8259 forbids raw unescaped control chars (< 0x20) in JSON strings;
                // flush any inner balanced candidates before resetting broken prose state.
                try harvestInnerCandidates(arena, text, inner_candidates.items, &validation_budget, out);
                inner_candidates.clearRetainingCapacity();
                stack.clearRetainingCapacity();
                in_string = false;
                i += 1;
                continue;
            }
            i += 1;
            continue;
        }

        if (c == '"' and stack.items.len > 0) {
            in_string = true;
            i += 1;
            continue;
        }

        if (c == '{' or c == '[') {
            try stack.append(arena, .{ .ch = c, .pos = i });
            i += 1;
            continue;
        }

        if (c == '}' or c == ']') {
            if (stack.items.len == 0) {
                i += 1;
                continue;
            }
            const want_open: u8 = if (c == '}') '{' else '[';
            const top = stack.items[stack.items.len - 1];
            if (top.ch != want_open) {
                try harvestInnerCandidates(arena, text, inner_candidates.items, &validation_budget, out);
                inner_candidates.clearRetainingCapacity();
                stack.clearRetainingCapacity();
                i += 1;
                continue;
            }

            _ = stack.pop();
            const span: ByteSpan = .{ .start = top.pos, .end = i + 1 };
            if (stack.items.len == 0) {
                const slice = text[span.start..span.end];
                if (isValidJsonComposite(arena, slice, &validation_budget)) {
                    try out.append(arena, slice);
                } else {
                    try harvestInnerCandidates(arena, text, inner_candidates.items, &validation_budget, out);
                }
                inner_candidates.clearRetainingCapacity();
            } else {
                try inner_candidates.append(arena, span);
            }
            i += 1;
            continue;
        }

        i += 1;
    }

    if (inner_candidates.items.len > 0) {
        try harvestInnerCandidates(arena, text, inner_candidates.items, &validation_budget, out);
    }
}

fn harvestInnerCandidates(
    arena: Allocator,
    text: []const u8,
    candidates: []const ByteSpan,
    validation_budget: *usize,
    out: *std.ArrayList([]const u8),
) Allocator.Error!void {
    if (candidates.len == 0) return;

    // `candidates` are recorded in post-order (innermost closed first, outermost closed last).
    // Walking backward visits outermost spans first so children inside a valid span are skipped.
    var accepted_rev: std.ArrayList(ByteSpan) = .empty;
    var idx = candidates.len;
    while (idx > 0) {
        idx -= 1;
        const cand = candidates[idx];
        var covered = false;
        for (accepted_rev.items) |acc| {
            if (cand.start >= acc.start and cand.end <= acc.end) {
                covered = true;
                break;
            }
        }
        if (covered) continue;

        const slice = text[cand.start..cand.end];
        if (isValidJsonComposite(arena, slice, validation_budget)) {
            try accepted_rev.append(arena, cand);
        }
    }

    var k = accepted_rev.items.len;
    while (k > 0) {
        k -= 1;
        const sp = accepted_rev.items[k];
        try out.append(arena, text[sp.start..sp.end]);
    }
}

fn isValidJsonComposite(arena: Allocator, slice: []const u8, validation_budget: *usize) bool {
    if (slice.len < 2 or validation_budget.* == 0) return false;
    validation_budget.* -|= slice.len;
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, slice, .{}) catch return false;
    return parsed == .object or parsed == .array;
}

fn collectBetweenMatches(
    arena: Allocator,
    source: []const u8,
    start_delim: []const u8,
    end_delim: []const u8,
    do_trim: bool,
    out: *std.ArrayList([]const u8),
) Allocator.Error!void {
    var pos: usize = 0;
    while (pos < source.len) {
        const s = std.mem.indexOfPos(u8, source, pos, start_delim) orelse break;
        const content_start = s + start_delim.len;
        const e = std.mem.indexOfPos(u8, source, content_start, end_delim) orelse break;
        const raw = source[content_start..e];
        const piece = if (do_trim) std.mem.trim(u8, raw, &std.ascii.whitespace) else raw;
        try out.append(arena, piece);
        pos = e + end_delim.len;
    }
}

fn collectLinesMatches(
    arena: Allocator,
    source: []const u8,
    prefix: []const u8,
    strip_prefix: bool,
    do_trim: bool,
    out: *std.ArrayList([]const u8),
) Allocator.Error!void {
    var pos: usize = 0;
    while (pos < source.len) {
        const nl = std.mem.indexOfScalarPos(u8, source, pos, '\n');
        const raw_end = nl orelse source.len;
        const clean_end = if (raw_end > pos and source[raw_end - 1] == '\r') raw_end - 1 else raw_end;
        const line = source[pos..clean_end];

        const view = if (do_trim) std.mem.trimStart(u8, line, " \t") else line;
        if (std.mem.startsWith(u8, view, prefix)) {
            const after = if (strip_prefix) view[prefix.len..] else view;
            const piece = if (do_trim) std.mem.trim(u8, after, &std.ascii.whitespace) else after;
            try out.append(arena, piece);
        }

        pos = if (nl) |idx| idx + 1 else source.len;
    }
}

const SourceResult = union(enum) {
    ok: []const u8,
    fail: []const u8,
};

fn extractSourceText(arena: Allocator, request: Executor.Request) Allocator.Error!SourceResult {
    const raw: []const u8 = blk: {
        if (request.with.get("from")) |from_val| {
            break :blk findInput(request.inputs, from_val.string) orelse return .{
                .fail = try std.fmt.allocPrint(arena, "extract: unknown upstream input \"{s}\"", .{from_val.string}),
            };
        }
        const rendered = try template.renderText(
            arena,
            request.with.get("text").?.string,
            request.inputs,
            request.workflow_inputs,
        );
        if (rendered.failure) |msg| return .{ .fail = msg };
        break :blk rendered.output;
    };

    const ptr_val = request.with.get("pointer") orelse return .{ .ok = raw };
    const root = std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch return .{
        .fail = "extract: source is not valid JSON for pointer extraction",
    };
    const pointed = (try resolvePointer(arena, root, ptr_val.string)) orelse return .{
        .fail = try std.fmt.allocPrint(arena, "extract: pointer \"{s}\" not found", .{ptr_val.string}),
    };
    return switch (pointed) {
        .string => |s| .{ .ok = s },
        .integer => |n| .{ .ok = try std.fmt.allocPrint(arena, "{d}", .{n}) },
        .float => |f| .{ .ok = try std.fmt.allocPrint(arena, "{d}", .{f}) },
        .number_string => |s| .{ .ok = s },
        .bool => |b| .{ .ok = if (b) "true" else "false" },
        .null => .{ .ok = "" },
        .array, .object => .{ .ok = try std.json.Stringify.valueAlloc(arena, pointed, .{}) },
    };
}

fn validateTemplateString(arena: Allocator, text: []const u8) Allocator.Error!?[]const u8 {
    var m: std.json.ObjectMap = .empty;
    try m.put(arena, "template", .{ .string = text });
    if (try template.validateConfig(arena, m)) |problem| {
        return try std.fmt.allocPrint(arena, "extract: {s}", .{problem});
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

test "extract validates config options and upstream references strictly" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Missing both text and from.
    try testing.expect((try validateConfig(a, try parseJsonObject(a, "{}"))) != null);
    // Both text and from.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"text":"hi","from":"up"}
    ))) != null);
    // Unknown option.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","bogus":1}
    ))) != null);
    // Language only allowed in fenced mode.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","mode":"json","language":"json"}
    ))) != null);
    // between requires start_delimiter and end_delimiter.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","mode":"between","start_delimiter":"<tag>"}
    ))) != null);
    // lines requires prefix.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","mode":"lines"}
    ))) != null);
    // occurrence cannot combine with all: true.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","all":true,"occurrence":"last"}
    ))) != null);
    // required: true cannot combine with default.
    try testing.expect((try validateConfig(a, try parseJsonObject(a,
        \\{"from":"up","required":true,"default":"{}"}
    ))) != null);

    // Valid config and reference checks.
    const valid_from = try parseJsonObject(a,
        \\{"from":"llm_step","mode":"json"}
    );
    try testing.expectEqual(null, try validateConfig(a, valid_from));
    try testing.expect((try validateConfigReferences(a, valid_from, .{ .depends_on = &.{"other"} })) != null);
    try testing.expectEqual(null, try validateConfigReferences(a, valid_from, .{ .depends_on = &.{"llm_step"} }));

    const valid_tpl = try parseJsonObject(a,
        \\{"text":"Reply: {{inputs.prompt}} -> {{draft}}","mode":"fenced","language":"sql"}
    );
    try testing.expectEqual(null, try validateConfig(a, valid_tpl));
    try testing.expect((try validateConfigReferences(a, valid_tpl, .{
        .inputs = &.{.{ .name = "prompt", .type = .string }},
        .depends_on = &.{},
    })) != null);
    try testing.expectEqual(null, try validateConfigReferences(a, valid_tpl, .{
        .inputs = &.{.{ .name = "prompt", .type = .string }},
        .depends_on = &.{"draft"},
    }));
}

test "extract mode json extracts prose-wrapped and fenced JSON with escaped quotes and braces" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Prose with invalid {placeholder}, escaped quotes/braces, and nested arrays/objects.
    const prose =
        \\Sure! Note {placeholder} in prose and unclosed { brace:
        \\{"status":"ok","note":"quote \" and braces } { [ ] \\ end","items":[{"id":1},{"id":2}]}
        \\Let me know if you need changes!
    ;
    const with1 = try parseJsonObject(a,
        \\{"from":"llm","mode":"json"}
    );
    const out1 = try eval(a, .{
        .node_id = "ext",
        .with = with1,
        .inputs = &.{.{ .node = "llm", .output = prose }},
    });
    try testing.expectEqual(null, out1.failure);
    try testing.expectEqualStrings(
        \\{"status":"ok","note":"quote \" and braces } { [ ] \\ end","items":[{"id":1},{"id":2}]}
    , out1.output);

    // 2. Fenced ```json block takes precedence over inline prose JSON.
    const fenced_prose =
        \\Inline example {"draft":true} should be ignored in favor of fenced JSON:
        \\```JSON
        \\[{"id":"a","score":0.95},{"id":"b","score":0.42}]
        \\```
    ;
    const out2 = try eval(a, .{
        .node_id = "ext",
        .with = with1,
        .inputs = &.{.{ .node = "llm", .output = fenced_prose }},
    });
    try testing.expectEqual(null, out2.failure);
    try testing.expectEqualStrings(
        \\[{"id":"a","score":0.95},{"id":"b","score":0.42}]
    , out2.output);

    // 3. Multiple JSON objects in prose: `occurrence: "last"` and `all: true`.
    const multi_json = "First: {\"step\":1} and second: {\"step\":2}";
    const with_last = try parseJsonObject(a,
        \\{"from":"llm","mode":"json","occurrence":"last"}
    );
    const out_last = try eval(a, .{
        .node_id = "ext",
        .with = with_last,
        .inputs = &.{.{ .node = "llm", .output = multi_json }},
    });
    try testing.expectEqual(null, out_last.failure);
    try testing.expectEqualStrings("{\"step\":2}", out_last.output);

    const with_all = try parseJsonObject(a,
        \\{"from":"llm","mode":"json","all":true}
    );
    const out_all = try eval(a, .{
        .node_id = "ext",
        .with = with_all,
        .inputs = &.{.{ .node = "llm", .output = multi_json }},
    });
    try testing.expectEqual(null, out_all.failure);
    try testing.expectEqualStrings("[{\"step\":1},{\"step\":2}]", out_all.output);
}

test "extract supports fenced language filtering, between delimiters, lines prefix, pointer, and defaults" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Fenced blocks with ``` and ~~~, language filtering, and 1-based occurrence index.
    const md =
        \\Here is Python:
        \\```python
        \\print("hi")
        \\```
        \\First SQL:
        \\```SQL
        \\SELECT 1;
        \\```
        \\Second SQL:
        \\~~~sql
        \\SELECT 2;
        \\~~~
    ;
    const with_sql_2 = try parseJsonObject(a,
        \\{"from":"doc","mode":"fenced","language":"sql","occurrence":2}
    );
    try testing.expectEqual(null, try validateConfig(a, with_sql_2));
    const res_sql_2 = try eval(a, .{
        .node_id = "sql",
        .with = with_sql_2,
        .inputs = &.{.{ .node = "doc", .output = md }},
    });
    try testing.expectEqual(null, res_sql_2.failure);
    try testing.expectEqualStrings("SELECT 2;", res_sql_2.output);

    const with_sql_all = try parseJsonObject(a,
        \\{"from":"doc","mode":"fenced","language":"sql","all":true}
    );
    const res_sql_all = try eval(a, .{
        .node_id = "sql",
        .with = with_sql_all,
        .inputs = &.{.{ .node = "doc", .output = md }},
    });
    try testing.expectEqual(null, res_sql_all.failure);
    try testing.expectEqualStrings("[\"SELECT 1;\",\"SELECT 2;\"]", res_sql_all.output);

    // `between` mode with `pointer` and `all: true`.
    const wrapped_json =
        \\{"message":{"content":"Thought: <answer>42</answer> Bonus: <answer> 99 </answer>"}}
    ;
    const with_between = try parseJsonObject(a,
        \\{"from":"resp","pointer":"/message/content","mode":"between","start_delimiter":"<answer>","end_delimiter":"</answer>","all":true}
    );
    try testing.expectEqual(null, try validateConfig(a, with_between));
    const res_between = try eval(a, .{
        .node_id = "ans",
        .with = with_between,
        .inputs = &.{.{ .node = "resp", .output = wrapped_json }},
    });
    try testing.expectEqual(null, res_between.failure);
    try testing.expectEqualStrings("[\"42\",\"99\"]", res_between.output);

    // `lines` mode into joined string vs JSON array (`all: true`).
    const bullets =
        \\Summary:
        \\  - Zero-hop WASM
        \\  - Fallback safety
        \\Done.
    ;
    const with_lines_str = try parseJsonObject(a,
        \\{"text":"{{raw}}","mode":"lines","prefix":"- "}
    );
    const res_lines_str = try eval(a, .{
        .node_id = "ln",
        .with = with_lines_str,
        .inputs = &.{.{ .node = "raw", .output = bullets }},
    });
    try testing.expectEqual(null, res_lines_str.failure);
    try testing.expectEqualStrings("Zero-hop WASM\nFallback safety", res_lines_str.output);

    const with_lines_arr = try parseJsonObject(a,
        \\{"text":"{{raw}}","mode":"lines","prefix":"- ","all":true}
    );
    const res_lines_arr = try eval(a, .{
        .node_id = "ln",
        .with = with_lines_arr,
        .inputs = &.{.{ .node = "raw", .output = bullets }},
    });
    try testing.expectEqual(null, res_lines_arr.failure);
    try testing.expectEqualStrings("[\"Zero-hop WASM\",\"Fallback safety\"]", res_lines_arr.output);

    // Missing match when required: true fails; required: false / default emits fallback.
    const with_req = try parseJsonObject(a,
        \\{"text":"no json here","mode":"json"}
    );
    const res_req = try eval(a, .{ .node_id = "fail_ext", .with = with_req });
    try testing.expect(res_req.failure != null);

    const with_def = try parseJsonObject(a,
        \\{"text":"no json here","mode":"json","required":false,"default":{"items":[]}}
    );
    try testing.expectEqual(null, try validateConfig(a, with_def));
    const res_def = try eval(a, .{ .node_id = "def_ext", .with = with_def });
    try testing.expectEqual(null, res_def.failure);
    try testing.expectEqualStrings("{\"items\":[]}", res_def.output);
}
