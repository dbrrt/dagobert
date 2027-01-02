//! Splits text documents into UTF-8 codepoint-safe chunks using `fixed`,
//! `sentences`, `paragraphs`, or heading-aware `markdown` strategies.
//!
//! Portable across native and WASM targets (zero OS or network I/O). Emits
//! either structured chunk objects (`[{ id, index, start, end, heading?, text }]`,
//! directly compatible with `rank` `candidates_from`) or a JSON array of strings.

const std = @import("std");
const Executor = @import("../Executor.zig");
const Scheduler = @import("../Scheduler.zig");
const workflow = @import("../workflow.zig");
const template = @import("template.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

pub const Strategy = enum {
    fixed,
    sentences,
    paragraphs,
    markdown,
};

pub const OutputFormat = enum {
    chunks,
    strings,
};

pub const default_max_chars: usize = 512;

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
            std.mem.eql(u8, key, "strategy") or
            std.mem.eql(u8, key, "max_chars") or
            std.mem.eql(u8, key, "overlap") or
            std.mem.eql(u8, key, "max_chunks") or
            std.mem.eql(u8, key, "id_prefix") or
            std.mem.eql(u8, key, "trim") or
            std.mem.eql(u8, key, "output_format");
        if (!known) return try std.fmt.allocPrint(arena, "chunk: unknown option \"{s}\"", .{key});
    }

    const has_text = with.get("text") != null;
    const has_from = with.get("from") != null;
    if (has_text == has_from) {
        return "chunk: specify exactly one of \"text\" or \"from\"";
    }

    if (with.get("text")) |t| {
        if (t != .string) return "chunk: \"text\" must be a string";
        if (try validateTemplateString(arena, t.string)) |problem| return problem;
    }

    if (with.get("from")) |f| {
        if (f != .string or f.string.len == 0) {
            return "chunk: \"from\" must be a non-empty upstream node ID";
        }
    }

    if (with.get("pointer")) |ptr| {
        if (ptr != .string or !workflow.validateJsonPointer(ptr.string)) {
            return "chunk: \"pointer\" must be a valid RFC 6901 JSON pointer";
        }
    }

    if (with.get("strategy")) |st| {
        if (st != .string or std.meta.stringToEnum(Strategy, st.string) == null) {
            return "chunk: \"strategy\" must be \"fixed\", \"sentences\", \"paragraphs\", or \"markdown\"";
        }
    }

    var max_chars: usize = default_max_chars;
    if (with.get("max_chars")) |mc| {
        if (mc != .integer or mc.integer <= 0) {
            return "chunk: \"max_chars\" must be a positive integer";
        }
        max_chars = @intCast(mc.integer);
    }

    if (with.get("overlap")) |ov| {
        if (ov != .integer or ov.integer < 0) {
            return "chunk: \"overlap\" must be a non-negative integer";
        }
        const overlap_usize: usize = @intCast(ov.integer);
        if (overlap_usize >= max_chars) {
            return "chunk: \"overlap\" must be less than \"max_chars\"";
        }
    }

    if (with.get("max_chunks")) |limit| {
        if (limit != .integer or limit.integer <= 0) {
            return "chunk: \"max_chunks\" must be a positive integer";
        }
    }

    if (with.get("id_prefix")) |pref| {
        if (pref != .string or pref.string.len == 0) {
            return "chunk: \"id_prefix\" must be a non-empty string";
        }
    }

    if (with.get("trim")) |tr| {
        if (tr != .bool) return "chunk: \"trim\" must be a boolean";
    }

    if (with.get("output_format")) |fmt| {
        if (fmt != .string or std.meta.stringToEnum(OutputFormat, fmt.string) == null) {
            return "chunk: \"output_format\" must be \"chunks\" or \"strings\"";
        }
    }

    return null;
}

pub fn validateConfigReferences(arena: Allocator, with: std.json.ObjectMap, refs: Executor.References) Allocator.Error!?[]const u8 {
    if (with.get("from")) |from| {
        if (!refs.dependsOn(from.string)) {
            return try std.fmt.allocPrint(arena, "chunk \"from\" node \"{s}\" must be listed in depends_on", .{from.string});
        }
    }
    if (try template.validateOptionReferences(arena, with, &.{"text"}, refs)) |problem| return problem;
    return null;
}

const Span = struct {
    start: usize,
    end: usize,
    heading: ?[]const u8 = null,
};

const CodepointDoc = struct {
    bytes: []const u8,
    offsets: []const usize,
    cps: []const u21,

    fn init(arena: Allocator, raw: []const u8) Allocator.Error!CodepointDoc {
        const safe = try Scheduler.toUtf8(arena, raw);
        var offsets: std.ArrayList(usize) = .empty;
        var cps: std.ArrayList(u21) = .empty;

        var view = std.unicode.Utf8View.initUnchecked(safe);
        var it = view.iterator();
        var byte_pos: usize = 0;
        while (it.nextCodepointSlice()) |cp_slice| {
            try offsets.append(arena, byte_pos);
            const cp = std.unicode.utf8Decode(cp_slice) catch 0xFFFD;
            try cps.append(arena, cp);
            byte_pos += cp_slice.len;
        }
        try offsets.append(arena, safe.len);

        return .{
            .bytes = safe,
            .offsets = offsets.items,
            .cps = cps.items,
        };
    }

    fn len(self: CodepointDoc) usize {
        return self.cps.len;
    }

    fn slice(self: CodepointDoc, start: usize, end: usize) []const u8 {
        return self.bytes[self.offsets[start]..self.offsets[end]];
    }

    const Range = struct {
        start: usize,
        end: usize,
    };

    fn maybeTrim(self: CodepointDoc, start: usize, end: usize, do_trim: bool) Range {
        if (!do_trim) return .{ .start = start, .end = end };
        var s = start;
        var e = end;
        while (s < e and isUnicodeSpace(self.cps[s])) : (s += 1) {}
        while (e > s and isUnicodeSpace(self.cps[e - 1])) : (e -= 1) {}
        return .{ .start = s, .end = e };
    }
};

pub fn eval(arena: Allocator, request: Executor.Request) Allocator.Error!Executor.Outcome {
    const strategy: Strategy = if (request.with.get("strategy")) |st|
        std.meta.stringToEnum(Strategy, st.string).?
    else
        .paragraphs;
    const out_fmt: OutputFormat = if (request.with.get("output_format")) |fmt|
        std.meta.stringToEnum(OutputFormat, fmt.string).?
    else
        .chunks;
    const max_chars: usize = if (request.with.get("max_chars")) |mc|
        @intCast(mc.integer)
    else
        default_max_chars;
    const overlap: usize = if (request.with.get("overlap")) |ov|
        @intCast(ov.integer)
    else
        0;
    const max_chunks: ?usize = if (request.with.get("max_chunks")) |lim|
        @intCast(lim.integer)
    else
        null;
    const id_prefix: []const u8 = if (request.with.get("id_prefix")) |p|
        p.string
    else
        "chunk";
    const do_trim: bool = if (request.with.get("trim")) |tr| tr.bool else true;

    const raw_source: []const u8 = switch (try extractSourceText(arena, request)) {
        .ok => |s| s,
        .fail => |msg| return .{ .failure = msg },
    };

    const doc = try CodepointDoc.init(arena, raw_source);
    var raw_spans: std.ArrayList(Span) = .empty;

    switch (strategy) {
        .fixed => try splitFixedRange(arena, doc, 0, doc.len(), max_chars, overlap, do_trim, null, &raw_spans),
        .sentences => {
            var units: std.ArrayList(Span) = .empty;
            try collectSentenceUnits(arena, doc, 0, doc.len(), max_chars, overlap, do_trim, null, &units);
            try packUnits(arena, doc, units.items, max_chars, overlap, do_trim, &raw_spans);
        },
        .paragraphs => {
            var units: std.ArrayList(Span) = .empty;
            try collectParagraphUnits(arena, doc, 0, doc.len(), max_chars, overlap, do_trim, null, &units);
            try packUnits(arena, doc, units.items, max_chars, overlap, do_trim, &raw_spans);
        },
        .markdown => {
            try splitMarkdown(arena, doc, max_chars, overlap, do_trim, &raw_spans);
        },
    }

    if (raw_spans.items.len == 0 and !do_trim and doc.len() > 0) {
        try splitFixedRange(arena, doc, 0, doc.len(), max_chars, overlap, false, null, &raw_spans);
    }

    const total_emit = if (max_chunks) |lim| @min(lim, raw_spans.items.len) else raw_spans.items.len;
    const selected = raw_spans.items[0..total_emit];

    return switch (out_fmt) {
        .strings => {
            const arr = try arena.alloc([]const u8, selected.len);
            for (selected, arr) |sp, *dst| {
                dst.* = doc.slice(sp.start, sp.end);
            }
            return .{ .output = try std.json.Stringify.valueAlloc(arena, arr, .{}) };
        },
        .chunks => {
            const ChunkEntry = struct {
                id: []const u8,
                index: usize,
                start: usize,
                end: usize,
                heading: ?[]const u8 = null,
                text: []const u8,

                pub fn jsonStringify(e: @This(), jw: anytype) !void {
                    try jw.beginObject();
                    try jw.objectField("id");
                    try jw.write(e.id);
                    try jw.objectField("index");
                    try jw.write(e.index);
                    try jw.objectField("start");
                    try jw.write(e.start);
                    try jw.objectField("end");
                    try jw.write(e.end);
                    if (e.heading) |h| {
                        try jw.objectField("heading");
                        try jw.write(h);
                    }
                    try jw.objectField("text");
                    try jw.write(e.text);
                    try jw.endObject();
                }
            };

            const out = try arena.alloc(ChunkEntry, selected.len);
            for (selected, out, 0..) |sp, *dst, idx| {
                dst.* = .{
                    .id = try formatChunkId(arena, id_prefix, idx),
                    .index = idx,
                    .start = sp.start,
                    .end = sp.end,
                    .heading = sp.heading,
                    .text = doc.slice(sp.start, sp.end),
                };
            }
            return .{ .output = try std.json.Stringify.valueAlloc(arena, out, .{}) };
        },
    };
}

fn formatChunkId(arena: Allocator, prefix: []const u8, index: usize) Allocator.Error![]const u8 {
    const last = prefix[prefix.len - 1];
    if (last == '-' or last == '_' or last == ':') {
        return std.fmt.allocPrint(arena, "{s}{d}", .{ prefix, index });
    }
    return std.fmt.allocPrint(arena, "{s}-{d}", .{ prefix, index });
}

const SourceResult = union(enum) {
    ok: []const u8,
    fail: []const u8,
};

fn extractSourceText(arena: Allocator, request: Executor.Request) Allocator.Error!SourceResult {
    const raw: []const u8 = blk: {
        if (request.with.get("from")) |from_val| {
            break :blk findInput(request.inputs, from_val.string) orelse return .{
                .fail = try std.fmt.allocPrint(arena, "chunk: unknown upstream input \"{s}\"", .{from_val.string}),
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
        .fail = "chunk: source is not valid JSON for pointer extraction",
    };
    const pointed = (try resolvePointer(arena, root, ptr_val.string)) orelse return .{
        .fail = try std.fmt.allocPrint(arena, "chunk: pointer \"{s}\" not found", .{ptr_val.string}),
    };
    return switch (pointed) {
        .string => |s| .{ .ok = s },
        .integer => |n| .{ .ok = try std.fmt.allocPrint(arena, "{d}", .{n}) },
        .float => |f| .{ .ok = try std.fmt.allocPrint(arena, "{d}", .{f}) },
        .number_string => |s| .{ .ok = s },
        .bool => |b| .{ .ok = if (b) "true" else "false" },
        .null, .array, .object => .{
            .fail = try std.fmt.allocPrint(
                arena,
                "chunk: pointer \"{s}\" must resolve to a string or scalar",
                .{ptr_val.string},
            ),
        },
    };
}

fn splitFixedRange(
    arena: Allocator,
    doc: CodepointDoc,
    range_start: usize,
    range_end: usize,
    max_chars: usize,
    overlap: usize,
    do_trim: bool,
    heading: ?[]const u8,
    out: *std.ArrayList(Span),
) Allocator.Error!void {
    if (range_start >= range_end) return;
    const step = max_chars - overlap;
    var pos = range_start;
    while (pos < range_end) {
        const win_end = @min(pos + max_chars, range_end);
        const span = doc.maybeTrim(pos, win_end, do_trim);
        if (!do_trim or span.end > span.start) {
            try out.append(arena, .{
                .start = span.start,
                .end = span.end,
                .heading = heading,
            });
        }
        if (win_end == range_end) break;
        pos += step;
    }
}

/// Splits an oversized single unit (`> max_chars`) preferring word/whitespace
/// boundaries in the latter half of the window and falling back to exact
/// UTF-8 codepoint boundaries when no whitespace exists.
fn splitOversizedUnit(
    arena: Allocator,
    doc: CodepointDoc,
    range_start: usize,
    range_end: usize,
    max_chars: usize,
    overlap: usize,
    do_trim: bool,
    heading: ?[]const u8,
    out: *std.ArrayList(Span),
) Allocator.Error!void {
    var pos = range_start;
    while (pos < range_end) {
        if (range_end - pos <= max_chars) {
            const span = doc.maybeTrim(pos, range_end, do_trim);
            if (!do_trim or span.end > span.start) {
                try out.append(arena, .{ .start = span.start, .end = span.end, .heading = heading });
            }
            break;
        }

        const hard_end = pos + max_chars;
        const min_break = pos + @max(1, max_chars / 2);
        var win_end = hard_end;
        if (hard_end < range_end and !isUnicodeSpace(doc.cps[hard_end])) {
            var k = hard_end;
            while (k > min_break) : (k -= 1) {
                if (isUnicodeSpace(doc.cps[k - 1])) {
                    win_end = k;
                    break;
                }
            }
        }

        const span = doc.maybeTrim(pos, win_end, do_trim);
        if (!do_trim or span.end > span.start) {
            try out.append(arena, .{ .start = span.start, .end = span.end, .heading = heading });
        }
        if (win_end >= range_end) break;

        const next_raw = if (win_end > pos + overlap) win_end - overlap else pos + 1;
        var next_pos = @max(pos + 1, next_raw);
        // If we stepped back into mid-word due to overlap, snap forward to next word boundary when safe.
        if (overlap > 0 and next_pos < win_end and next_pos > range_start and !isUnicodeSpace(doc.cps[next_pos - 1])) {
            var snap = next_pos;
            while (snap < win_end and !isUnicodeSpace(doc.cps[snap])) : (snap += 1) {}
            while (snap < win_end and isUnicodeSpace(doc.cps[snap])) : (snap += 1) {}
            if (snap < win_end and snap > pos) {
                next_pos = snap;
            }
        }
        pos = next_pos;
    }
}

fn collectSentenceUnits(
    arena: Allocator,
    doc: CodepointDoc,
    range_start: usize,
    range_end: usize,
    max_chars: usize,
    overlap: usize,
    do_trim: bool,
    heading: ?[]const u8,
    out: *std.ArrayList(Span),
) Allocator.Error!void {
    var seg_start = range_start;
    var i = range_start;
    while (i < range_end) {
        // Blank line also terminates a sentence unit.
        if (doc.cps[i] == '\n') {
            var j = i + 1;
            while (j < range_end and isHorizontalSpace(doc.cps[j])) : (j += 1) {}
            if (j < range_end and doc.cps[j] == '\n') {
                while (j < range_end and (doc.cps[j] == '\n' or isHorizontalSpace(doc.cps[j]))) : (j += 1) {}
                try appendSentenceOrSplit(arena, doc, seg_start, i, max_chars, overlap, do_trim, heading, out);
                seg_start = j;
                i = j;
                continue;
            }
        }

        if (isSentencePunct(doc.cps[i])) {
            var after = i + 1;
            while (after < range_end and isSentencePunct(doc.cps[after])) : (after += 1) {}
            while (after < range_end and isClosingQuoteOrParen(doc.cps[after])) : (after += 1) {}
            if (after == range_end or isUnicodeSpace(doc.cps[after])) {
                try appendSentenceOrSplit(arena, doc, seg_start, after, max_chars, overlap, do_trim, heading, out);
                var next_start = after;
                if (do_trim) {
                    while (next_start < range_end and isUnicodeSpace(doc.cps[next_start])) : (next_start += 1) {}
                }
                seg_start = next_start;
                i = next_start;
                continue;
            }
        }
        i += 1;
    }
    if (seg_start < range_end) {
        try appendSentenceOrSplit(arena, doc, seg_start, range_end, max_chars, overlap, do_trim, heading, out);
    }
}

fn appendSentenceOrSplit(
    arena: Allocator,
    doc: CodepointDoc,
    start: usize,
    end: usize,
    max_chars: usize,
    overlap: usize,
    do_trim: bool,
    heading: ?[]const u8,
    out: *std.ArrayList(Span),
) Allocator.Error!void {
    const sp = doc.maybeTrim(start, end, do_trim);
    if (do_trim and sp.end <= sp.start) return;
    if (sp.end <= sp.start) return;
    if (sp.end - sp.start <= max_chars) {
        try out.append(arena, .{ .start = sp.start, .end = sp.end, .heading = heading });
    } else {
        try splitOversizedUnit(arena, doc, sp.start, sp.end, max_chars, overlap, do_trim, heading, out);
    }
}

fn collectParagraphUnits(
    arena: Allocator,
    doc: CodepointDoc,
    range_start: usize,
    range_end: usize,
    max_chars: usize,
    overlap: usize,
    do_trim: bool,
    heading: ?[]const u8,
    out: *std.ArrayList(Span),
) Allocator.Error!void {
    var seg_start = range_start;
    var i = range_start;
    while (i < range_end) {
        if (doc.cps[i] == '\n') {
            var j = i + 1;
            while (j < range_end and isHorizontalSpace(doc.cps[j])) : (j += 1) {}
            if (j < range_end and doc.cps[j] == '\n') {
                while (j < range_end and (doc.cps[j] == '\n' or isHorizontalSpace(doc.cps[j]))) : (j += 1) {}
                try appendParagraphOrSplit(arena, doc, seg_start, i, max_chars, overlap, do_trim, heading, out);
                seg_start = j;
                i = j;
                continue;
            }
        }
        i += 1;
    }
    if (seg_start < range_end) {
        try appendParagraphOrSplit(arena, doc, seg_start, range_end, max_chars, overlap, do_trim, heading, out);
    }
}

fn appendParagraphOrSplit(
    arena: Allocator,
    doc: CodepointDoc,
    start: usize,
    end: usize,
    max_chars: usize,
    overlap: usize,
    do_trim: bool,
    heading: ?[]const u8,
    out: *std.ArrayList(Span),
) Allocator.Error!void {
    const sp = doc.maybeTrim(start, end, do_trim);
    if (sp.end <= sp.start) return;
    if (sp.end - sp.start <= max_chars) {
        try out.append(arena, .{ .start = sp.start, .end = sp.end, .heading = heading });
    } else {
        // Oversized paragraph falls back to sentence packing, then safe windows.
        try collectSentenceUnits(arena, doc, sp.start, sp.end, max_chars, overlap, do_trim, heading, out);
    }
}

fn packUnits(
    arena: Allocator,
    doc: CodepointDoc,
    units: []const Span,
    max_chars: usize,
    overlap: usize,
    do_trim: bool,
    out: *std.ArrayList(Span),
) Allocator.Error!void {
    var i: usize = 0;
    while (i < units.len) {
        const chunk_start = units[i].start;
        var chunk_end = units[i].end;
        const heading = units[i].heading;
        var j = i + 1;
        while (j < units.len) {
            if (!sameOptionalStr(units[j].heading, heading)) break;
            if (units[j].end - chunk_start > max_chars) break;
            chunk_end = units[j].end;
            j += 1;
        }

        const sp = doc.maybeTrim(chunk_start, chunk_end, do_trim);
        if (!do_trim or sp.end > sp.start) {
            try out.append(arena, .{
                .start = sp.start,
                .end = sp.end,
                .heading = heading,
            });
        }

        if (j >= units.len) break;

        var next_i = j;
        if (overlap > 0 and sameOptionalStr(units[j].heading, heading)) {
            while (next_i > i + 1) {
                const candidate_start = units[next_i - 1].start;
                if (chunk_end - candidate_start > overlap) break;
                if (units[j].end - candidate_start > max_chars) break;
                next_i -= 1;
            }
        }
        i = next_i;
    }
}

const LineInfo = struct {
    start: usize,
    end: usize, // excludes trailing '\n'
    full_end: usize, // includes trailing '\n' if present
};

fn splitMarkdown(
    arena: Allocator,
    doc: CodepointDoc,
    max_chars: usize,
    overlap: usize,
    do_trim: bool,
    out: *std.ArrayList(Span),
) Allocator.Error!void {
    if (doc.len() == 0) return;

    var lines: std.ArrayList(LineInfo) = .empty;
    var pos: usize = 0;
    while (pos < doc.len()) {
        var eol = pos;
        while (eol < doc.len() and doc.cps[eol] != '\n') : (eol += 1) {}
        const full_end = if (eol < doc.len() and doc.cps[eol] == '\n') eol + 1 else eol;
        const clean_end = if (eol > pos and doc.cps[eol - 1] == '\r') eol - 1 else eol;
        try lines.append(arena, .{
            .start = pos,
            .end = clean_end,
            .full_end = full_end,
        });
        pos = full_end;
    }

    var heading_stack: [6]?[]const u8 = .{ null, null, null, null, null, null };
    var current_heading: ?[]const u8 = null;

    var units: std.ArrayList(Span) = .empty;
    var prose_start: ?usize = null;
    var prose_end: usize = 0;

    var line_idx: usize = 0;
    while (line_idx < lines.items.len) {
        const line = lines.items[line_idx];

        // 1. Check for fenced code block opening (` ``` ` or `~~~`).
        if (parseFenceOpen(doc, line.start, line.end)) |fence| {
            if (prose_start) |ps| {
                try collectParagraphUnits(arena, doc, ps, prose_end, max_chars, overlap, do_trim, current_heading, &units);
                prose_start = null;
            }
            const fence_start = line.start;
            var fence_end = line.full_end;
            line_idx += 1;
            while (line_idx < lines.items.len) {
                const fl = lines.items[line_idx];
                fence_end = fl.full_end;
                line_idx += 1;
                if (isFenceClose(doc, fl.start, fl.end, fence.ch, fence.count)) break;
            }
            const trimmed = doc.maybeTrim(fence_start, fence_end, do_trim);
            if (trimmed.end > trimmed.start) {
                if (trimmed.end - trimmed.start <= max_chars) {
                    try units.append(arena, .{
                        .start = trimmed.start,
                        .end = trimmed.end,
                        .heading = current_heading,
                    });
                } else {
                    try splitOversizedUnit(arena, doc, trimmed.start, trimmed.end, max_chars, overlap, do_trim, current_heading, &units);
                }
            }
            continue;
        }

        // 2. Check for ATX heading (`#` .. `######`).
        if (parseAtxHeading(doc, line.start, line.end)) |hdr| {
            if (prose_start) |ps| {
                try collectParagraphUnits(arena, doc, ps, prose_end, max_chars, overlap, do_trim, current_heading, &units);
                prose_start = null;
            }
            heading_stack[hdr.level - 1] = hdr.title;
            for (hdr.level..6) |clear_idx| heading_stack[clear_idx] = null;
            current_heading = try buildHeadingPath(arena, heading_stack);

            // Start the new section's prose block at the heading line itself so
            // the heading line stays attached to its opening paragraph when possible.
            prose_start = line.start;
            prose_end = line.full_end;
            line_idx += 1;
            continue;
        }

        // 3. Regular line: accumulate into current prose region.
        if (prose_start == null) prose_start = line.start;
        prose_end = line.full_end;
        line_idx += 1;
    }

    if (prose_start) |ps| {
        try collectParagraphUnits(arena, doc, ps, prose_end, max_chars, overlap, do_trim, current_heading, &units);
    }

    try packUnits(arena, doc, units.items, max_chars, overlap, do_trim, out);
}

const FenceSpec = struct {
    ch: u21,
    count: usize,
};

fn parseFenceOpen(doc: CodepointDoc, start: usize, end: usize) ?FenceSpec {
    var i = start;
    var spaces: usize = 0;
    while (i < end and doc.cps[i] == ' ' and spaces < 3) : ({
        i += 1;
        spaces += 1;
    }) {}
    if (i >= end) return null;
    const ch = doc.cps[i];
    if (ch != '`' and ch != '~') return null;
    var count: usize = 0;
    while (i < end and doc.cps[i] == ch) : ({
        i += 1;
        count += 1;
    }) {}
    if (count < 3) return null;
    if (ch == '`') {
        // Backtick info strings cannot contain backticks per CommonMark.
        while (i < end) : (i += 1) {
            if (doc.cps[i] == '`') return null;
        }
    }
    return .{ .ch = ch, .count = count };
}

fn isFenceClose(doc: CodepointDoc, start: usize, end: usize, ch: u21, min_count: usize) bool {
    var i = start;
    var spaces: usize = 0;
    while (i < end and doc.cps[i] == ' ' and spaces < 3) : ({
        i += 1;
        spaces += 1;
    }) {}
    var count: usize = 0;
    while (i < end and doc.cps[i] == ch) : ({
        i += 1;
        count += 1;
    }) {}
    if (count < min_count) return false;
    while (i < end) : (i += 1) {
        if (!isHorizontalSpace(doc.cps[i])) return false;
    }
    return true;
}

const HeadingMatch = struct {
    level: usize,
    title: []const u8,
};

fn parseAtxHeading(doc: CodepointDoc, start: usize, end: usize) ?HeadingMatch {
    var i = start;
    var spaces: usize = 0;
    while (i < end and doc.cps[i] == ' ' and spaces < 3) : ({
        i += 1;
        spaces += 1;
    }) {}
    var hashes: usize = 0;
    while (i < end and doc.cps[i] == '#') : ({
        i += 1;
        hashes += 1;
    }) {}
    if (hashes == 0 or hashes > 6) return null;
    if (i < end and !isHorizontalSpace(doc.cps[i])) return null;

    while (i < end and isHorizontalSpace(doc.cps[i])) : (i += 1) {}
    var title_end = end;
    while (title_end > i and isHorizontalSpace(doc.cps[title_end - 1])) : (title_end -= 1) {}
    // Strip optional closing ` ###` sequence when preceded by space.
    var hash_tail = title_end;
    while (hash_tail > i and doc.cps[hash_tail - 1] == '#') : (hash_tail -= 1) {}
    if (hash_tail < title_end and (hash_tail == i or isHorizontalSpace(doc.cps[hash_tail - 1]))) {
        title_end = hash_tail;
        while (title_end > i and isHorizontalSpace(doc.cps[title_end - 1])) : (title_end -= 1) {}
    }

    return .{
        .level = hashes,
        .title = doc.slice(i, title_end),
    };
}

fn buildHeadingPath(arena: Allocator, stack: [6]?[]const u8) Allocator.Error!?[]const u8 {
    var buf: std.ArrayList(u8) = .empty;
    var count: usize = 0;
    for (stack) |maybe_title| {
        const title = maybe_title orelse continue;
        if (title.len == 0) continue;
        if (count > 0) try buf.appendSlice(arena, " > ");
        try buf.appendSlice(arena, title);
        count += 1;
    }
    if (count == 0) return null;
    return buf.items;
}

fn sameOptionalStr(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?, b.?);
}

fn isHorizontalSpace(cp: u21) bool {
    return cp == ' ' or cp == '\t' or cp == '\r';
}

fn isUnicodeSpace(cp: u21) bool {
    return switch (cp) {
        ' ', '\t', '\n', '\r', 0x0B, 0x0C, 0x00A0, 0x2000...0x200A, 0x2028, 0x2029, 0x202F, 0x205F, 0x3000 => true,
        else => false,
    };
}

fn isSentencePunct(cp: u21) bool {
    return switch (cp) {
        '.', '!', '?', 0x3002, 0xFF01, 0xFF1F, 0x2026 => true,
        else => false,
    };
}

fn isClosingQuoteOrParen(cp: u21) bool {
    return switch (cp) {
        '"', '\'', ')', ']', '}', 0x201D, 0x2019, 0x00BB, 0x300D, 0x300F => true,
        else => false,
    };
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

test "chunk validates config and upstream references strictly" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Unknown option
    {
        const cfg = try parseJsonMap(a, "{\"text\":\"hi\",\"bogus\":1}");
        const err = (try validateConfig(a, cfg)).?;
        try testing.expect(std.mem.indexOf(u8, err, "unknown option \"bogus\"") != null);
    }
    // Missing or both text & from
    {
        const empty = try parseJsonMap(a, "{\"max_chars\":10}");
        try testing.expect((try validateConfig(a, empty)) != null);
        const both = try parseJsonMap(a, "{\"text\":\"hi\",\"from\":\"doc\"}");
        try testing.expect((try validateConfig(a, both)) != null);
    }
    // overlap >= max_chars
    {
        const bad_ov = try parseJsonMap(a, "{\"text\":\"hi\",\"max_chars\":10,\"overlap\":10}");
        const err = (try validateConfig(a, bad_ov)).?;
        try testing.expect(std.mem.indexOf(u8, err, "\"overlap\" must be less than \"max_chars\"") != null);
    }
    // Bad pointer, strategy, max_chunks, output_format
    {
        try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"from\":\"d\",\"pointer\":\"bad\"}"))) != null);
        try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"text\":\"x\",\"strategy\":\"tokens\"}"))) != null);
        try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"text\":\"x\",\"max_chunks\":0}"))) != null);
        try testing.expect((try validateConfig(a, try parseJsonMap(a, "{\"text\":\"x\",\"output_format\":\"xml\"}"))) != null);
    }
    // Reference checks for `from` and templated `text`
    {
        const from_cfg = try parseJsonMap(a, "{\"from\":\"doc_node\"}");
        try testing.expectEqual(@as(?[]const u8, null), try validateConfig(a, from_cfg));
        const ref_err = (try validateConfigReferences(a, from_cfg, .{ .inputs = &.{}, .depends_on = &.{"other"} })).?;
        try testing.expect(std.mem.indexOf(u8, ref_err, "must be listed in depends_on") != null);
        try testing.expectEqual(
            @as(?[]const u8, null),
            try validateConfigReferences(a, from_cfg, .{ .inputs = &.{}, .depends_on = &.{"doc_node"} }),
        );

        const tpl_cfg = try parseJsonMap(a, "{\"text\":\"{{missing_var}}\"}");
        try testing.expect((try validateConfigReferences(a, tpl_cfg, .{ .inputs = &.{}, .depends_on = &.{} })) != null);
    }
}

test "chunk fixed strategy respects multi-byte UTF-8 boundaries, overlap, and max_chunks" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 7 multi-byte codepoints: 🦀 (4B), 日 (3B), 本 (3B), 語 (3B), é (2B), 🚀 (4B), Ω (2B)
    const cfg = try parseJsonMap(a,
        \\{
        \\  "text": "🦀日本語é🚀Ω",
        \\  "strategy": "fixed",
        \\  "max_chars": 3,
        \\  "overlap": 1,
        \\  "id_prefix": "u"
        \\}
    );
    try testing.expectEqual(@as(?[]const u8, null), try validateConfig(a, cfg));
    const outcome = try eval(a, .{ .node_id = "c", .with = cfg, .inputs = &.{} });
    try testing.expectEqual(@as(?[]const u8, null), outcome.failure);

    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, outcome.output, .{});
    const items = parsed.array.items;
    try testing.expectEqual(@as(usize, 3), items.len);

    // Windows of 3 with step 2 over 7 codepoints: [0..3], [2..5], [4..7]
    try testing.expectEqualStrings("u-0", items[0].object.get("id").?.string);
    try testing.expectEqual(@as(i64, 0), items[0].object.get("start").?.integer);
    try testing.expectEqual(@as(i64, 3), items[0].object.get("end").?.integer);
    try testing.expectEqualStrings("🦀日本", items[0].object.get("text").?.string);
    try testing.expect(items[0].object.get("heading") == null);

    try testing.expectEqualStrings("u-1", items[1].object.get("id").?.string);
    try testing.expectEqual(@as(i64, 2), items[1].object.get("start").?.integer);
    try testing.expectEqual(@as(i64, 5), items[1].object.get("end").?.integer);
    try testing.expectEqualStrings("本語é", items[1].object.get("text").?.string);

    try testing.expectEqualStrings("u-2", items[2].object.get("id").?.string);
    try testing.expectEqual(@as(i64, 4), items[2].object.get("start").?.integer);
    try testing.expectEqual(@as(i64, 7), items[2].object.get("end").?.integer);
    try testing.expectEqualStrings("é🚀Ω", items[2].object.get("text").?.string);

    // max_chunks + output_format: "strings"
    const capped_cfg = try parseJsonMap(a,
        \\{
        \\  "text": "🦀日本語é🚀Ω",
        \\  "strategy": "fixed",
        \\  "max_chars": 3,
        \\  "overlap": 1,
        \\  "max_chunks": 2,
        \\  "output_format": "strings"
        \\}
    );
    const capped_out = try eval(a, .{ .node_id = "c2", .with = capped_cfg, .inputs = &.{} });
    const str_arr = try std.json.parseFromSliceLeaky(std.json.Value, a, capped_out.output, .{});
    try testing.expectEqual(@as(usize, 2), str_arr.array.items.len);
    try testing.expectEqualStrings("🦀日本", str_arr.array.items[0].string);
    try testing.expectEqualStrings("本語é", str_arr.array.items[1].string);
}

test "chunk sentences and paragraphs pack boundaries and split oversized units" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const sent_cfg = try parseJsonMap(a,
        \\{
        \\  "text": "Alpha runs fast. Beta checks schemas! Gamma caps token spend? Delta ships WASM.",
        \\  "strategy": "sentences",
        \\  "max_chars": 45,
        \\  "overlap": 25,
        \\  "output_format": "strings"
        \\}
    );
    const sent_res = try eval(a, .{ .node_id = "s", .with = sent_cfg, .inputs = &.{} });
    try testing.expectEqual(@as(?[]const u8, null), sent_res.failure);
    const sent_arr = try std.json.parseFromSliceLeaky(std.json.Value, a, sent_res.output, .{});
    try testing.expectEqual(@as(usize, 3), sent_arr.array.items.len);
    try testing.expectEqualStrings("Alpha runs fast. Beta checks schemas!", sent_arr.array.items[0].string);
    // Second chunk overlaps "Beta checks schemas!" (20 chars <= 25 overlap) with "Gamma caps token spend?"
    try testing.expect(std.mem.startsWith(u8, sent_arr.array.items[1].string, "Beta checks schemas!"));
    try testing.expect(std.mem.endsWith(u8, sent_arr.array.items[1].string, "Gamma caps token spend?"));
    try testing.expect(std.mem.endsWith(u8, sent_arr.array.items[2].string, "Delta ships WASM."));

    // Paragraphs + pointer extraction from upstream JSON
    const para_cfg = try parseJsonMap(a,
        \\{
        \\  "from": "upstream",
        \\  "pointer": "/doc/body",
        \\  "strategy": "paragraphs",
        \\  "max_chars": 35,
        \\  "output_format": "strings"
        \\}
    );
    const upstream_json = "{\"doc\":{\"body\":\"First short para.\\n\\nSecond short.\\n\\nThird paragraph is significantly longer than thirty-five characters so it splits safely.\"}}";
    const para_res = try eval(a, .{
        .node_id = "p",
        .with = para_cfg,
        .inputs = &.{.{ .node = "upstream", .output = upstream_json }},
    });
    try testing.expectEqual(@as(?[]const u8, null), para_res.failure);
    const para_arr = try std.json.parseFromSliceLeaky(std.json.Value, a, para_res.output, .{});
    try testing.expect(para_arr.array.items.len >= 3);
    try testing.expectEqualStrings("First short para.\n\nSecond short.", para_arr.array.items[0].string);
    for (para_arr.array.items) |entry| {
        try testing.expect(entry.string.len <= 35);
    }
}

test "chunk markdown tracks hierarchical headings and preserves fenced code blocks" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const md_doc =
        \\# Dagobert Guide
        \\Deterministic DAG engine in Zig.
        \\
        \\## Scheduler
        \\Single owner task tracks state.
        \\
        \\```python
        \\# comment inside code fence is NOT a heading
        \\def run():
        \\    return True
        \\```
        \\
        \\## Budgets
        \\Halts new dispatches when tokens exceed limits.
    ;

    var with: std.json.ObjectMap = .empty;
    try with.put(a, "from", .{ .string = "readme" });
    try with.put(a, "strategy", .{ .string = "markdown" });
    try with.put(a, "max_chars", .{ .integer = 140 });

    const outcome = try eval(a, .{
        .node_id = "md",
        .with = with,
        .inputs = &.{.{ .node = "readme", .output = md_doc }},
    });
    try testing.expectEqual(@as(?[]const u8, null), outcome.failure);

    const chunks = (try std.json.parseFromSliceLeaky(std.json.Value, a, outcome.output, .{})).array.items;
    try testing.expectEqual(@as(usize, 3), chunks.len);

    try testing.expectEqualStrings("Dagobert Guide", chunks[0].object.get("heading").?.string);
    try testing.expect(std.mem.indexOf(u8, chunks[0].object.get("text").?.string, "Deterministic DAG engine") != null);

    try testing.expectEqualStrings("Dagobert Guide > Scheduler", chunks[1].object.get("heading").?.string);
    try testing.expect(std.mem.indexOf(u8, chunks[1].object.get("text").?.string, "```python") != null);
    try testing.expect(std.mem.indexOf(u8, chunks[1].object.get("text").?.string, "# comment inside code fence") != null);

    try testing.expectEqualStrings("Dagobert Guide > Budgets", chunks[2].object.get("heading").?.string);
    try testing.expect(std.mem.indexOf(u8, chunks[2].object.get("text").?.string, "Halts new dispatches") != null);
}
