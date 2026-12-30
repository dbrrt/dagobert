//! Parses one YAML document into a tree, using libyaml's event parser.

const std = @import("std");
const c = @import("libyaml");
const Allocator = std.mem.Allocator;
const Value = std.json.Value;

/// Bounds recursion here and in anything that walks the tree.
const max_depth = 100;

pub const Node = struct {
    /// 1-based source line.
    line: usize,
    data: Data,
    /// The node as plain data, with untagged scalars resolved to null, bool,
    /// integer, float or string.
    value: Value,

    pub const Data = union(enum) {
        /// The scalar's text as written, before type resolution.
        scalar: []const u8,
        sequence: []const *const Node,
        mapping: []const Entry,
    };

    pub const Entry = struct { key: []const u8, line: usize, node: *const Node };
};

pub const Error = error{ InvalidYaml, OutOfMemory };

/// Returns null if `source` holds no document. Everything is allocated in
/// `arena`; on `error.InvalidYaml`, `diag` explains the problem.
pub fn parse(arena: Allocator, source: []const u8, diag: *[]const u8) Error!?*const Node {
    var parser: Parser = .{ .arena = arena, .diag = diag };
    if (c.yaml_parser_initialize(&parser.raw) == 0) return error.OutOfMemory;
    defer c.yaml_parser_delete(&parser.raw);
    c.yaml_parser_set_input_string(&parser.raw, source.ptr, source.len);

    var start = try parser.next(); // Stream start.
    c.yaml_event_delete(&start);

    var first = try parser.next();
    defer c.yaml_event_delete(&first);
    if (first.type == c.YAML_STREAM_END_EVENT) return null;

    const root = try parser.node(0);
    var document_end = try parser.next();
    c.yaml_event_delete(&document_end);

    var last = try parser.next();
    defer c.yaml_event_delete(&last);
    if (last.type != c.YAML_STREAM_END_EVENT)
        return parser.fail(lineOf(&last), "expected exactly one YAML document", .{});
    return root;
}

const Parser = struct {
    arena: Allocator,
    diag: *[]const u8,
    raw: c.yaml_parser_t = undefined,
    /// Filled once a node is complete, so an alias can never form a loop.
    anchors: std.StringHashMapUnmanaged(*const Node) = .empty,

    fn fail(p: *Parser, line: usize, comptime fmt: []const u8, args: anytype) Error {
        p.diag.* = try std.fmt.allocPrint(p.arena, "line {d}: " ++ fmt, .{line} ++ args);
        return error.InvalidYaml;
    }

    fn next(p: *Parser) Error!c.yaml_event_t {
        var event: c.yaml_event_t = undefined;
        if (c.yaml_parser_parse(&p.raw, &event) != 0) return event;
        if (p.raw.@"error" == c.YAML_MEMORY_ERROR) return error.OutOfMemory;
        const problem = if (p.raw.problem) |text| std.mem.span(text) else "invalid YAML";
        return p.fail(p.raw.problem_mark.line + 1, "{s}", .{problem});
    }

    fn node(p: *Parser, depth: usize) Error!*const Node {
        var event = try p.next();
        defer c.yaml_event_delete(&event);
        return p.nodeFrom(&event, depth);
    }

    fn nodeFrom(p: *Parser, event: *const c.yaml_event_t, depth: usize) Error!*const Node {
        const line = lineOf(event);
        if (depth > max_depth) return p.fail(line, "nested more than {d} levels deep", .{max_depth});

        if (event.type == c.YAML_ALIAS_EVENT) {
            const name = std.mem.span(event.data.alias.anchor);
            return p.anchors.get(name) orelse p.fail(line, "unknown anchor \"{s}\"", .{name});
        }

        const result = try p.arena.create(Node);
        const anchor = switch (event.type) {
            c.YAML_SCALAR_EVENT => anchor: {
                const scalar = event.data.scalar;
                const text = try p.arena.dupe(u8, scalar.value[0..scalar.length]);
                if (!std.unicode.utf8ValidateSlice(text)) return p.fail(line, "invalid UTF-8", .{});
                const plain = scalar.style == c.YAML_PLAIN_SCALAR_STYLE and scalar.tag == null;
                result.* = .{
                    .line = line,
                    .data = .{ .scalar = text },
                    .value = if (plain) resolve(text) else .{ .string = text },
                };
                break :anchor scalar.anchor;
            },
            c.YAML_SEQUENCE_START_EVENT => anchor: {
                result.* = try p.sequence(line, depth);
                break :anchor event.data.sequence_start.anchor;
            },
            c.YAML_MAPPING_START_EVENT => anchor: {
                result.* = try p.mapping(line, depth);
                break :anchor event.data.mapping_start.anchor;
            },
            else => return p.fail(line, "unexpected YAML content", .{}),
        };
        if (anchor) |name| try p.anchors.put(p.arena, try p.arena.dupe(u8, std.mem.span(name)), result);
        return result;
    }

    fn sequence(p: *Parser, line: usize, depth: usize) Error!Node {
        var items: std.ArrayList(*const Node) = .empty;
        var values: std.json.Array = .init(p.arena);
        while (true) {
            var event = try p.next();
            defer c.yaml_event_delete(&event);
            if (event.type == c.YAML_SEQUENCE_END_EVENT) break;
            const item = try p.nodeFrom(&event, depth + 1);
            try items.append(p.arena, item);
            try values.append(item.value);
        }
        return .{ .line = line, .data = .{ .sequence = items.items }, .value = .{ .array = values } };
    }

    fn mapping(p: *Parser, line: usize, depth: usize) Error!Node {
        var entries: std.StringArrayHashMapUnmanaged(Node.Entry) = .empty;
        var merged: ?*const Node = null;
        while (true) {
            var event = try p.next();
            defer c.yaml_event_delete(&event);
            if (event.type == c.YAML_MAPPING_END_EVENT) break;
            const key_node = try p.nodeFrom(&event, depth + 1);
            const key = switch (key_node.data) {
                .scalar => |text| text,
                else => return p.fail(key_node.line, "mapping keys must be scalars", .{}),
            };
            const child = try p.node(depth + 1);
            const is_merge = event.type == c.YAML_SCALAR_EVENT and
                event.data.scalar.style == c.YAML_PLAIN_SCALAR_STYLE and std.mem.eql(u8, key, "<<");
            if (is_merge) {
                if (merged != null) return p.fail(key_node.line, "duplicate key \"<<\"", .{});
                merged = child;
                continue;
            }
            const slot = try entries.getOrPut(p.arena, key);
            if (slot.found_existing) return p.fail(key_node.line, "duplicate key \"{s}\"", .{key});
            slot.value_ptr.* = .{ .key = key, .line = key_node.line, .node = child };
        }

        // Explicit keys win over merged ones, and earlier merges over later ones.
        if (merged) |source| switch (source.data) {
            .mapping => try p.merge(&entries, source),
            .sequence => |sources| for (sources) |item| try p.merge(&entries, item),
            .scalar => return p.fail(source.line, "\"<<\" needs a mapping", .{}),
        };

        var object: std.json.ObjectMap = .empty;
        for (entries.values()) |entry| try object.put(p.arena, entry.key, entry.node.value);
        return .{ .line = line, .data = .{ .mapping = entries.values() }, .value = .{ .object = object } };
    }

    fn merge(p: *Parser, into: *std.StringArrayHashMapUnmanaged(Node.Entry), source: *const Node) Error!void {
        if (source.data != .mapping) return p.fail(source.line, "\"<<\" needs a mapping", .{});
        for (source.data.mapping) |entry| {
            const slot = try into.getOrPut(p.arena, entry.key);
            if (!slot.found_existing) slot.value_ptr.* = entry;
        }
    }
};

fn lineOf(event: *const c.yaml_event_t) usize {
    return event.start_mark.line + 1;
}

/// Resolves a plain scalar following YAML 1.2's core schema.
fn resolve(text: []const u8) Value {
    const eql = std.mem.eql;
    for ([_][]const u8{ "", "~", "null", "Null", "NULL" }) |s| if (eql(u8, text, s)) return .null;
    for ([_][]const u8{ "true", "True", "TRUE" }) |s| if (eql(u8, text, s)) return .{ .bool = true };
    for ([_][]const u8{ "false", "False", "FALSE" }) |s| if (eql(u8, text, s)) return .{ .bool = false };

    if (std.mem.startsWith(u8, text, "0x") or std.mem.startsWith(u8, text, "0o")) {
        const base: u8 = if (text[1] == 'x') 16 else 8;
        if (std.mem.indexOfAny(u8, text[2..], "_+-") == null) {
            if (std.fmt.parseInt(i64, text[2..], base)) |n| return .{ .integer = n } else |_| {}
        }
        return .{ .string = text };
    }
    // Zig's number parsers also accept "1_000", "inf" and hexadecimal floats.
    if (std.mem.indexOfNone(u8, text, "0123456789+-.eE") != null) return .{ .string = text };
    if (std.mem.indexOfAny(u8, text, "0123456789") == null) return .{ .string = text };
    if (std.fmt.parseInt(i64, text, 10)) |n| return .{ .integer = n } else |_| {}
    if (std.fmt.parseFloat(f64, text)) |n| return .{ .float = n } else |_| {}
    return .{ .string = text };
}

const testing = std.testing;

fn expectJson(source: []const u8, want: []const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var diag: []const u8 = "";
    const root = parse(arena.allocator(), source, &diag) catch |err| {
        std.debug.print("{s}\n", .{diag});
        return err;
    };
    try testing.expectEqualStrings(want, try std.json.Stringify.valueAlloc(arena.allocator(), root.?.value, .{}));
}

test "resolves scalars" {
    try expectJson(
        "[null, ~, true, no, 12, -3, 0x1F, 0o17, 1.5, 1_000, 1.2.3, inf, e, '12', !!str 12, a b]",
        \\[null,null,true,"no",12,-3,31,15,1.5,"1_000","1.2.3","inf","e","12","12","a b"]
        ,
    );
}

test "expands anchors, aliases and merge keys" {
    try expectJson("a: &x {k: 1, l: 2}\nb: *x\nc: {<<: *x, k: 3}\nd: {'<<': 1}",
        \\{"a":{"k":1,"l":2},"b":{"k":1,"l":2},"c":{"k":3,"l":2},"d":{"<<":1}}
    );
}

test "rejects invalid documents" {
    const cases = [_]struct { source: []const u8, want: []const u8 }{
        .{ .source = "a: [", .want = "did not find expected node content" },
        .{ .source = "a: 1\na: 2", .want = "line 2: duplicate key \"a\"" },
        .{ .source = "a: 1\n---\nb: 2", .want = "exactly one" },
        .{ .source = "a: *x", .want = "unknown anchor" },
        .{ .source = "a: &x [*x]", .want = "unknown anchor" },
        .{ .source = "[1]: 2", .want = "keys must be scalars" },
        .{ .source = "a: {<<: 1}", .want = "needs a mapping" },
        .{ .source = "[" ** 200 ++ "]" ** 200, .want = "nested more than" },
    };
    for (cases) |case| {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var diag: []const u8 = "";
        try testing.expectError(error.InvalidYaml, parse(arena.allocator(), case.source, &diag));
        if (std.mem.indexOf(u8, diag, case.want) == null) {
            std.debug.print("got \"{s}\", want it to contain \"{s}\"\n", .{ diag, case.want });
            return error.WrongDiagnostic;
        }
    }
}
