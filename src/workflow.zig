//! The declarative workflow format.

const std = @import("std");
const yaml = @import("yaml.zig");
const Allocator = std.mem.Allocator;

/// A named set of nodes forming a DAG.
pub const Workflow = struct {
    name: []const u8,
    nodes: []const Node,
};

/// One unit of work. `type` selects the executor, which interprets `with`.
pub const Node = struct {
    id: []const u8,
    type: []const u8,
    depends_on: []const []const u8 = &.{},
    with: std.json.ObjectMap = .empty,
};

pub const Error = error{ InvalidWorkflow, OutOfMemory };

/// Decodes a single YAML workflow. Unknown fields are errors so that typos
/// such as "depend_on" cannot silently change the graph. Everything is
/// allocated in `arena`; on `error.InvalidWorkflow`, `diag` explains why.
pub fn parse(arena: Allocator, source: []const u8, diag: *[]const u8) Error!Workflow {
    const decoder: Decoder = .{ .arena = arena, .diag = diag };
    const root = yaml.parse(arena, source, diag) catch |err| switch (err) {
        error.InvalidYaml => return error.InvalidWorkflow,
        error.OutOfMemory => |e| return e,
    } orelse return decoder.fail("workflow is empty", .{});

    var workflow: Workflow = .{ .name = "", .nodes = &.{} };
    for (try decoder.mapping(root, "workflow")) |entry| {
        switch (std.meta.stringToEnum(std.meta.FieldEnum(Workflow), entry.key) orelse
            return decoder.unknownField(entry, "workflow")) {
            .name => workflow.name = try decoder.string(entry.node, "name"),
            .nodes => {
                const items = try decoder.sequence(entry.node, "nodes");
                const nodes = try arena.alloc(Node, items.len);
                for (items, nodes) |item, *node| node.* = try decoder.node(item);
                workflow.nodes = nodes;
            },
        }
    }
    if (workflow.name.len == 0) return decoder.fail("workflow has no name", .{});
    if (workflow.nodes.len == 0) return decoder.fail("workflow has no nodes", .{});
    return workflow;
}

/// Decodes YAML nodes into workflow types. A null value counts as absent.
const Decoder = struct {
    arena: Allocator,
    diag: *[]const u8,

    fn fail(d: Decoder, comptime fmt: []const u8, args: anytype) Error {
        d.diag.* = try std.fmt.allocPrint(d.arena, fmt, args);
        return error.InvalidWorkflow;
    }

    fn unknownField(d: Decoder, entry: yaml.Node.Entry, parent: []const u8) Error {
        return d.fail("line {d}: unknown field \"{s}\" in {s}", .{ entry.line, entry.key, parent });
    }

    fn node(d: Decoder, source: *const yaml.Node) Error!Node {
        var result: Node = .{ .id = "", .type = "" };
        for (try d.mapping(source, "node")) |entry| {
            switch (std.meta.stringToEnum(std.meta.FieldEnum(Node), entry.key) orelse
                return d.unknownField(entry, "node")) {
                .id => result.id = try d.string(entry.node, "id"),
                .type => result.type = try d.string(entry.node, "type"),
                .depends_on => {
                    const items = try d.sequence(entry.node, "depends_on");
                    const ids = try d.arena.alloc([]const u8, items.len);
                    for (items, ids) |item, *id| id.* = try d.string(item, "depends_on");
                    result.depends_on = ids;
                },
                .with => {
                    _ = try d.mapping(entry.node, "with");
                    if (entry.node.value == .object) result.with = entry.node.value.object;
                },
            }
        }
        return result;
    }

    fn mapping(d: Decoder, source: *const yaml.Node, what: []const u8) Error![]const yaml.Node.Entry {
        if (source.value == .null) return &.{};
        if (source.data != .mapping) return d.fail("line {d}: {s} must be a mapping", .{ source.line, what });
        return source.data.mapping;
    }

    fn sequence(d: Decoder, source: *const yaml.Node, what: []const u8) Error![]const *const yaml.Node {
        if (source.value == .null) return &.{};
        if (source.data != .sequence) return d.fail("line {d}: {s} must be a list", .{ source.line, what });
        return source.data.sequence;
    }

    /// Accepts any scalar as written, so that `id: 007` stays "007".
    fn string(d: Decoder, source: *const yaml.Node, what: []const u8) Error![]const u8 {
        if (source.value == .null) return "";
        if (source.data != .scalar) return d.fail("line {d}: {s} must be a string", .{ source.line, what });
        return source.data.scalar;
    }
};

const testing = std.testing;

test "parses a workflow" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var diag: []const u8 = "";
    const workflow = try parse(arena.allocator(),
        \\name: demo
        \\nodes:
        \\  - {id: a, type: shell, with: {command: 'true'}}
        \\  - {id: 007, type: shell, depends_on: [a], with: }
    , &diag);
    try testing.expectEqualStrings("demo", workflow.name);
    try testing.expectEqual(2, workflow.nodes.len);
    try testing.expectEqualStrings("true", workflow.nodes[0].with.get("command").?.string);
    try testing.expectEqualStrings("007", workflow.nodes[1].id);
    try testing.expectEqualStrings("a", workflow.nodes[1].depends_on[0]);
    try testing.expectEqual(0, workflow.nodes[1].with.count());
}

test "rejects invalid workflows" {
    const cases = [_]struct { source: []const u8, want: []const u8 }{
        .{ .source = "", .want = "empty" },
        .{ .source = "# only a comment\n", .want = "empty" },
        .{ .source = "nodes: [{id: a, type: shell}]", .want = "no name" },
        .{ .source = "name: x", .want = "no nodes" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell, depend_on: [b]}]", .want = "line 2: unknown field \"depend_on\"" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell}]\nextra: 1", .want = "unknown field \"extra\"" },
        .{ .source = "name: x\nnodes: [{id: a, type: shell}]\n---\nname: y", .want = "exactly one" },
        .{ .source = "name: x\nnodes: {id: a}", .want = "nodes must be a list" },
        .{ .source = "name: x\nnodes: [{id: a, depends_on: b}]", .want = "depends_on must be a list" },
        .{ .source = "name: x\nnodes: [{id: a, with: [b]}]", .want = "with must be a mapping" },
        .{ .source = "name: [x]", .want = "name must be a string" },
    };
    for (cases) |case| {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var diag: []const u8 = "";
        try testing.expectError(error.InvalidWorkflow, parse(arena.allocator(), case.source, &diag));
        if (std.mem.indexOf(u8, diag, case.want) == null) {
            std.debug.print("got \"{s}\", want it to contain \"{s}\"\n", .{ diag, case.want });
            return error.WrongDiagnostic;
        }
    }
}
