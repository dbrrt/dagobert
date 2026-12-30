//! A validated directed acyclic graph. It knows nothing about workflows,
//! executors or I/O.

const std = @import("std");
const Allocator = std.mem.Allocator;

/// A vertex and the IDs it depends on.
pub const Node = struct {
    id: []const u8,
    depends_on: []const []const u8 = &.{},
};

/// Nodes are referred to by their index in the slice given to `init`.
pub const Graph = struct {
    /// A deterministic topological order.
    order: []const usize,
    /// The direct upstream nodes of each node, in declaration order.
    dependencies: []const []const usize,
    /// The direct downstream nodes of each node.
    dependents: []const []const usize,

    /// Rejects empty or duplicate IDs, unknown or repeated dependencies, and
    /// cycles, and explains the problem in `diag`. Nothing is freed on
    /// failure, so `arena` must be an arena.
    pub fn init(
        arena: Allocator,
        nodes: []const Node,
        diag: *[]const u8,
    ) error{ InvalidGraph, OutOfMemory }!Graph {
        var index_of: std.StringHashMapUnmanaged(usize) = .empty;
        for (nodes, 0..) |node, i| {
            if (node.id.len == 0) return fail(arena, diag, "node with empty id", .{});
            const entry = try index_of.getOrPut(arena, node.id);
            if (entry.found_existing) return fail(arena, diag, "duplicate node \"{s}\"", .{node.id});
            entry.value_ptr.* = i;
        }

        const dependencies = try arena.alloc([]const usize, nodes.len);
        const dependents = try arena.alloc(std.ArrayList(usize), nodes.len);
        @memset(dependents, .empty);
        for (nodes, 0..) |node, i| {
            const deps = try arena.alloc(usize, node.depends_on.len);
            for (node.depends_on, 0..) |dep_id, n| {
                const dep = index_of.get(dep_id) orelse
                    return fail(arena, diag, "node \"{s}\" depends on unknown node \"{s}\"", .{ node.id, dep_id });
                if (std.mem.indexOfScalar(usize, deps[0..n], dep) != null)
                    return fail(arena, diag, "node \"{s}\" lists dependency \"{s}\" more than once", .{ node.id, dep_id });
                deps[n] = dep;
                try dependents[dep].append(arena, i);
            }
            dependencies[i] = deps;
        }

        // Kahn's algorithm: whatever cannot be ordered is on or behind a cycle.
        const remaining = try arena.alloc(usize, nodes.len);
        var order: std.ArrayList(usize) = try .initCapacity(arena, nodes.len);
        for (dependencies, remaining, 0..) |deps, *count, i| {
            count.* = deps.len;
            if (deps.len == 0) order.appendAssumeCapacity(i);
        }
        var next: usize = 0;
        while (next < order.items.len) : (next += 1) {
            for (dependents[order.items[next]].items) |i| {
                remaining[i] -= 1;
                if (remaining[i] == 0) order.appendAssumeCapacity(i);
            }
        }
        if (order.items.len != nodes.len) {
            var stuck: std.ArrayList([]const u8) = .empty;
            for (nodes, remaining) |node, count| {
                if (count > 0) try stuck.append(arena, node.id);
            }
            return fail(arena, diag, "cycle detected; cannot order nodes: {s}", .{
                try std.mem.join(arena, ", ", stuck.items),
            });
        }

        const downstream = try arena.alloc([]const usize, nodes.len);
        for (dependents, downstream) |list, *out| out.* = list.items;
        return .{ .order = order.items, .dependencies = dependencies, .dependents = downstream };
    }
};

fn fail(
    arena: Allocator,
    diag: *[]const u8,
    comptime fmt: []const u8,
    args: anytype,
) error{ InvalidGraph, OutOfMemory } {
    diag.* = try std.fmt.allocPrint(arena, fmt, args);
    return error.InvalidGraph;
}

test "orders dependencies first" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var diag: []const u8 = "";
    const graph: Graph = try .init(arena.allocator(), &.{
        .{ .id = "d", .depends_on = &.{ "b", "c" } },
        .{ .id = "b", .depends_on = &.{"a"} },
        .{ .id = "c", .depends_on = &.{"a"} },
        .{ .id = "a" },
    }, &diag);
    try std.testing.expectEqualSlices(usize, &.{ 3, 1, 2, 0 }, graph.order);
    try std.testing.expectEqualSlices(usize, &.{ 1, 2 }, graph.dependencies[0]);
    try std.testing.expectEqualSlices(usize, &.{ 1, 2 }, graph.dependents[3]);
}

test "rejects invalid graphs" {
    const cases = [_]struct { nodes: []const Node, want: []const u8 }{
        .{ .nodes = &.{.{ .id = "" }}, .want = "empty id" },
        .{ .nodes = &.{ .{ .id = "a" }, .{ .id = "a" } }, .want = "duplicate node" },
        .{ .nodes = &.{.{ .id = "a", .depends_on = &.{"x"} }}, .want = "unknown node" },
        .{ .nodes = &.{ .{ .id = "a" }, .{ .id = "b", .depends_on = &.{ "a", "a" } } }, .want = "more than once" },
        .{ .nodes = &.{.{ .id = "a", .depends_on = &.{"a"} }}, .want = "cycle" },
        .{
            .nodes = &.{ .{ .id = "a", .depends_on = &.{"b"} }, .{ .id = "b", .depends_on = &.{"a"} }, .{ .id = "ok" } },
            .want = "cannot order nodes: a, b",
        },
    };
    for (cases) |case| {
        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        var diag: []const u8 = "";
        try std.testing.expectError(error.InvalidGraph, Graph.init(arena.allocator(), case.nodes, &diag));
        if (std.mem.indexOf(u8, diag, case.want) == null) {
            std.debug.print("got \"{s}\", want it to contain \"{s}\"\n", .{ diag, case.want });
            return error.WrongDiagnostic;
        }
    }
}
