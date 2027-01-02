//! Pure sans-I/O static DAG exporter for Mermaid (`flowchart TD`), Graphviz
//! DOT (`digraph`), and structured JSON inspection.

const std = @import("std");
const dag = @import("dag.zig");
const workflow = @import("workflow.zig");
const Allocator = std.mem.Allocator;

pub const Format = enum {
    mermaid,
    dot,
    json,
};

pub fn parseFormat(s: []const u8) ?Format {
    return std.meta.stringToEnum(Format, s);
}

pub fn isPortableType(node_type: []const u8) bool {
    return std.mem.eql(u8, node_type, "template") or
        std.mem.eql(u8, node_type, "json") or
        std.mem.eql(u8, node_type, "guard") or
        std.mem.eql(u8, node_type, "coalesce") or
        std.mem.eql(u8, node_type, "rank") or
        std.mem.eql(u8, node_type, "switch") or
        std.mem.eql(u8, node_type, "chunk") or
        std.mem.eql(u8, node_type, "aggregate") or
        std.mem.eql(u8, node_type, "extract") or
        std.mem.eql(u8, node_type, "map");
}

pub fn render(
    arena: Allocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    format: Format,
) Allocator.Error![]const u8 {
    return switch (format) {
        .mermaid => renderMermaid(arena, wf, graph),
        .dot => renderDot(arena, wf, graph),
        .json => renderJson(arena, wf, graph),
    };
}

pub fn formatWhenSummary(arena: Allocator, pred: workflow.WhenPredicate) Allocator.Error![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    switch (pred.source) {
        .node => |n| try out.appendSlice(arena, n),
        .input => |inp| {
            try out.appendSlice(arena, "inputs.");
            try out.appendSlice(arena, inp);
        },
    }
    if (pred.pointer) |ptr| {
        if (ptr.len > 0) try out.appendSlice(arena, ptr);
    }
    switch (pred.op) {
        .equals => |v| {
            try out.appendSlice(arena, " == ");
            try out.appendSlice(arena, v);
        },
        .not_equals => |v| {
            try out.appendSlice(arena, " != ");
            try out.appendSlice(arena, v);
        },
        .contains => |v| {
            try out.appendSlice(arena, " contains ");
            try out.appendSlice(arena, v);
        },
        .in => |list| {
            try out.appendSlice(arena, " in [");
            for (list, 0..) |item, idx| {
                if (idx > 0) try out.appendSlice(arena, ",");
                try out.appendSlice(arena, item);
            }
            try out.append(arena, ']');
        },
        .exists => |b| {
            try out.appendSlice(arena, if (b) " exists" else " !exists");
        },
        .gt => |v| {
            try out.print(arena, " > {d}", .{v});
        },
        .gte => |v| {
            try out.print(arena, " >= {d}", .{v});
        },
        .lt => |v| {
            try out.print(arena, " < {d}", .{v});
        },
        .lte => |v| {
            try out.print(arena, " <= {d}", .{v});
        },
        .starts_with => |v| {
            try out.appendSlice(arena, " starts_with ");
            try out.appendSlice(arena, v);
        },
        .ends_with => |v| {
            try out.appendSlice(arena, " ends_with ");
            try out.appendSlice(arena, v);
        },
        .is_empty => |b| {
            try out.appendSlice(arena, if (b) " is_empty" else " !is_empty");
        },
    }
    return out.items;
}

fn edgeAppliesWhen(pred: workflow.WhenPredicate, from_node_id: []const u8) bool {
    return switch (pred.source) {
        .node => |src_id| std.mem.eql(u8, src_id, from_node_id),
        .input => true,
    };
}

fn appendMermaidEscaped(arena: Allocator, buf: *std.ArrayList(u8), text: []const u8) Allocator.Error!void {
    for (text) |ch| {
        switch (ch) {
            '"' => try buf.appendSlice(arena, "#quot;"),
            '&' => try buf.appendSlice(arena, "&amp;"),
            '<' => try buf.appendSlice(arena, "&lt;"),
            '>' => try buf.appendSlice(arena, "&gt;"),
            '|' => try buf.appendSlice(arena, "&#124;"),
            '\n', '\r' => try buf.append(arena, ' '),
            else => {
                if (ch < 0x20) {
                    try buf.append(arena, ' ');
                } else {
                    try buf.append(arena, ch);
                }
            },
        }
    }
}

fn renderMermaid(arena: Allocator, wf: workflow.Workflow, graph: dag.Graph) Allocator.Error![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(arena, "flowchart TD\n");

    for (wf.nodes, 0..) |node, idx| {
        const exec_mode = if (isPortableType(node.type)) "local" else "worker";
        try out.print(arena, "  n{d}", .{idx});
        const open_delim, const close_delim = if (node.join == .any)
            .{ "{{\"", "\"}}" }
        else if (node.when != null)
            .{ "([\"", "\"])" }
        else
            .{ "[\"", "\"]" };

        try out.appendSlice(arena, open_delim);
        try appendMermaidEscaped(arena, &out, node.id);
        try out.appendSlice(arena, " [");
        try appendMermaidEscaped(arena, &out, node.type);
        try out.appendSlice(arena, " · ");
        try out.appendSlice(arena, exec_mode);
        try out.append(arena, ']');

        var has_meta = false;
        if (node.join == .any) {
            try out.appendSlice(arena, "<br/>join:any");
            has_meta = true;
        }
        if (node.retry.max_attempts > 1) {
            try out.appendSlice(arena, if (has_meta) " · " else "<br/>");
            try out.print(arena, "retry:{d}x", .{node.retry.max_attempts});
            has_meta = true;
        }
        if (node.timeout_ms) |tms| {
            try out.appendSlice(arena, if (has_meta) " · " else "<br/>");
            try out.print(arena, "timeout:{d}ms", .{tms});
            has_meta = true;
        }
        if (node.cache) {
            try out.appendSlice(arena, if (has_meta) " · cache" else "<br/>cache");
            has_meta = true;
        }
        if (node.on_error == .fallback) {
            try out.appendSlice(arena, if (has_meta) " · fallback" else "<br/>fallback");
            has_meta = true;
        }
        for (wf.outputs) |out_spec| {
            if (std.mem.eql(u8, out_spec.node, node.id)) {
                try out.appendSlice(arena, if (has_meta) " · out:" else "<br/>out:");
                try appendMermaidEscaped(arena, &out, out_spec.name);
                has_meta = true;
            }
        }
        if (node.depends_on.len == 0) {
            if (node.when) |pred| {
                const summary = try formatWhenSummary(arena, pred);
                try out.appendSlice(arena, "<br/>when ");
                try appendMermaidEscaped(arena, &out, summary);
            }
        }
        try out.appendSlice(arena, close_delim);
        try out.append(arena, '\n');
    }

    for (wf.nodes, 0..) |node, to_idx| {
        for (graph.dependencies[to_idx]) |from_idx| {
            const from_id = wf.nodes[from_idx].id;
            if (node.when) |pred| {
                if (edgeAppliesWhen(pred, from_id)) {
                    const summary = try formatWhenSummary(arena, pred);
                    try out.print(arena, "  n{d} -. \"", .{from_idx});
                    try appendMermaidEscaped(arena, &out, summary);
                    try out.print(arena, "\" .-> n{d}\n", .{to_idx});
                    continue;
                }
            }
            try out.print(arena, "  n{d} --> n{d}\n", .{ from_idx, to_idx });
        }
    }

    return out.items;
}

fn appendDotEscaped(arena: Allocator, buf: *std.ArrayList(u8), text: []const u8) Allocator.Error!void {
    for (text) |ch| {
        switch (ch) {
            '\\' => try buf.appendSlice(arena, "\\\\"),
            '"' => try buf.appendSlice(arena, "\\\""),
            '\n' => try buf.appendSlice(arena, "\\n"),
            '\r' => try buf.appendSlice(arena, "\\r"),
            else => {
                if (ch < 0x20) {
                    try buf.append(arena, ' ');
                } else {
                    try buf.append(arena, ch);
                }
            },
        }
    }
}

fn renderDot(arena: Allocator, wf: workflow.Workflow, graph: dag.Graph) Allocator.Error![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(arena, "digraph \"");
    try appendDotEscaped(arena, &out, wf.name);
    try out.appendSlice(arena, "\" {\n  rankdir=TB;\n  node [shape=box, fontname=\"monospace\"];\n");

    for (wf.nodes) |node| {
        const exec_mode = if (isPortableType(node.type)) "local" else "worker";
        try out.appendSlice(arena, "  \"");
        try appendDotEscaped(arena, &out, node.id);
        try out.appendSlice(arena, "\" [label=\"");
        try appendDotEscaped(arena, &out, node.id);
        try out.appendSlice(arena, " [");
        try appendDotEscaped(arena, &out, node.type);
        try out.appendSlice(arena, ":");
        try out.appendSlice(arena, exec_mode);
        try out.append(arena, ']');

        if (node.join == .any) try out.appendSlice(arena, "\\njoin:any");
        if (node.retry.max_attempts > 1) try out.print(arena, "\\nretry:{d}x", .{node.retry.max_attempts});
        if (node.timeout_ms) |tms| try out.print(arena, "\\ntimeout:{d}ms", .{tms});
        if (node.cache) try out.appendSlice(arena, "\\ncache");
        if (node.on_error == .fallback) try out.appendSlice(arena, "\\nfallback");
        for (wf.outputs) |out_spec| {
            if (std.mem.eql(u8, out_spec.node, node.id)) {
                try out.appendSlice(arena, "\\nout:");
                try appendDotEscaped(arena, &out, out_spec.name);
            }
        }
        if (node.depends_on.len == 0) {
            if (node.when) |pred| {
                const summary = try formatWhenSummary(arena, pred);
                try out.appendSlice(arena, "\\nwhen ");
                try appendDotEscaped(arena, &out, summary);
            }
        }
        try out.append(arena, '"');
        if (node.join == .any) {
            try out.appendSlice(arena, ", shape=hexagon");
        } else if (node.when != null) {
            try out.appendSlice(arena, ", style=\"rounded,dashed\"");
        }
        try out.appendSlice(arena, "];\n");
    }

    for (wf.nodes, 0..) |node, to_idx| {
        for (graph.dependencies[to_idx]) |from_idx| {
            const from_id = wf.nodes[from_idx].id;
            try out.appendSlice(arena, "  \"");
            try appendDotEscaped(arena, &out, from_id);
            try out.appendSlice(arena, "\" -> \"");
            try appendDotEscaped(arena, &out, node.id);
            try out.append(arena, '"');
            if (node.when) |pred| {
                if (edgeAppliesWhen(pred, from_id)) {
                    const summary = try formatWhenSummary(arena, pred);
                    try out.appendSlice(arena, " [style=dashed, label=\"");
                    try appendDotEscaped(arena, &out, summary);
                    try out.appendSlice(arena, "\"]");
                }
            }
            try out.appendSlice(arena, ";\n");
        }
    }

    try out.appendSlice(arena, "}\n");
    return out.items;
}

fn renderJson(arena: Allocator, wf: workflow.Workflow, graph: dag.Graph) Allocator.Error![]const u8 {
    const JsonInput = struct {
        name: []const u8,
        type: []const u8,
        required: bool,
        default: ?[]const u8 = null,
        description: []const u8 = "",
    };
    const JsonOutput = struct {
        name: []const u8,
        node: []const u8,
        pointer: ?[]const u8 = null,
        default: ?[]const u8 = null,
        optional: bool = false,
        description: []const u8 = "",
    };
    const JsonWhen = struct {
        source_kind: []const u8,
        source: []const u8,
        pointer: ?[]const u8 = null,
        op: []const u8,
        summary: []const u8,
    };
    const JsonRetry = struct {
        max_attempts: u32,
        backoff_ms: u64,
        max_backoff_ms: ?u64 = null,
    };
    const JsonNode = struct {
        id: []const u8,
        type: []const u8,
        execution: []const u8,
        depends_on: []const []const u8,
        join: []const u8,
        when: ?JsonWhen = null,
        timeout_ms: ?u64 = null,
        retry: JsonRetry,
        on_error: []const u8 = "fail",
        cache: bool = false,
    };
    const JsonEdge = struct {
        from: []const u8,
        to: []const u8,
        conditional: bool,
        condition: ?[]const u8 = null,
    };
    const Payload = struct {
        name: []const u8,
        budget: ?workflow.TokenBudget = null,
        inputs: []const JsonInput,
        outputs: []const JsonOutput,
        order: []const []const u8,
        nodes: []const JsonNode,
        edges: []const JsonEdge,
    };

    const inputs = try arena.alloc(JsonInput, wf.inputs.len);
    for (wf.inputs, inputs) |inp, *dst| {
        dst.* = .{
            .name = inp.name,
            .type = @tagName(inp.type),
            .required = inp.required,
            .default = inp.default,
            .description = inp.description,
        };
    }

    const outputs = try arena.alloc(JsonOutput, wf.outputs.len);
    for (wf.outputs, outputs) |out_spec, *dst| {
        dst.* = .{
            .name = out_spec.name,
            .node = out_spec.node,
            .pointer = out_spec.pointer,
            .default = out_spec.default,
            .optional = out_spec.optional,
            .description = out_spec.description,
        };
    }

    const order = try arena.alloc([]const u8, graph.order.len);
    for (graph.order, order) |idx, *dst| dst.* = wf.nodes[idx].id;

    const nodes = try arena.alloc(JsonNode, wf.nodes.len);
    var edges: std.ArrayList(JsonEdge) = .empty;

    for (wf.nodes, 0..) |node, to_idx| {
        const jwhen: ?JsonWhen = if (node.when) |pred| .{
            .source_kind = @tagName(pred.source),
            .source = switch (pred.source) {
                .node => |s| s,
                .input => |s| s,
            },
            .pointer = pred.pointer,
            .op = @tagName(pred.op),
            .summary = try formatWhenSummary(arena, pred),
        } else null;

        nodes[to_idx] = .{
            .id = node.id,
            .type = node.type,
            .execution = if (isPortableType(node.type)) "local" else "worker",
            .depends_on = node.depends_on,
            .join = @tagName(node.join),
            .when = jwhen,
            .timeout_ms = node.timeout_ms,
            .retry = .{
                .max_attempts = node.retry.max_attempts,
                .backoff_ms = node.retry.backoff_ms,
                .max_backoff_ms = node.retry.max_backoff_ms,
            },
            .on_error = @tagName(node.on_error),
            .cache = node.cache,
        };

        for (graph.dependencies[to_idx]) |from_idx| {
            const from_id = wf.nodes[from_idx].id;
            var cond_str: ?[]const u8 = null;
            if (node.when) |pred| {
                if (edgeAppliesWhen(pred, from_id)) {
                    cond_str = try formatWhenSummary(arena, pred);
                }
            }
            try edges.append(arena, .{
                .from = from_id,
                .to = node.id,
                .conditional = cond_str != null,
                .condition = cond_str,
            });
        }
    }

    return std.json.Stringify.valueAlloc(arena, Payload{
        .name = wf.name,
        .budget = wf.budget,
        .inputs = inputs,
        .outputs = outputs,
        .order = order,
        .nodes = nodes,
        .edges = edges.items,
    }, .{});
}

const testing = std.testing;

test "renders Mermaid, Graphviz DOT, and JSON DAG exports with policies, when labels, and safe escaping" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var diag: []const u8 = "";
    const wf = try workflow.parse(a,
        \\name: 'quote" & <tag> router'
        \\inputs:
        \\  tier:
        \\    type: string
        \\    default: fast
        \\nodes:
        \\  - id: classify
        \\    type: llm
        \\    cache: true
        \\    timeout_ms: 5000
        \\    retry: { max_attempts: 3, backoff_ms: 100 }
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "Classify {{inputs.tier}}"
        \\  - id: fast_path
        \\    type: template
        \\    depends_on: [classify]
        \\    when:
        \\      node: classify
        \\      pointer: /route
        \\      equals: 'fast"inject<'
        \\    with:
        \\      template: "FAST"
        \\  - id: end
        \\    type: coalesce
        \\    depends_on: [fast_path]
        \\    join: any
        \\    with:
        \\      default: "fallback"
        \\outputs:
        \\  final_answer: end
    , &diag);

    const vertices = try a.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |n, *v| v.* = .{ .id = n.id, .depends_on = n.depends_on };
    const graph = try dag.Graph.init(a, vertices, &diag);

    // 1. Mermaid
    const mmd = try render(a, wf, graph, .mermaid);
    try testing.expect(std.mem.startsWith(u8, mmd, "flowchart TD\n"));
    try testing.expect(std.mem.indexOf(u8, mmd, "retry:3x") != null);
    try testing.expect(std.mem.indexOf(u8, mmd, "timeout:5000ms · cache") != null);
    try testing.expect(std.mem.indexOf(u8, mmd, "join:any · out:final_answer") != null);
    // Escapes quotes and `<` in when edge labels, and wraps reserved keyword `end` safely in n2{{...}}.
    try testing.expect(std.mem.indexOf(u8, mmd, "classify/route == fast#quot;inject&lt;") != null);
    try testing.expect(std.mem.indexOf(u8, mmd, "n2{{\"end [coalesce") != null);

    // 2. Graphviz DOT
    const dot = try render(a, wf, graph, .dot);
    try testing.expect(std.mem.startsWith(u8, dot, "digraph \"quote\\\" & <tag> router\" {\n"));
    try testing.expect(std.mem.indexOf(u8, dot, "\"classify\" -> \"fast_path\" [style=dashed, label=\"classify/route == fast\\\"inject<\"]") != null);
    try testing.expect(std.mem.indexOf(u8, dot, "\\ncache") != null);
    try testing.expect(std.mem.indexOf(u8, dot, "\\nout:final_answer") != null);
    try testing.expect(std.mem.indexOf(u8, dot, "shape=hexagon") != null);

    // 3. JSON
    const js = try render(a, wf, graph, .json);
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, js, .{});
    try testing.expectEqual(@as(usize, 1), parsed.object.get("inputs").?.array.items.len);
    try testing.expectEqual(@as(usize, 1), parsed.object.get("outputs").?.array.items.len);
    try testing.expectEqualStrings("final_answer", parsed.object.get("outputs").?.array.items[0].object.get("name").?.string);
    try testing.expectEqual(@as(usize, 3), parsed.object.get("nodes").?.array.items.len);
    try testing.expect(parsed.object.get("nodes").?.array.items[0].object.get("cache").?.bool);
    try testing.expectEqual(@as(usize, 2), parsed.object.get("edges").?.array.items.len);
    try testing.expect(parsed.object.get("edges").?.array.items[0].object.get("conditional").?.bool);

    try testing.expectEqualStrings(
        "scorer/0/score >= 0.75",
        try formatWhenSummary(a, .{
            .source = .{ .node = "scorer" },
            .pointer = "/0/score",
            .op = .{ .gte = 0.75 },
        }),
    );
    try testing.expectEqualStrings(
        "reply starts_with OK:",
        try formatWhenSummary(a, .{
            .source = .{ .node = "reply" },
            .op = .{ .starts_with = "OK:" },
        }),
    );
    try testing.expectEqualStrings(
        "reply ends_with .json",
        try formatWhenSummary(a, .{
            .source = .{ .node = "reply" },
            .op = .{ .ends_with = ".json" },
        }),
    );
    try testing.expectEqualStrings(
        "items/list is_empty",
        try formatWhenSummary(a, .{
            .source = .{ .node = "items" },
            .pointer = "/list",
            .op = .{ .is_empty = true },
        }),
    );
    try testing.expectEqualStrings(
        "inputs.query !is_empty",
        try formatWhenSummary(a, .{
            .source = .{ .input = "query" },
            .op = .{ .is_empty = false },
        }),
    );
}
