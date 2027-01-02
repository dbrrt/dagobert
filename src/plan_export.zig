//! Pure sans-I/O dry-run execution planner.
//!
//! Groups DAG nodes into parallel topological execution waves (`0..max_wave`),
//! determines execution targets (`local` vs `worker`), and statically predicts
//! per-node actions (`run`, `seeded`, `cached`, `skip_condition`, `conditional`)
//! from resolved workflow inputs, an optional checkpoint, and an optional
//! content-addressed `Cache` — with zero I/O and zero side effects.

const std = @import("std");
const Cache = @import("Cache.zig");
const dag = @import("dag.zig");
const Executor = @import("Executor.zig");
const graph_export = @import("graph_export.zig");
const Scheduler = @import("Scheduler.zig");
const workflow = @import("workflow.zig");
const Allocator = std.mem.Allocator;

pub const Format = enum {
    text,
    json,
};

pub fn parseFormat(s: []const u8) ?Format {
    return std.meta.stringToEnum(Format, s);
}

pub const Action = enum {
    run,
    seeded,
    cached,
    skip_condition,
    conditional,

    pub fn label(a: Action) []const u8 {
        return switch (a) {
            .run => "RUN",
            .seeded => "SEEDED",
            .cached => "CACHED",
            .skip_condition => "SKIP",
            .conditional => "COND",
        };
    }
};

pub const Options = struct {
    workflow_inputs: []const Executor.Input = &.{},
    resume_from: []const Scheduler.Result = &.{},
    cache: ?*const Cache = null,
    /// When non-null (e.g. WASM `local_types`), restricts which portable node
    /// types are classified as `"local"`.
    local_types: ?[]const []const u8 = null,
};

pub const PlannedInput = struct {
    name: []const u8,
    type: []const u8,
    required: bool,
    value: []const u8,
};

pub const PlannedOutput = struct {
    name: []const u8,
    node: []const u8,
    pointer: ?[]const u8 = null,
    default: ?[]const u8 = null,
    optional: bool = false,
    description: []const u8 = "",
    source_action: []const u8,
};

pub const PlannedNode = struct {
    id: []const u8,
    type: []const u8,
    wave: usize,
    execution: []const u8,
    action: []const u8,
    reason: ?[]const u8 = null,
    depends_on: []const []const u8,
    join: []const u8,
    when: ?[]const u8 = null,
    cache: bool = false,
    cache_key: ?[]const u8 = null,
    timeout_ms: ?u64 = null,
    max_attempts: u32 = 1,
    on_error: []const u8 = "fail",
};

pub const Wave = struct {
    wave: usize,
    width: usize,
    nodes: []const PlannedNode,
};

pub const Summary = struct {
    total_nodes: usize = 0,
    total_waves: usize = 0,
    max_parallelism: usize = 0,
    local_nodes: usize = 0,
    worker_nodes: usize = 0,
    run: usize = 0,
    seeded: usize = 0,
    cached: usize = 0,
    skip_condition: usize = 0,
    conditional: usize = 0,
};

pub const Plan = struct {
    name: []const u8,
    budget: ?workflow.TokenBudget = null,
    summary: Summary,
    inputs: []const PlannedInput,
    outputs: []const PlannedOutput,
    waves: []const Wave,
    nodes: []const PlannedNode,
};

pub fn build(
    arena: Allocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    options: Options,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }!Plan {
    // Validate `resume_from` against the sans-I/O Scheduler so checkpoint
    // diagnostics match `dagobert run -resume` identically.
    if (options.resume_from.len > 0) {
        var check_sched = try Scheduler.initWithInputs(arena, wf, graph, 1, options.workflow_inputs);
        try check_sched.resumeFrom(arena, options.resume_from, diag);
    }

    const n = wf.nodes.len;
    const wave_of = try arena.alloc(usize, n);
    @memset(wave_of, 0);

    var max_wave: usize = 0;
    for (graph.order) |idx| {
        var w: usize = 0;
        for (graph.dependencies[idx]) |dep| {
            w = @max(w, wave_of[dep] + 1);
        }
        wave_of[idx] = w;
        if (w > max_wave) max_wave = w;
    }

    const actions = try arena.alloc(Action, n);
    const reasons = try arena.alloc(?[]const u8, n);
    const cache_keys = try arena.alloc(?[]const u8, n);
    const known_output = try arena.alloc(?[]const u8, n);
    const definitely_skipped = try arena.alloc(bool, n);
    const might_skip = try arena.alloc(bool, n);

    @memset(reasons, null);
    @memset(cache_keys, null);
    @memset(known_output, null);
    @memset(definitely_skipped, false);
    @memset(might_skip, false);

    for (graph.order) |idx| {
        const node = wf.nodes[idx];
        const deps = graph.dependencies[idx];

        // 1. Seeded from checkpoint?
        if (findCheckpointResult(options.resume_from, node.id)) |seeded| {
            actions[idx] = .seeded;
            reasons[idx] = "seeded from checkpoint";
            known_output[idx] = seeded.output;
            continue;
        }

        // 2. Upstream dependency skip cascade?
        if (deps.len > 0) {
            var skipped_deps: usize = 0;
            for (deps) |dep| {
                if (definitely_skipped[dep]) skipped_deps += 1;
            }
            const cascaded_skip = switch (node.join) {
                .all => skipped_deps > 0,
                .any => skipped_deps == deps.len,
            };
            if (cascaded_skip) {
                actions[idx] = .skip_condition;
                reasons[idx] = if (node.join == .any)
                    "all upstream dependencies skipped"
                else
                    "upstream dependency skipped";
                definitely_skipped[idx] = true;
                continue;
            }
        }

        // 3. Evaluate `when` predicate if present.
        var when_uncertain = false;
        var when_summary: ?[]const u8 = null;
        if (node.when) |pred| {
            const summary = try graph_export.formatWhenSummary(arena, pred);
            when_summary = summary;
            switch (pred.source) {
                .input => |inp_name| {
                    const found = findInputVal(options.workflow_inputs, inp_name);
                    const matched = try evalStaticPredicate(arena, found != null, found orelse "", pred);
                    if (!matched) {
                        actions[idx] = .skip_condition;
                        reasons[idx] = summary;
                        definitely_skipped[idx] = true;
                        continue;
                    }
                },
                .node => |ref_node| {
                    const ref_idx = findDepIndex(wf, deps, ref_node);
                    if (ref_idx) |ridx| {
                        if (definitely_skipped[ridx]) {
                            const matched = try evalStaticPredicate(arena, false, "", pred);
                            if (!matched) {
                                actions[idx] = .skip_condition;
                                reasons[idx] = summary;
                                definitely_skipped[idx] = true;
                                continue;
                            }
                        } else if (known_output[ridx]) |out_val| {
                            const matched = try evalStaticPredicate(arena, true, out_val, pred);
                            if (!matched) {
                                actions[idx] = .skip_condition;
                                reasons[idx] = summary;
                                definitely_skipped[idx] = true;
                                continue;
                            }
                        } else {
                            when_uncertain = true;
                        }
                    } else {
                        when_uncertain = true;
                    }
                },
            }
        }

        if (when_uncertain) {
            actions[idx] = .conditional;
            reasons[idx] = when_summary;
            might_skip[idx] = true;
            continue;
        }

        // 4. Does upstream conditional branching make this node conditional?
        if (deps.len > 0) {
            const upstream_uncertain = switch (node.join) {
                .all => blk: {
                    for (deps) |dep| {
                        if (might_skip[dep]) break :blk true;
                    }
                    break :blk false;
                },
                .any => blk: {
                    var has_guaranteed = false;
                    for (deps) |dep| {
                        if (!definitely_skipped[dep] and !might_skip[dep]) {
                            has_guaranteed = true;
                            break;
                        }
                    }
                    break :blk !has_guaranteed;
                },
            };
            if (upstream_uncertain) {
                actions[idx] = .conditional;
                reasons[idx] = "depends on conditional branch";
                might_skip[idx] = true;
                continue;
            }
        }

        // 5. Predict content-addressed cache hit when all non-skipped dependencies have known outputs.
        if (node.cache) {
            var all_deps_known = true;
            var active_deps: usize = 0;
            for (deps) |dep| {
                if (definitely_skipped[dep]) continue;
                if (known_output[dep] == null) {
                    all_deps_known = false;
                    break;
                }
                active_deps += 1;
            }
            if (all_deps_known) {
                const dep_inputs = try arena.alloc(Executor.Input, active_deps);
                var pos: usize = 0;
                for (deps) |dep| {
                    if (definitely_skipped[dep]) continue;
                    dep_inputs[pos] = .{
                        .node = wf.nodes[dep].id,
                        .output = known_output[dep].?,
                    };
                    pos += 1;
                }
                const key = try Cache.computeKey(arena, node.type, node.with, dep_inputs, options.workflow_inputs);
                cache_keys[idx] = key;
                if (options.cache) |cache_store| {
                    if (cache_store.get(key)) |hit| {
                        actions[idx] = .cached;
                        reasons[idx] = "content-addressed cache hit";
                        known_output[idx] = hit.output;
                        continue;
                    }
                }
            }
        }

        actions[idx] = .run;
    }

    // Build PlannedNode entries in topological order and bucket into waves.
    var summary: Summary = .{
        .total_nodes = n,
        .total_waves = if (n == 0) 0 else max_wave + 1,
    };

    const node_by_index = try arena.alloc(PlannedNode, n);
    for (wf.nodes, 0..) |node, idx| {
        const is_local = isLocalExecution(node.type, options.local_types);
        if (is_local) summary.local_nodes += 1 else summary.worker_nodes += 1;
        switch (actions[idx]) {
            .run => summary.run += 1,
            .seeded => summary.seeded += 1,
            .cached => summary.cached += 1,
            .skip_condition => summary.skip_condition += 1,
            .conditional => summary.conditional += 1,
        }

        node_by_index[idx] = .{
            .id = node.id,
            .type = node.type,
            .wave = wave_of[idx],
            .execution = if (is_local) "local" else "worker",
            .action = @tagName(actions[idx]),
            .reason = reasons[idx],
            .depends_on = node.depends_on,
            .join = @tagName(node.join),
            .when = if (node.when) |pred| try graph_export.formatWhenSummary(arena, pred) else null,
            .cache = node.cache,
            .cache_key = cache_keys[idx],
            .timeout_ms = node.timeout_ms,
            .max_attempts = node.retry.max_attempts,
            .on_error = @tagName(node.on_error),
        };
    }

    const ordered_nodes = try arena.alloc(PlannedNode, n);
    for (graph.order, 0..) |idx, pos| {
        ordered_nodes[pos] = node_by_index[idx];
    }

    const waves = try arena.alloc(Wave, summary.total_waves);
    for (waves, 0..) |*wv, w_idx| {
        var count_in_wave: usize = 0;
        for (graph.order) |idx| {
            if (wave_of[idx] == w_idx) count_in_wave += 1;
        }
        if (count_in_wave > summary.max_parallelism) {
            summary.max_parallelism = count_in_wave;
        }
        const wave_nodes = try arena.alloc(PlannedNode, count_in_wave);
        var pos: usize = 0;
        for (graph.order) |idx| {
            if (wave_of[idx] == w_idx) {
                wave_nodes[pos] = node_by_index[idx];
                pos += 1;
            }
        }
        wv.* = .{
            .wave = w_idx,
            .width = count_in_wave,
            .nodes = wave_nodes,
        };
    }

    const planned_inputs = try arena.alloc(PlannedInput, wf.inputs.len);
    for (wf.inputs, planned_inputs) |spec, *dst| {
        dst.* = .{
            .name = spec.name,
            .type = @tagName(spec.type),
            .required = spec.required,
            .value = findInputVal(options.workflow_inputs, spec.name) orelse (spec.default orelse ""),
        };
    }

    const planned_outputs = try arena.alloc(PlannedOutput, wf.outputs.len);
    for (wf.outputs, planned_outputs) |spec, *dst| {
        var src_action: []const u8 = "run";
        for (wf.nodes, 0..) |node, idx| {
            if (std.mem.eql(u8, node.id, spec.node)) {
                src_action = @tagName(actions[idx]);
                break;
            }
        }
        dst.* = .{
            .name = spec.name,
            .node = spec.node,
            .pointer = spec.pointer,
            .default = spec.default,
            .optional = spec.optional,
            .description = spec.description,
            .source_action = src_action,
        };
    }

    return .{
        .name = wf.name,
        .budget = wf.budget,
        .summary = summary,
        .inputs = planned_inputs,
        .outputs = planned_outputs,
        .waves = waves,
        .nodes = ordered_nodes,
    };
}

pub fn render(
    arena: Allocator,
    wf: workflow.Workflow,
    graph: dag.Graph,
    options: Options,
    format: Format,
    diag: *[]const u8,
) error{ InvalidCheckpoint, OutOfMemory }![]const u8 {
    const plan = try build(arena, wf, graph, options, diag);
    return formatPlan(arena, plan, format);
}

pub fn formatPlan(arena: Allocator, plan: Plan, format: Format) Allocator.Error![]const u8 {
    return switch (format) {
        .json => std.json.Stringify.valueAlloc(arena, plan, .{ .whitespace = .indent_2 }),
        .text => renderText(arena, plan),
    };
}

fn renderText(arena: Allocator, plan: Plan) Allocator.Error![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    const s = plan.summary;

    try out.print(
        arena,
        "Workflow: {s}\nNodes: {d} | Waves: {d} | Max Parallelism: {d}\nActions: {d} run, {d} cached, {d} seeded, {d} conditional, {d} skip\nTargets: {d} local, {d} worker\n",
        .{
            if (plan.name.len > 0) plan.name else "(unnamed)",
            s.total_nodes,
            s.total_waves,
            s.max_parallelism,
            s.run,
            s.cached,
            s.seeded,
            s.conditional,
            s.skip_condition,
            s.local_nodes,
            s.worker_nodes,
        },
    );

    if (plan.budget) |b| {
        try out.appendSlice(arena, "Budget:");
        var first = true;
        if (b.max_input_tokens) |n| {
            try out.print(arena, "{s} max_input_tokens={d}", .{ if (first) "" else ",", n });
            first = false;
        }
        if (b.max_output_tokens) |n| {
            try out.print(arena, "{s} max_output_tokens={d}", .{ if (first) "" else ",", n });
            first = false;
        }
        if (b.max_total_tokens) |n| {
            try out.print(arena, "{s} max_total_tokens={d}", .{ if (first) "" else ",", n });
            first = false;
        }
        if (b.max_duration_ms) |n| {
            try out.print(arena, "{s} max_duration_ms={d}", .{ if (first) "" else ",", n });
        }
        try out.append(arena, '\n');
    }

    if (plan.inputs.len > 0) {
        try out.appendSlice(arena, "Inputs:\n");
        for (plan.inputs) |inp| {
            try out.print(arena, "  {s} ({s}) = {s}\n", .{ inp.name, inp.type, inp.value });
        }
    }

    for (plan.waves) |wv| {
        try out.print(arena, "Wave {d} (width {d}):\n", .{ wv.wave, wv.width });
        for (wv.nodes) |node| {
            const act = std.meta.stringToEnum(Action, node.action) orelse .run;
            try out.print(arena, "  [{s}] {s} ({s}, {s}", .{
                act.label(),
                node.id,
                node.type,
                node.execution,
            });
            if (node.cache) try out.appendSlice(arena, ", cache");
            if (node.max_attempts > 1) try out.print(arena, ", retry x{d}", .{node.max_attempts});
            if (node.timeout_ms) |ms| try out.print(arena, ", {d}ms", .{ms});
            if (!std.mem.eql(u8, node.on_error, "fail")) try out.print(arena, ", {s}", .{node.on_error});
            if (!std.mem.eql(u8, node.join, "all")) try out.print(arena, ", join:{s}", .{node.join});
            try out.append(arena, ')');
            if (node.depends_on.len > 0) {
                try out.appendSlice(arena, " <- [");
                for (node.depends_on, 0..) |dep, idx| {
                    if (idx > 0) try out.appendSlice(arena, ", ");
                    try out.appendSlice(arena, dep);
                }
                try out.append(arena, ']');
            }
            if (node.reason) |r| {
                try out.print(arena, " ({s})", .{r});
            }
            try out.append(arena, '\n');
        }
    }

    if (plan.outputs.len > 0) {
        try out.appendSlice(arena, "Outputs:\n");
        for (plan.outputs) |o| {
            try out.print(arena, "  {s} <- {s}", .{ o.name, o.node });
            if (o.pointer) |ptr| {
                if (ptr.len > 0) try out.appendSlice(arena, ptr);
            }
            try out.print(arena, " ({s})\n", .{o.source_action});
        }
    }

    return out.items;
}

fn isLocalExecution(node_type: []const u8, local_types: ?[]const []const u8) bool {
    if (!graph_export.isPortableType(node_type)) return false;
    if (local_types) |allowed| {
        return sliceContainsStr(allowed, node_type);
    }
    return true;
}

fn findCheckpointResult(results: []const Scheduler.Result, node_id: []const u8) ?Scheduler.Result {
    for (results) |r| {
        if (r.status == .succeeded and std.mem.eql(u8, r.node, node_id)) return r;
    }
    return null;
}

fn findInputVal(inputs: []const Executor.Input, name: []const u8) ?[]const u8 {
    for (inputs) |in| {
        if (std.mem.eql(u8, in.node, name)) return in.output;
    }
    return null;
}

fn findDepIndex(wf: workflow.Workflow, deps: []const usize, node_id: []const u8) ?usize {
    for (deps) |dep_idx| {
        if (std.mem.eql(u8, wf.nodes[dep_idx].id, node_id)) return dep_idx;
    }
    return null;
}

fn evalStaticPredicate(
    arena: Allocator,
    target_present: bool,
    raw_text: []const u8,
    pred: workflow.WhenPredicate,
) Allocator.Error!bool {
    return Scheduler.evalPredicateValue(arena, target_present, raw_text, pred.pointer, pred.op);
}

fn sliceContainsStr(haystack: []const []const u8, needle: []const u8) bool {
    for (haystack) |item| if (std.mem.eql(u8, item, needle)) return true;
    return false;
}

const testing = std.testing;

test "computes parallel waves and predicts seeded, cached, skip_condition cascade, and conditional actions" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var diag: []const u8 = "";
    const wf = try workflow.parse(a,
        \\name: hybrid-plan-demo
        \\inputs:
        \\  mode: { type: string, default: semantic }
        \\  query: { type: string, default: zig }
        \\nodes:
        \\  - id: seed_doc
        \\    type: http
        \\    with:
        \\      url: https://example.com/docs.json
        \\  - id: q_embed
        \\    type: embed
        \\    cache: true
        \\    with:
        \\      model: text-embedding-3-small
        \\      input: "{{inputs.query}}"
        \\  - id: lexical_only
        \\    type: rank
        \\    when:
        \\      input: mode
        \\      equals: lexical
        \\    with:
        \\      metric: bm25
        \\      query: "{{inputs.query}}"
        \\      candidates:
        \\        - { id: d1, text: "zig" }
        \\  - id: lexical_post
        \\    type: template
        \\    depends_on: [lexical_only]
        \\    with:
        \\      template: "{{lexical_only}}"
        \\  - id: merge_context
        \\    type: coalesce
        \\    depends_on: [lexical_post, q_embed]
        \\    join: any
        \\    cache: true
        \\    with:
        \\      prefer: [lexical_post, q_embed]
        \\  - id: ask_llm
        \\    type: llm
        \\    depends_on: [seed_doc, merge_context]
        \\    with:
        \\      model: gpt-4o-mini
        \\      prompt: "{{seed_doc}} {{merge_context}}"
        \\  - id: verify_special
        \\    type: guard
        \\    depends_on: [ask_llm]
        \\    when:
        \\      node: ask_llm
        \\      contains: READY
        \\    with:
        \\      not_empty: true
        \\outputs:
        \\  answer: ask_llm
    , &diag);

    const vertices = try a.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |n, *v| v.* = .{ .id = n.id, .depends_on = n.depends_on };
    const graph = try dag.Graph.init(a, vertices, &diag);

    var inp_map: std.json.ObjectMap = .empty;
    try inp_map.put(a, "mode", .{ .string = "semantic" });
    try inp_map.put(a, "query", .{ .string = "zig" });
    const wf_inputs = try workflow.resolveInputsJson(a, wf.inputs, inp_map, &diag);

    // Pre-populate cache for root `q_embed`!
    var cache: Cache = .init(testing.allocator);
    defer cache.deinit();
    const q_embed_key = try Cache.computeKey(a, wf.nodes[1].type, wf.nodes[1].with, &.{}, wf_inputs);
    try cache.put(.{
        .key = q_embed_key,
        .node_type = "embed",
        .output = "[1.0,0.0]",
    });

    // Seed `seed_doc` from checkpoint.
    const checkpoint = [_]Scheduler.Result{.{
        .node = "seed_doc",
        .status = .succeeded,
        .output = "{\"docs\":[]}",
        .attempts = 1,
    }};

    const plan = try build(a, wf, graph, .{
        .workflow_inputs = wf_inputs,
        .resume_from = &checkpoint,
        .cache = &cache,
    }, &diag);

    try testing.expectEqual(@as(usize, 7), plan.summary.total_nodes);
    try testing.expectEqual(@as(usize, 5), plan.summary.total_waves);
    try testing.expectEqual(@as(usize, 3), plan.summary.max_parallelism);
    try testing.expectEqual(@as(usize, 1), plan.summary.seeded); // seed_doc
    try testing.expectEqual(@as(usize, 1), plan.summary.cached); // q_embed
    try testing.expectEqual(@as(usize, 2), plan.summary.skip_condition); // lexical_only + cascaded lexical_post!
    try testing.expectEqual(@as(usize, 1), plan.summary.conditional); // verify_special
    try testing.expectEqual(@as(usize, 2), plan.summary.run); // merge_context + ask_llm

    // Wave 0 contains the 3 roots (`seed_doc`, `q_embed`, `lexical_only`).
    try testing.expectEqual(@as(usize, 3), plan.waves[0].width);

    // Check rendered text and JSON output contain expected markers.
    const txt = try formatPlan(a, plan, .text);
    try testing.expect(std.mem.indexOf(u8, txt, "[SEEDED] seed_doc") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "[CACHED] q_embed") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "[SKIP] lexical_only") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "[SKIP] lexical_post") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "[COND] verify_special") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "answer <- ask_llm (run)") != null);

    const js = try formatPlan(a, plan, .json);
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, js, .{});
    try testing.expectEqual(@as(i64, 5), parsed.object.get("summary").?.object.get("total_waves").?.integer);
    try testing.expectEqual(@as(usize, 5), parsed.object.get("waves").?.array.items.len);
}

test "predicts static numeric when.input skip cascades in execution plans" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: numeric-plan
        \\budget:
        \\  max_input_tokens: 1500
        \\  max_total_tokens: 2000
        \\inputs:
        \\  min_score: { type: number, default: 0.9 }
        \\nodes:
        \\  - id: strict_branch
        \\    type: template
        \\    when:
        \\      input: min_score
        \\      lt: 0.5
        \\    with:
        \\      template: low
        \\  - id: active_branch
        \\    type: template
        \\    when:
        \\      input: min_score
        \\      gte: 0.8
        \\    with:
        \\      template: high
    , &diag);

    const vertices = try a.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |n, *v| v.* = .{ .id = n.id, .depends_on = n.depends_on };
    const graph = try dag.Graph.init(a, vertices, &diag);
    const wf_inputs = try workflow.resolveInputsJson(a, wf.inputs, .empty, &diag);

    const plan = try build(a, wf, graph, .{ .workflow_inputs = wf_inputs }, &diag);
    try testing.expectEqual(@as(usize, 1), plan.summary.skip_condition);
    try testing.expectEqual(@as(usize, 1), plan.summary.run);
    try testing.expectEqualStrings("skip_condition", plan.nodes[0].action);
    try testing.expectEqualStrings("run", plan.nodes[1].action);
    try testing.expectEqual(@as(u64, 1500), plan.budget.?.max_input_tokens.?);
    try testing.expectEqual(@as(u64, 2000), plan.budget.?.max_total_tokens.?);

    const txt = try formatPlan(a, plan, .text);
    try testing.expect(std.mem.indexOf(u8, txt, "Budget: max_input_tokens=1500, max_total_tokens=2000\n") != null);

    const js = try formatPlan(a, plan, .json);
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, js, .{});
    const budget_obj = parsed.object.get("budget").?.object;
    try testing.expectEqual(@as(i64, 1500), budget_obj.get("max_input_tokens").?.integer);
    try testing.expectEqual(@as(i64, 2000), budget_obj.get("max_total_tokens").?.integer);
    try testing.expect(budget_obj.get("max_output_tokens") == null);
}

test "predicts static starts_with, ends_with, is_empty skips and surfaces fallback + max_duration_ms" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: []const u8 = "";

    const wf = try workflow.parse(a,
        \\name: extended-plan
        \\budget:
        \\  max_duration_ms: 8000
        \\inputs:
        \\  tag: { type: string, default: "prod-eu" }
        \\  empty_filter: { type: string, default: "" }
        \\nodes:
        \\  - id: fetch_live
        \\    type: http
        \\    on_error:
        \\      policy: fallback
        \\      fallback: "[]"
        \\    when:
        \\      input: tag
        \\      starts_with: "prod-"
        \\  - id: skip_us
        \\    type: template
        \\    when:
        \\      input: tag
        \\      ends_with: "-us"
        \\    with:
        \\      template: us
        \\  - id: only_when_non_empty
        \\    type: template
        \\    when:
        \\      input: empty_filter
        \\      is_empty: false
        \\    with:
        \\      template: filtered
    , &diag);

    const vertices = try a.alloc(dag.Node, wf.nodes.len);
    for (wf.nodes, vertices) |n, *v| v.* = .{ .id = n.id, .depends_on = n.depends_on };
    const graph = try dag.Graph.init(a, vertices, &diag);
    const wf_inputs = try workflow.resolveInputsJson(a, wf.inputs, .empty, &diag);

    const plan = try build(a, wf, graph, .{ .workflow_inputs = wf_inputs }, &diag);
    try testing.expectEqual(@as(usize, 1), plan.summary.run);
    try testing.expectEqual(@as(usize, 2), plan.summary.skip_condition);
    try testing.expectEqualStrings("fallback", plan.nodes[0].on_error);
    try testing.expectEqualStrings("fail", plan.nodes[1].on_error);

    const txt = try formatPlan(a, plan, .text);
    try testing.expect(std.mem.indexOf(u8, txt, "Budget: max_duration_ms=8000\n") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "fallback") != null);
}
